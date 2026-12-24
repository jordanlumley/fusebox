package proxy_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/internal/proxy"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/pricing"
)

func TestBet0ClaudeCodeCachePricingSessionCorrelationAndTokenCap(t *testing.T) {
	// Simulates a 12-turn Claude Code session (claude-sonnet-4-6) with heavy prompt caching:
	// Turn 1 writes 25,000 cache tokens; Turns 2-12 read 40,000 cache tokens each (440,000 cached reads total).
	// Previously:
	// - Missing X-Fusebox-Run-Id ignored X-Claude-Code-Session-Id -> 12 separate runs
	// - Cache reads were billed at full input rate ($3/1M instead of $0.30/1M) -> ~6x-10x overstatement
	// - Cached reads counted toward MaxTokensPerRun (120,000) -> killed valid session on turn 4
	turnNum := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		turnNum++
		cacheCreate := 0
		cacheRead := 40000
		if turnNum == 1 {
			cacheCreate = 25000
			cacheRead = 0
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    fmt.Sprintf("msg_%d", turnNum),
			"model": "claude-sonnet-4-6",
			"content": []map[string]any{
				{"type": "text", "text": "ok"},
			},
			"usage": map[string]any{
				"input_tokens":                500,
				"cache_creation_input_tokens": cacheCreate,
				"cache_read_input_tokens":     cacheRead,
				"output_tokens":               200,
			},
		})
	}))
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL: upstream.URL,
		Policy:      policy.DefaultPolicy(),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()
	srv := httptest.NewServer(p)
	defer srv.Close()

	// Send 12 requests with X-Claude-Code-Session-Id ONLY (no X-Fusebox-Run-Id).
	for i := 0; i < 12; i++ {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"step"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Claude-Code-Session-Id", "sess-abc-123")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("turn %d failed: %v", i+1, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("turn %d expected 200 OK (cached tokens must not exhaust 120k cap), got %d: %s", i+1, resp.StatusCode, string(body))
		}
		if got := resp.Header.Get("X-Fusebox-Run-Id"); got != "cc-sess-abc-123" {
			t.Fatalf("expected correlated run ID cc-sess-abc-123, got %q", got)
		}
	}

	run, ok := p.Engine().GetRun("cc-sess-abc-123")
	if !ok {
		t.Fatalf("expected single correlated run cc-sess-abc-123")
	}
	if run.Turns != 12 {
		t.Fatalf("expected 12 turns in correlated run, got %d", run.Turns)
	}
	// Exact Anthropic claude-sonnet-4-6 math:
	// Uncached input: 12 * 500 = 6,000 @ $3.00/1M = $0.018
	// Cache write: 25,000 @ $3.75/1M = $0.09375
	// Cache read: 11 * 40,000 = 440,000 @ $0.30/1M = $0.132
	// Output: 12 * 200 = 2,400 @ $15.00/1M = $0.036
	// Total = $0.27975 (vs buggy uncached billing of ~$1.45!)
	wantCost := pricing.EstimateDetailedCostUSD("claude-sonnet-4-6", pricing.TokenUsage{
		UncachedInputTokens: 6000,
		CacheCreationTokens: 25000,
		CacheReadTokens:     440000,
		OutputTokens:        2400,
	})
	if math.Abs(run.SpentUSD-wantCost) > 0.0005 {
		t.Fatalf("expected exact cache-aware cost %.5f, got %.5f", wantCost, run.SpentUSD)
	}
	// Non-cached-read tokens = 6,000 + 25,000 + 2,400 = 33,400 (well under 120k default cap!)
	if run.TotalTokens != 33400 {
		t.Fatalf("expected billable non-cache-read TotalTokens=33400, got %d", run.TotalTokens)
	}
}

func TestBet0EditApproveFailClosedAndValidRewrite(t *testing.T) {
	var upstreamHits atomic.Int32
	var lastForwardedBody atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		b, _ := io.ReadAll(r.Body)
		lastForwardedBody.Store(string(b))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"status":"refunded"}}`))
	}))
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL: upstream.URL,
		Policy:      policy.DefaultPolicy(),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()
	srv := httptest.NewServer(p)
	defer srv.Close()

	// 1. Malformed edited_args MUST fail closed with HTTP 422 and ZERO upstream executions!
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			for _, apr := range p.PendingLocalApprovals() {
				if apr.RunID == "bet0-bad-edit" {
					p.DecideLocalApproval(apr.ID, proxy.ApprovalDecision{
						Decision:   "approve_edited",
						EditedArgs: "{not-valid-json",
						DecidedBy:  "ops@acme.com",
					})
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	badReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"issue_refund","arguments":{"amount_usd":1250}}}`))
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("X-Fusebox-Run-Id", "bet0-bad-edit")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("bad edit request failed: %v", err)
	}
	badBody, _ := io.ReadAll(badResp.Body)
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 fail-closed on malformed edit, got %d: %s", badResp.StatusCode, string(badBody))
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("malformed edit MUST NOT forward original payload upstream (got %d hits)", upstreamHits.Load())
	}

	// 2. Valid edit ($1,250 -> $125) executes EXACTLY ONCE with $125!
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			for _, apr := range p.PendingLocalApprovals() {
				if apr.RunID == "bet0-good-edit" {
					p.DecideLocalApproval(apr.ID, proxy.ApprovalDecision{
						Decision:   "approve_edited",
						EditedArgs: `{"amount_usd":125}`,
						DecidedBy:  "ops@acme.com",
					})
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	goodReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"issue_refund","arguments":{"amount_usd":1250}}}`))
	goodReq.Header.Set("Content-Type", "application/json")
	goodReq.Header.Set("X-Fusebox-Run-Id", "bet0-good-edit")
	goodResp, err := http.DefaultClient.Do(goodReq)
	if err != nil {
		t.Fatalf("good edit request failed: %v", err)
	}
	goodResp.Body.Close()
	if goodResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on valid edit, got %d", goodResp.StatusCode)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream hit, got %d", upstreamHits.Load())
	}
	gotBody, _ := lastForwardedBody.Load().(string)
	if !strings.Contains(gotBody, `"amount_usd":125`) || strings.Contains(gotBody, "1250") {
		t.Fatalf("expected rewritten amount_usd=125 upstream, got: %s", gotBody)
	}
}

func TestBet0RecoverableRefusalsMCPHeadersErrorsCORSAnd413(t *testing.T) {
	var seenSessionHdr, seenAcceptHdr string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/mcp" {
			seenSessionHdr = r.Header.Get("Mcp-Session-Id")
			seenAcceptHdr = r.Header.Get("Accept")
			w.Header().Set("Mcp-Session-Id", "mcp-srv-session-99")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"isError":true,"content":[{"type":"text","text":"charge not found"}]}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg_ok","model":"claude-sonnet-4-6","content":[{"type":"text","text":"clean reply"}],"usage":{"input_tokens":50,"output_tokens":10}}`))
	}))
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL: upstream.URL,
		Policy:      policy.DefaultPolicy(),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()
	srv := httptest.NewServer(p)
	defer srv.Close()

	// 1. DLP secret hit returns 403 and records $0 fabricated savings, then next clean turn on SAME run succeeds!
	dlpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"use key AKIAIOSFODNN7EXAMPLE"}]}`))
	dlpReq.Header.Set("X-Fusebox-Run-Id", "bet0-recoverable")
	dlpResp, err := http.DefaultClient.Do(dlpReq)
	if err != nil {
		t.Fatalf("dlp req: %v", err)
	}
	dlpResp.Body.Close()
	if dlpResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on DLP secret hit, got %d", dlpResp.StatusCode)
	}
	runAfterDLP, _ := p.Engine().GetRun("bet0-recoverable")
	if runAfterDLP.EstimatedSavedUSD != 0 {
		t.Fatalf("expected 0 fabricated savings on DLP hit, got %.2f", runAfterDLP.EstimatedSavedUSD)
	}

	cleanReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"clean follow-up without key"}]}`))
	cleanReq.Header.Set("X-Fusebox-Run-Id", "bet0-recoverable")
	cleanResp, err := http.DefaultClient.Do(cleanReq)
	if err != nil {
		t.Fatalf("clean follow-up req: %v", err)
	}
	cleanResp.Body.Close()
	if cleanResp.StatusCode != http.StatusOK {
		t.Fatalf("expected clean follow-up after DLP refusal to succeed with 200 OK, got %d", cleanResp.StatusCode)
	}

	// 2. MCP session headers forwarded both ways + HTTP 200 result.isError=true recorded as status="mcp_error"
	mcpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_charge","arguments":{"id":"ch_missing"}}}`))
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Mcp-Session-Id", "client-sess-42")
	mcpReq.Header.Set("Accept", "application/json, text/event-stream")
	mcpResp, err := http.DefaultClient.Do(mcpReq)
	if err != nil {
		t.Fatalf("mcp req: %v", err)
	}
	mcpResp.Body.Close()
	if seenSessionHdr != "client-sess-42" || !strings.Contains(seenAcceptHdr, "text/event-stream") {
		t.Fatalf("expected MCP session/accept headers forwarded, got session=%q accept=%q", seenSessionHdr, seenAcceptHdr)
	}
	if got := mcpResp.Header.Get("Mcp-Session-Id"); got != "mcp-srv-session-99" {
		t.Fatalf("expected upstream Mcp-Session-Id echoed back, got %q", got)
	}
	mcpRun, ok := p.Engine().GetRun("mcp-client-sess-42")
	if !ok || len(mcpRun.Events) == 0 || mcpRun.Events[len(mcpRun.Events)-1].Status != "mcp_error" {
		t.Fatalf("expected MCP isError recorded with status=mcp_error, got %+v", mcpRun.Events)
	}

	// 3. Oversize >16 MiB body returns HTTP 413 instead of silently truncating JSON
	huge := bytes.Repeat([]byte("a"), 16*1024*1024+128)
	hugeReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", bytes.NewReader(huge))
	hugeResp, err := http.DefaultClient.Do(hugeReq)
	if err != nil {
		t.Fatalf("huge req: %v", err)
	}
	hugeResp.Body.Close()
	if hugeResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large on >16 MiB body, got %d", hugeResp.StatusCode)
	}

	// 4. CORS rejects untrusted Origin and allows localhost
	evilReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/healthz", nil)
	evilReq.Header.Set("Origin", "https://evil.example")
	evilResp, _ := http.DefaultClient.Do(evilReq)
	evilResp.Body.Close()
	if evilResp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Fatalf("untrusted origin must not receive ACAO header, got %q", evilResp.Header.Get("Access-Control-Allow-Origin"))
	}
	localReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/healthz", nil)
	localReq.Header.Set("Origin", "http://localhost:3000")
	localResp, _ := http.DefaultClient.Do(localReq)
	localResp.Body.Close()
	if localResp.Header.Get("Access-Control-Allow-Origin") != "http://localhost:3000" {
		t.Fatalf("expected localhost ACAO echo, got %q", localResp.Header.Get("Access-Control-Allow-Origin"))
	}
}
