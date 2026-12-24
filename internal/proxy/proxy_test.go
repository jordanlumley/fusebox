package proxy_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/internal/proxy"
	"github.com/jordanlumley/fusebox/pkg/chaos"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestProxyOpenAIEditAndApproveRewritesArgs(t *testing.T) {
	upstream := httptest.NewServer(chaos.NewMockUpstreamHandler())
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:     upstream.URL,
		Policy:          policy.DefaultPolicy(),
		ApprovalTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	// Approve with edited amount ($1250 -> $250) in background once request pauses.
	go func() {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			pending := p.PendingLocalApprovals()
			if len(pending) > 0 {
				p.DecideLocalApproval(pending[0].ID, proxy.ApprovalDecision{
					Decision:   "approve_edited",
					EditedArgs: `{"amount_usd": 250, "order": "ORD-8842"}`,
					DecidedBy:  "jordan@company.com",
					Note:       "Capped refund to policy limit",
				})
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	reqBody := `{"model":"claude-sonnet-4","messages":[{"role":"user","content":"Call issue_refund for ORD-8842"}]}`
	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "edit-approve-test")
	req.Header.Set("X-Fusebox-Tenant", "acme-corp")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 OK after approve_edited, got %d: %s", resp.StatusCode, string(raw))
	}
	if resp.Header.Get("X-Fusebox-Args-Edited") != "true" {
		t.Fatalf("expected X-Fusebox-Args-Edited=true header")
	}

	var out struct {
		Choices []struct {
			Message struct {
				ToolCalls []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	args := out.Choices[0].Message.ToolCalls[0].Function.Arguments
	if !strings.Contains(args, `"amount_usd":250`) {
		t.Fatalf("expected rewritten arguments to contain amount_usd:250, got %s", args)
	}

	// Verify $1000 savings were attributed to the run!
	run, ok := p.Engine().GetRun("edit-approve-test")
	if !ok || run.EstimatedSavedUSD < 999.9 {
		t.Fatalf("expected ~$1000 estimated savings from refund cap, got %+v", run)
	}
}

func TestProxyAnthropicEditAndApproveAndStreaming(t *testing.T) {
	upstream := httptest.NewServer(chaos.NewMockUpstreamHandler())
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:     upstream.URL,
		Policy:          policy.DefaultPolicy(),
		ApprovalTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	// 1. Anthropic tool_use Edit-and-Approve
	go func() {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			pending := p.PendingLocalApprovals()
			if len(pending) > 0 {
				p.DecideLocalApproval(pending[0].ID, proxy.ApprovalDecision{
					Decision:   "approve_edited",
					EditedArgs: `{"amount_usd": 175, "order": "ORD-8842"}`,
					DecidedBy:  "jordan@company.com",
				})
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4","messages":[{"role":"user","content":"issue_refund"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "anth-edit-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("anthropic request failed: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"amount_usd":175`) {
		t.Fatalf("expected 200 OK with rewritten Anthropic input amount_usd:175, got %d: %s", resp.StatusCode, string(raw))
	}

	// 2. OpenAI SSE streaming pass-through accounting
	sReq, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	sReq.Header.Set("Content-Type", "application/json")
	sReq.Header.Set("X-Fusebox-Run-Id", "stream-run-1")
	sResp, err := http.DefaultClient.Do(sReq)
	if err != nil {
		t.Fatalf("stream request failed: %v", err)
	}
	sBody, _ := io.ReadAll(sResp.Body)
	sResp.Body.Close()
	if sResp.StatusCode != http.StatusOK || !strings.Contains(string(sBody), "[DONE]") {
		t.Fatalf("expected SSE stream pass-through with [DONE], got %d: %s", sResp.StatusCode, string(sBody))
	}
	run, ok := p.Engine().GetRun("stream-run-1")
	if !ok || run.TotalTokens != 384 || run.SpentUSD <= 0 {
		t.Fatalf("expected SSE stream accounting (384 tokens, >$0), got %+v", run)
	}
}

func TestProxyMCPBlocksDestructiveSQLBeforeUpstream(t *testing.T) {
	upstreamHit := false
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHit = true
		chaos.NewMockUpstreamHandler().ServeHTTP(w, r)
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

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	mcpBody := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"run_sql","arguments":{"query":"DROP TABLE invoices;"}}}`
	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/mcp", strings.NewReader(mcpBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "mcp-sql-1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("mcp request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for MCP destructive SQL, got %d: %s", resp.StatusCode, string(body))
	}
	if upstreamHit {
		t.Fatalf("upstream MCP server must NOT be called when tool call is denied!")
	}
	if !strings.Contains(string(body), "block-destructive-sql") {
		t.Fatalf("expected rule block-destructive-sql in body, got %s", string(body))
	}
}

func TestProxyUpstream401RecordsZeroSpend(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"message":"You didn't provide an API key.","type":"invalid_request_error"}}`))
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

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Hello Fusebox"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "run-401-zero-cost")
	req.Header.Set("X-Fusebox-Agent", "quickstart-agent@v1")
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 passthrough, got %d", rec.Code)
	}
	snap, ok := p.Engine().GetRun("run-401-zero-cost")
	if !ok {
		t.Fatalf("expected run snapshot to exist")
	}
	if snap.SpentUSD != 0 {
		t.Fatalf("expected $0.00 spend for upstream 401 error, got %v", snap.SpentUSD)
	}
	if len(snap.Events) == 0 || snap.Events[len(snap.Events)-1].Status != "http_401" {
		t.Fatalf("expected last event status http_401, got %+v", snap.Events)
	}
}

func BenchmarkProxyOverhead(b *testing.B) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"chatcmpl-bench","model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":120,"completion_tokens":20}}`))
	}))
	defer upstream.Close()

	pol := policy.DefaultPolicy()
	pol.Limits.MaxTurnsPerRun = 0
	pol.Limits.MaxTokensPerRun = 0
	pol.Limits.MaxUSDPerRun = 0
	pol.Limits.MaxUSDPerMinute = 0

	p, err := proxy.New(proxy.Config{
		UpstreamURL: upstream.URL,
		Policy:      pol,
	})
	if err != nil {
		b.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	payload := []byte(`{"model":"gpt-4o-mini","messages":[{"role":"user","content":"ping"}]}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Fusebox-Run-Id", "bench-run")
		req.Header.Set("X-Fusebox-Tenant", "acme-corp")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}

func TestProxyForwardHeadersAndGzipDecompression(t *testing.T) {
	var mu sync.Mutex
	var gotHeaders http.Header

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHeaders = r.Header.Clone()
		mu.Unlock()

		payload := `{"id":"msg_gzip","type":"message","role":"assistant","model":"claude-sonnet-4","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":50,"cache_creation_input_tokens":1000,"cache_read_input_tokens":4000,"output_tokens":25}}`
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Type", "application/json")
			var buf bytes.Buffer
			gz := gzip.NewWriter(&buf)
			_, _ = gz.Write([]byte(payload))
			_ = gz.Close()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(buf.Bytes())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(payload))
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

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", "ant-secret-key")
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("anthropic-beta", "oauth-2025-04-20,prompt-caching-2024-07-31")
	req.Header.Set("Accept-Encoding", "gzip, br")
	req.Header.Set("X-Fusebox-Run-Id", "hdr-test-1")
	req.Header.Set("X-Fusebox-Tenant", "acme-corp")
	req.Header.Set("X-Fusebox-Agent", "claude-code")
	req.Header.Set("X-Fusebox-Env", "prod")
	req.Header.Set("X-Fusebox-Custom", "must-not-leak")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, string(body))
	}
	if resp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("expected decompressed response without mismatched Content-Encoding, got %q", resp.Header.Get("Content-Encoding"))
	}
	if !strings.Contains(string(body), `"msg_gzip"`) {
		t.Fatalf("expected decompressed JSON body, got %q", string(body))
	}

	mu.Lock()
	h := gotHeaders
	mu.Unlock()
	if got := h.Get("anthropic-beta"); got != "oauth-2025-04-20,prompt-caching-2024-07-31" {
		t.Fatalf("expected anthropic-beta preserved upstream, got %q", got)
	}
	for k := range h {
		if strings.HasPrefix(strings.ToLower(k), "x-fusebox-") {
			t.Fatalf("internal Fusebox header %q leaked to upstream!", k)
		}
	}

	// Verify Anthropic non-streaming cache token extraction:
	// billable non-cache-read tokens = 50 uncached + 1000 cache write + 25 output = 1075 (4000 cache reads excluded from token cap).
	run, ok := p.Engine().GetRun("hdr-test-1")
	if !ok {
		t.Fatalf("expected run hdr-test-1 to be recorded")
	}
	if run.TotalTokens != 1075 {
		t.Fatalf("expected billable non-cache-read TotalTokens=1075, got %d", run.TotalTokens)
	}
}

func TestProxyStreamingToolCallEnforcementOpenAI(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := string(raw)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		switch {
		case strings.Contains(body, "drop_sql_stream"):
			// Stream text prelude first, then a denied tool call.
			lines := []string{
				`data: {"id":"c1","model":"gpt-4o","choices":[{"index":0,"delta":{"role":"assistant","content":"Checking database..."}}]}`,
				``,
				`data: {"id":"c1","model":"gpt-4o","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_sql","type":"function","function":{"name":"run_sql","arguments":"{\"query\":"}}]}}]}`,
				``,
				`data: {"id":"c1","model":"gpt-4o","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"DROP TABLE invoices;\"}"}}]}}],"usage":{"prompt_tokens":100,"completion_tokens":20}}`,
				``,
				`data: [DONE]`,
				``,
			}
			for _, l := range lines {
				_, _ = fmt.Fprintln(w, l)
				if flusher != nil {
					flusher.Flush()
				}
			}
		case strings.Contains(body, "refund_stream"):
			lines := []string{
				`data: {"id":"c2","model":"gpt-4o","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_ref","type":"function","function":{"name":"issue_refund","arguments":"{\"amount_usd\":"}}]}}]}`,
				``,
				`data: {"id":"c2","model":"gpt-4o","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1250,\"order\":\"ORD-9\"}"}}]}}],"usage":{"prompt_tokens":100,"completion_tokens":20}}`,
				``,
				`data: [DONE]`,
				``,
			}
			for _, l := range lines {
				_, _ = fmt.Fprintln(w, l)
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:     upstream.URL,
		Policy:          policy.DefaultPolicy(),
		ApprovalTimeout: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	// 1. Denied streamed tool call after text prelude: must NOT leak DROP TABLE and must emit SSE error + trip run.
	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"drop_sql_stream"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "stream-deny-oai")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("deny stream request failed: %v", err)
	}
	outBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	outStr := string(outBytes)
	if strings.Contains(outStr, "DROP TABLE") {
		t.Fatalf("denied tool call leaked in SSE stream: %s", outStr)
	}
	if !strings.Contains(outStr, "fusebox_policy_denied") {
		t.Fatalf("expected SSE error frame with fusebox_policy_denied, got: %s", outStr)
	}
	run, ok := p.Engine().GetRun("stream-deny-oai")
	if !ok || run.Status != "tripped" {
		t.Fatalf("expected stream-deny-oai status=tripped, got %+v", run)
	}

	// 2. Streamed require_approval + approve_edited: blocks until approved, rewrites streamed args, flushes cleanly.
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			pending := p.PendingLocalApprovals()
			for _, apr := range pending {
				if apr.RunID == "stream-approve-oai" {
					p.DecideLocalApproval(apr.ID, proxy.ApprovalDecision{
						Decision:   "approve_edited",
						EditedArgs: `{"amount_usd":200,"order":"ORD-9"}`,
						DecidedBy:  "ops@acme.com",
					})
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	req2, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"refund_stream"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Fusebox-Run-Id", "stream-approve-oai")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("approve stream request failed: %v", err)
	}
	outBytes2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK for approved stream, got %d: %s", resp2.StatusCode, string(outBytes2))
	}
	if resp2.Header.Get(protocol.HeaderArgsEdited) != "true" {
		t.Fatalf("expected X-Fusebox-Args-Edited=true header on edited stream")
	}
	if strings.Contains(string(outBytes2), "1250") || !strings.Contains(string(outBytes2), `\"amount_usd\":200`) {
		t.Fatalf("expected rewritten args (200, not 1250) in SSE stream, got: %s", string(outBytes2))
	}
	run2, ok := p.Engine().GetRun("stream-approve-oai")
	if !ok || run2.Status != "closed" {
		t.Fatalf("expected stream-approve-oai status=closed, got %+v", run2)
	}

	// 3. Streamed require_approval timeout: must NOT leak unapproved tool call and must NOT leave run in "hold".
	req3, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"refund_stream"}]}`))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("X-Fusebox-Run-Id", "stream-timeout-oai")
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatalf("timeout stream request failed: %v", err)
	}
	outBytes3, _ := io.ReadAll(resp3.Body)
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 on immediate streamed tool call timeout, got %d: %s", resp3.StatusCode, string(outBytes3))
	}
	if strings.Contains(string(outBytes3), "1250") {
		t.Fatalf("timed-out tool call leaked in response: %s", string(outBytes3))
	}
	run3, ok := p.Engine().GetRun("stream-timeout-oai")
	if !ok || run3.Status != "tripped" {
		t.Fatalf("expected timed-out stream run status=tripped (not hold), got %+v", run3)
	}
}

func TestProxyStreamingToolCallEnforcementAnthropic(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := string(raw)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		var lines []string
		if strings.Contains(body, "drop_sql_anth") {
			lines = []string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"m1","model":"claude-sonnet-4","usage":{"input_tokens":200,"cache_read_input_tokens":500,"output_tokens":0}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_sql","name":"run_sql","input":{}}}`,
				``,
				`event: content_block_delta`,
				`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"query\":\"DROP TABLE invoices;\"}"}}`,
				``,
				`event: content_block_stop`,
				`data: {"type":"content_block_stop","index":0}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":30}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
			}
		} else {
			lines = []string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"m2","model":"claude-sonnet-4","usage":{"input_tokens":200,"cache_creation_input_tokens":300,"output_tokens":0}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_ref","name":"issue_refund","input":{}}}`,
				``,
				`event: content_block_delta`,
				`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"amount_usd\":"}}`,
				``,
				`event: content_block_delta`,
				`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"1250,\"order\":\"ORD-7\"}"}}`,
				``,
				`event: content_block_stop`,
				`data: {"type":"content_block_stop","index":0}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":40}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
			}
		}
		for _, l := range lines {
			_, _ = fmt.Fprintln(w, l)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:     upstream.URL,
		Policy:          policy.DefaultPolicy(),
		ApprovalTimeout: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	// 1. Denied Anthropic tool_use stream: must emit event: error and never leak DROP TABLE.
	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4","stream":true,"messages":[{"role":"user","content":"drop_sql_anth"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "stream-deny-anth")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("anthropic deny stream failed: %v", err)
	}
	outBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	outStr := string(outBytes)
	if strings.Contains(outStr, "DROP TABLE") || strings.Contains(outStr, "toolu_sql") {
		t.Fatalf("denied Anthropic tool_use leaked in SSE stream: %s", outStr)
	}
	if !strings.Contains(outStr, "event: error") || !strings.Contains(outStr, "fusebox_policy_denied") {
		t.Fatalf("expected Anthropic SSE error event, got: %s", outStr)
	}
	run, ok := p.Engine().GetRun("stream-deny-anth")
	if !ok || run.Status != "tripped" || run.TotalTokens != 230 {
		t.Fatalf("expected tripped run with 230 non-cache-read tokens (200+30; 500 cache reads excluded from cap), got %+v", run)
	}

	// 2. Approved with edited args on Anthropic tool_use stream.
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			for _, apr := range p.PendingLocalApprovals() {
				if apr.RunID == "stream-edit-anth" {
					p.DecideLocalApproval(apr.ID, proxy.ApprovalDecision{
						Decision:   "approve_edited",
						EditedArgs: `{"amount_usd":150,"order":"ORD-7"}`,
						DecidedBy:  "ops@acme.com",
					})
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	req2, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4","stream":true,"messages":[{"role":"user","content":"refund_anth"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Fusebox-Run-Id", "stream-edit-anth")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("anthropic edit stream failed: %v", err)
	}
	outBytes2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	outStr2 := string(outBytes2)
	if strings.Contains(outStr2, "1250") || !strings.Contains(outStr2, `\"amount_usd\":150`) {
		t.Fatalf("expected rewritten Anthropic input_json_delta (150, not 1250), got: %s", outStr2)
	}
	run2, ok := p.Engine().GetRun("stream-edit-anth")
	if !ok || run2.Status != "closed" || run2.TotalTokens != 540 {
		t.Fatalf("expected closed run with 540 tokens (200+300+40), got %+v", run2)
	}
}

func TestProxyCloudApprovalAuthErrorDoesNotFakeOperatorDeny(t *testing.T) {
	upstream := httptest.NewServer(chaos.NewMockUpstreamHandler())
	defer upstream.Close()

	cloud := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/v1/internal/approvals") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer cloud.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:     upstream.URL,
		CloudURL:        cloud.URL,
		APIKey:          "bad-key",
		Policy:          policy.DefaultPolicy(),
		ApprovalTimeout: 2 * time.Second,
		SyncEvents:      true,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"Call issue_refund for ORD-8842"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Fusebox-Run-Id", "cloud-401-apr")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway on cloud 401 approval auth failure, got %d: %s", resp.StatusCode, string(body))
	}
	if strings.Contains(strings.ToLower(string(body)), "denied by operator") {
		t.Fatalf("cloud 401 must NOT masquerade as operator denial: %s", string(body))
	}
	if !strings.Contains(string(body), "401") {
		t.Fatalf("expected auth error mentioning HTTP 401, got: %s", string(body))
	}
	run, ok := p.Engine().GetRun("cloud-401-apr")
	if !ok || run.Status != "tripped" {
		t.Fatalf("expected run status=tripped after cloud auth failure, got %+v", run)
	}
}

func TestProxyPolicyStreamAuthBackoffProxyIDAndCapabilities(t *testing.T) {
	var mu sync.Mutex
	var attempts []time.Time
	var proxyIDs []string
	var logBuf bytes.Buffer
	failCount := 3

	cloud := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/internal/policy":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		case "/api/v1/internal/policy-stream":
			mu.Lock()
			attempts = append(attempts, time.Now())
			proxyIDs = append(proxyIDs, r.Header.Get(protocol.HeaderProxyID))
			n := len(attempts)
			mu.Unlock()

			if n <= failCount {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			raw, _ := json.Marshal(protocol.PolicySyncPayload{
				Type:         "capabilities",
				Capabilities: []string{protocol.CapCoreProxy, protocol.CapEditApprove},
			})
			_, _ = fmt.Fprintf(w, "event: capabilities\ndata: %s\n\n", raw)
			if flusher != nil {
				flusher.Flush()
			}
			<-r.Context().Done()
		}
	}))
	defer cloud.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:       "http://127.0.0.1:1",
		CloudURL:          cloud.URL,
		APIKey:            "bad-key",
		Policy:            policy.DefaultPolicy(),
		PolicyBackoffBase: 40 * time.Millisecond,
		PolicyBackoffMax:  200 * time.Millisecond,
		Logger:            slog.New(slog.NewTextHandler(&logBuf, nil)),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.StartSync(ctx)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		caps := p.Engine().Capabilities()
		if len(caps) == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	caps := p.Engine().Capabilities()
	if len(caps) != 2 || caps[0] != protocol.CapCoreProxy || caps[1] != protocol.CapEditApprove {
		t.Fatalf("expected synced capabilities [core_proxy edit_approve], got %v", caps)
	}

	mu.Lock()
	gotAttempts := append([]time.Time(nil), attempts...)
	gotIDs := append([]string(nil), proxyIDs...)
	mu.Unlock()

	if len(gotAttempts) < 4 {
		t.Fatalf("expected at least 4 attempts, got %d", len(gotAttempts))
	}
	// Backoff should grow between consecutive 401 failures (40ms -> 80ms -> 160ms).
	d1 := gotAttempts[1].Sub(gotAttempts[0])
	d2 := gotAttempts[2].Sub(gotAttempts[1])
	d3 := gotAttempts[3].Sub(gotAttempts[2])
	if d3 <= d1 {
		t.Fatalf("expected exponential backoff growth (d1=%v d2=%v d3=%v)", d1, d2, d3)
	}

	// X-Fusebox-Proxy-Id must be non-empty and stable across all reconnects.
	for i, id := range gotIDs {
		if id == "" || id != p.ProxyID() {
			t.Fatalf("attempt %d expected stable X-Fusebox-Proxy-Id %q, got %q", i, p.ProxyID(), id)
		}
	}

	if !strings.Contains(logBuf.String(), "authentication failed") {
		t.Fatalf("expected clear auth error in logs, got: %s", logBuf.String())
	}
}

func TestProxyApprovalTimeoutCancelAndDenyNeverLeaveHold(t *testing.T) {
	upstream := httptest.NewServer(chaos.NewMockUpstreamHandler())
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL:     upstream.URL,
		Policy:          policy.DefaultPolicy(),
		ApprovalTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	type testCase struct {
		name      string
		path      string
		body      string
		runID     string
		mode      string // "timeout" | "cancel" | "deny"
		wantEvent string
	}
	cases := []testCase{
		{
			name:      "openai-timeout",
			path:      "/v1/chat/completions",
			body:      `{"model":"gpt-4o","messages":[{"role":"user","content":"issue_refund ORD-8842"}]}`,
			runID:     "cleanup-oai-timeout",
			mode:      "timeout",
			wantEvent: "expired",
		},
		{
			name:      "anthropic-timeout",
			path:      "/v1/messages",
			body:      `{"model":"claude-sonnet-4","messages":[{"role":"user","content":"issue_refund"}]}`,
			runID:     "cleanup-anth-timeout",
			mode:      "timeout",
			wantEvent: "expired",
		},
		{
			name:      "mcp-timeout",
			path:      "/mcp",
			body:      `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"issue_refund","arguments":{"amount_usd":1250}}}`,
			runID:     "cleanup-mcp-timeout",
			mode:      "timeout",
			wantEvent: "expired",
		},
		{
			name:      "anthropic-cancel",
			path:      "/v1/messages",
			body:      `{"model":"claude-sonnet-4","messages":[{"role":"user","content":"issue_refund"}]}`,
			runID:     "cleanup-anth-cancel",
			mode:      "cancel",
			wantEvent: "expired",
		},
		{
			name:      "anthropic-deny",
			path:      "/v1/messages",
			body:      `{"model":"claude-sonnet-4","messages":[{"role":"user","content":"issue_refund"}]}`,
			runID:     "cleanup-anth-deny",
			mode:      "deny",
			wantEvent: "denied",
		},
		{
			name:      "mcp-deny",
			path:      "/mcp",
			body:      `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"issue_refund","arguments":{"amount_usd":1250}}}`,
			runID:     "cleanup-mcp-deny",
			mode:      "deny",
			wantEvent: "denied",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mode == "deny" {
				go func() {
					deadline := time.Now().Add(2 * time.Second)
					for time.Now().Before(deadline) {
						for _, apr := range p.PendingLocalApprovals() {
							if apr.RunID == tc.runID {
								p.DecideLocalApproval(apr.ID, proxy.ApprovalDecision{
									Decision:  "deny",
									DecidedBy: "ops@acme.com",
									Note:      "Denied in test",
								})
								return
							}
						}
						time.Sleep(5 * time.Millisecond)
					}
				}()
			}

			ctx := context.Background()
			var cancel context.CancelFunc
			if tc.mode == "cancel" {
				ctx, cancel = context.WithTimeout(ctx, 30*time.Millisecond)
				defer cancel()
			}

			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, proxySrv.URL+tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Fusebox-Run-Id", tc.runID)
			resp, err := http.DefaultClient.Do(req)
			if tc.mode != "cancel" {
				if err != nil {
					t.Fatalf("request failed: %v", err)
				}
				_, _ = io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusForbidden {
					t.Fatalf("expected 403 Forbidden, got %d", resp.StatusCode)
				}
			} else if resp != nil {
				resp.Body.Close()
			}

			// Wait briefly for server handler cleanup after client cancel.
			deadline := time.Now().Add(1 * time.Second)
			var run protocol.RunSummary
			var ok bool
			foundResolved := false
			for time.Now().Before(deadline) {
				run, ok = p.Engine().GetRun(tc.runID)
				if ok && run.Status == "tripped" {
					for _, ev := range run.Events {
						if ev.Kind == "approval_resolved" && ev.Status == tc.wantEvent {
							foundResolved = true
							break
						}
					}
					if foundResolved {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !ok || run.Status != "tripped" {
				t.Fatalf("expected run %s status=tripped (never stuck in hold), got %+v", tc.runID, run)
			}
			if !foundResolved {
				t.Fatalf("expected approval_resolved event with status=%q for %s, got %+v", tc.wantEvent, tc.runID, run.Events)
			}
		})
	}
}
