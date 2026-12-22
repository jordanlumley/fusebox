package proxy_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/pkg/chaos"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/internal/proxy"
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
