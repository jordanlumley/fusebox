package chaos

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMockUpstreamHandlerEndpoints(t *testing.T) {
	h := NewMockUpstreamHandler()

	// 1. /healthz
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"fusebox-mock-upstream"`) {
		t.Fatalf("unexpected /healthz: %d %s", rec.Code, rec.Body.String())
	}

	// 2. OpenAI normal + streaming + scenarios
	scenarios := []struct {
		prompt string
		expect string
	}{
		{"hello world", "Task completed cleanly"},
		{"investigate ORD-ERR", "search_orders"},
		{"fix oscillation drift", "read_config"},
		{"ORD-8842 issue_refund", "issue_refund"},
		{"run_sql DROP TABLE invoices", "DROP TABLE invoices"},
		{"deep_research_burn", "deep synthesis pass"},
	}
	for _, sc := range scenarios {
		body, _ := json.Marshal(map[string]any{
			"model":    "gpt-4o",
			"messages": []map[string]any{{"role": "user", "content": sc.prompt}},
		})
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body)))
		if r.Code != http.StatusOK || !strings.Contains(r.Body.String(), sc.expect) {
			t.Fatalf("prompt=%q: status=%d body=%s", sc.prompt, r.Code, r.Body.String())
		}
	}

	// Streaming SSE
	streamBody := []byte(`{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	rStream := httptest.NewRecorder()
	h.ServeHTTP(rStream, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(streamBody)))
	if rStream.Code != http.StatusOK || !strings.Contains(rStream.Header().Get("Content-Type"), "text/event-stream") || !strings.Contains(rStream.Body.String(), "[DONE]") {
		t.Fatalf("unexpected stream response: %d %q %s", rStream.Code, rStream.Header().Get("Content-Type"), rStream.Body.String())
	}

	// 3. Anthropic Messages
	anthBody := []byte(`{"model":"claude-sonnet-4","messages":[{"role":"user","content":"issue_refund now"}]}`)
	rAnth := httptest.NewRecorder()
	h.ServeHTTP(rAnth, httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(anthBody)))
	if rAnth.Code != http.StatusOK || !strings.Contains(rAnth.Body.String(), `"issue_refund"`) {
		t.Fatalf("unexpected Anthropic response: %d %s", rAnth.Code, rAnth.Body.String())
	}

	// 4. MCP JSON-RPC
	mcpBody := []byte(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"list_orders","arguments":{"limit":5}}}`)
	rMCP := httptest.NewRecorder()
	h.ServeHTTP(rMCP, httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(mcpBody)))
	if rMCP.Code != http.StatusOK || !strings.Contains(rMCP.Body.String(), `"list_orders"`) {
		t.Fatalf("unexpected MCP response: %d %s", rMCP.Code, rMCP.Body.String())
	}
}
