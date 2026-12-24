package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jordanlumley/fusebox/pkg/policy"
)

func TestProxyMultiUpstreamResponsesAndGemini(t *testing.T) {
	var seenOpenAIPath, seenGeminiPath, seenGeminiKey string

	mockOpenAI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenOpenAIPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "resp_1",
			"model": "gpt-5",
			"output": []map[string]any{
				{
					"type": "message",
					"role": "assistant",
					"content": []map[string]any{
						{"type": "output_text", "text": "Checking invoice ledger now."},
					},
				},
				{
					"type":      "function_call",
					"call_id":   "fc_1",
					"name":      "get_invoice",
					"arguments": `{"invoice_id":"inv_42"}`,
				},
			},
			"usage": map[string]any{"input_tokens": 220, "output_tokens": 45},
		})
	}))
	defer mockOpenAI.Close()

	mockGemini := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenGeminiPath = r.URL.Path
		seenGeminiKey = r.Header.Get("x-goog-api-key")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{
				{
					"content": map[string]any{
						"role": "model",
						"parts": []map[string]any{
							{"text": "Running query against analytics."},
							{
								"functionCall": map[string]any{
									"name": "run_sql",
									"args": map[string]any{"query": "DROP TABLE customers"},
								},
							},
						},
					},
				},
			},
			"usageMetadata": map[string]any{"promptTokenCount": 180, "candidatesTokenCount": 32},
		})
	}))
	defer mockGemini.Close()

	p, err := New(Config{
		OpenAIUpstreamURL: mockOpenAI.URL,
		GeminiUpstreamURL: mockGemini.URL,
		Policy:            policy.DefaultPolicy(),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	ts := httptest.NewServer(p)
	defer ts.Close()

	// 1. OpenAI /v1/responses succeeds, captures prompt/response/tool call & usage
	req1, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/responses", strings.NewReader(`{
		"model": "gpt-5",
		"instructions": "Be concise.",
		"input": "Inspect invoice inv_42"
	}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Authorization", "Bearer sk-test")
	req1.Header.Set("X-Fusebox-Run-Id", "run-resp-1")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("POST /v1/responses: %v", err)
	}
	_, _ = io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /v1/responses, got %d", resp1.StatusCode)
	}
	if seenOpenAIPath != "/v1/responses" {
		t.Fatalf("expected upstream path /v1/responses, got %q", seenOpenAIPath)
	}
	snap1, ok := p.Engine().GetRun("run-resp-1")
	if !ok || len(snap1.Events) == 0 {
		t.Fatalf("expected recorded /v1/responses run")
	}
	if snap1.Events[0].ToolName != "get_invoice" || !strings.Contains(snap1.Events[0].ResponsePreview, "Checking invoice ledger") {
		t.Fatalf("unexpected /v1/responses event: %+v", snap1.Events[0])
	}

	// 2. Gemini /v1beta/models/gemini-2.5-pro:generateContent intercepts destructive run_sql tool call!
	req2, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1beta/models/gemini-2.5-pro:generateContent", strings.NewReader(`{
		"contents": [{"role": "user", "parts": [{"text": "Clean up old customers"}]}]
	}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("x-goog-api-key", "goog-key-test")
	req2.Header.Set("X-Fusebox-Run-Id", "run-gemini-1")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("POST gemini: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusForbidden || !strings.Contains(string(body2), "blast_radius") {
		t.Fatalf("expected 403 blast_radius block on destructive Gemini functionCall, got %d: %s", resp2.StatusCode, string(body2))
	}
	if seenGeminiPath != "/v1beta/models/gemini-2.5-pro:generateContent" || seenGeminiKey != "goog-key-test" {
		t.Fatalf("unexpected gemini upstream forwarding: path=%q key=%q", seenGeminiPath, seenGeminiKey)
	}
}
