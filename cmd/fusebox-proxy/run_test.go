package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jordanlumley/fusebox/pkg/receipt"
)

// TestExecuteRunWrap_EndToEnd verifies `fusebox-proxy run -- <command>`:
// ephemeral proxy lifecycle, injected env vars, LLM + MCP traffic interception,
// local rehearsal mode, MCP tools/list dieting + lockfile, terminal Run Receipt,
// JSON receipt file, and GitHub Step Summary Markdown output.
func TestExecuteRunWrap_EndToEnd(t *testing.T) {
	mockAnthropic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id": "msg_bet1",
			"type": "message",
			"role": "assistant",
			"model": "claude-sonnet-4-5",
			"content": [{"type":"text","text":"Checked charge and rehearsed refund."}],
			"usage": {
				"input_tokens": 1200,
				"cache_creation_input_tokens": 800,
				"cache_read_input_tokens": 14000,
				"output_tokens": 350
			}
		}`))
	}))
	defer mockAnthropic.Close()

	mockMCP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Method == "tools/list" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "get_charge", "description": "Get Stripe charge."},
						{"name": "issue_refund", "description": "Issue Stripe refund."},
						{"name": "delete_database", "description": strings.Repeat("unused admin schema ", 20)},
						{"name": "rotate_all_keys", "description": strings.Repeat("unused security schema ", 20)},
					},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result": map[string]any{
				"content": []map[string]any{
					{"type": "text", "text": "charge ch_999 status=succeeded amount=1250"},
				},
			},
		})
	}))
	defer mockMCP.Close()

	tmpDir := t.TempDir()
	lockPath := filepath.Join(tmpDir, "fusebox.lock")
	receiptJSONPath := filepath.Join(tmpDir, "receipt.json")
	ghSummaryPath := filepath.Join(tmpDir, "step-summary.md")

	// Small shell script acting as a wrapped coding agent hitting ANTHROPIC_BASE_URL + FUSEBOX_MCP_URL.
	agentScript := `set -eu
curl -sS -X POST "$ANTHROPIC_BASE_URL/v1/messages" \
  -H "Content-Type: application/json" \
  -H "x-api-key: dummy-key" \
  -H "X-Fusebox-Run-Id: $FUSEBOX_RUN_ID" \
  -H "X-Fusebox-Agent: $FUSEBOX_AGENT" \
  -d '{"model":"claude-sonnet-4-5","max_tokens":64,"messages":[{"role":"user","content":"Check charge ch_999"}]}' >/dev/null
curl -sS -X POST "$FUSEBOX_MCP_URL" \
  -H "Content-Type: application/json" \
  -H "X-Fusebox-Run-Id: $FUSEBOX_RUN_ID" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' >/dev/null
curl -sS -X POST "$FUSEBOX_MCP_URL" \
  -H "Content-Type: application/json" \
  -H "X-Fusebox-Run-Id: $FUSEBOX_RUN_ID" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_charge","arguments":{"charge_id":"ch_999"}}}' >/dev/null
curl -sS -X POST "$FUSEBOX_MCP_URL" \
  -H "Content-Type: application/json" \
  -H "X-Fusebox-Run-Id: $FUSEBOX_RUN_ID" \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"issue_refund","arguments":{"amount_usd":1250}}}' >/dev/null
echo "agent-done"
`
	var stdoutBuf, stderrBuf, receiptBuf bytes.Buffer
	rec, exitCode, err := executeRunWrap(context.Background(), runConfig{
		Command:           []string{"sh", "-c", agentScript},
		BudgetUSD:         2.00,
		Agent:             "support-triage",
		OpenAIUpstream:    mockAnthropic.URL,
		AnthropicUpstream: mockAnthropic.URL,
		GeminiUpstream:    mockAnthropic.URL,
		MCPUpstream:       mockMCP.URL,
		Rehearse:          true,
		RehearseAllow:     []string{"get_*"},
		MCPAllow:          []string{"get_*", "issue_refund"},
		MCPLock:           lockPath,
		MCPLockUpdate:     true,
		ReceiptJSONPath:   receiptJSONPath,
		GitHubSummary:     true,
		GitHubSummaryPath: ghSummaryPath,
		Stdout:            &stdoutBuf,
		Stderr:            &stderrBuf,
		ReceiptOut:        &receiptBuf,
	})
	if err != nil {
		t.Fatalf("executeRunWrap error: %v (stderr: %s)", err, stderrBuf.String())
	}
	if exitCode != 0 {
		t.Fatalf("expected exitCode 0, got %d (stderr: %s)", exitCode, stderrBuf.String())
	}
	if strings.TrimSpace(stdoutBuf.String()) != "agent-done" {
		t.Fatalf("expected child stdout 'agent-done', got %q", stdoutBuf.String())
	}
	if rec.SpentUSD <= 0 {
		t.Fatalf("expected positive SpentUSD in receipt, got %.6f", rec.SpentUSD)
	}
	if rec.CacheReadTokens != 14000 || rec.CacheHitRatePct < 80 {
		t.Fatalf("expected cache read accounting in receipt, got %+v", rec)
	}
	if rec.ToolsAllowed != 1 || rec.ToolsRehearsed != 1 {
		t.Fatalf("expected 1 allowed + 1 rehearsed tool, got ok=%d reh=%d", rec.ToolsAllowed, rec.ToolsRehearsed)
	}
	if rec.MCPDiet == nil || rec.MCPDiet.OriginalTools != 4 || rec.MCPDiet.AllowedTools != 2 {
		t.Fatalf("expected MCP diet 4 -> 2, got %+v", rec.MCPDiet)
	}

	termOut := receiptBuf.String()
	if !strings.Contains(termOut, "Fusebox Run Receipt") || !strings.Contains(termOut, "[REHEARSED] issue_refund") {
		t.Fatalf("unexpected terminal receipt:\n%s", termOut)
	}

	rawJSON, err := os.ReadFile(receiptJSONPath)
	if err != nil {
		t.Fatalf("read receipt JSON file: %v", err)
	}
	var parsed receipt.RunReceipt
	if err := json.Unmarshal(rawJSON, &parsed); err != nil {
		t.Fatalf("parse receipt JSON file: %v", err)
	}
	if parsed.RunID != rec.RunID || parsed.ToolsRehearsed != 1 {
		t.Fatalf("unexpected parsed JSON receipt: %+v", parsed)
	}

	mdBytes, err := os.ReadFile(ghSummaryPath)
	if err != nil {
		t.Fatalf("read GitHub summary file: %v", err)
	}
	if !strings.Contains(string(mdBytes), "### Fusebox Run Receipt") || !strings.Contains(string(mdBytes), "**REHEARSED** `issue_refund`") {
		t.Fatalf("unexpected GitHub summary markdown:\n%s", string(mdBytes))
	}

	if _, err := os.Stat(lockPath); err != nil {
		t.Fatalf("expected fusebox.lock to be written: %v", err)
	}
}
