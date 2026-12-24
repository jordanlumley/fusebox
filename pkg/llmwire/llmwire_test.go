package llmwire

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jordanlumley/fusebox/pkg/fuses"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestRewriteHelpers(t *testing.T) {
	rewritten, ok := RewriteTopLevelModel([]byte(`{"model":"gpt-4o","messages":[]}`), "gpt-4o-mini")
	if !ok || !strings.Contains(string(rewritten), `"gpt-4o-mini"`) {
		t.Fatalf("RewriteTopLevelModel failed: ok=%v out=%s", ok, rewritten)
	}

	oaiResp := []byte(`{"choices":[{"message":{"tool_calls":[{"id":"c1","function":{"name":"issue_refund","arguments":"{\"amount_usd\":1250}"}}]}}]}`)
	oaiEdited, ok := RewriteOpenAIToolCallArgs(oaiResp, 0, 0, `{"amount_usd":50}`)
	if !ok || !strings.Contains(string(oaiEdited), `\"amount_usd\":50`) {
		t.Fatalf("RewriteOpenAIToolCallArgs failed: ok=%v out=%s", ok, oaiEdited)
	}

	anthResp := []byte(`{"content":[{"type":"tool_use","id":"tu1","name":"issue_refund","input":{"amount_usd":1250}}]}`)
	anthEdited, ok := RewriteAnthropicToolUseInput(anthResp, 0, `{"amount_usd":50}`)
	if !ok {
		t.Fatalf("RewriteAnthropicToolUseInput failed")
	}
	var anthOut AnthropicResponse
	if err := json.Unmarshal(anthEdited, &anthOut); err != nil || string(anthOut.Content[0].Input) != `{"amount_usd":50}` {
		t.Fatalf("unexpected Anthropic rewrite: err=%v out=%s", err, anthEdited)
	}

	mcpReq := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"issue_refund","arguments":{"amount_usd":1250}}}`)
	mcpEdited, ok := RewriteMCPArguments(mcpReq, `{"amount_usd":75}`)
	if !ok || !strings.Contains(string(mcpEdited), `"amount_usd":75`) {
		t.Fatalf("RewriteMCPArguments failed: ok=%v out=%s", ok, mcpEdited)
	}
}

func TestRelayOpenAISSE_EditAndBlock(t *testing.T) {
	sse := strings.Join([]string{
		`data: {"model":"gpt-4o","choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"issue_refund","arguments":"{\"amount_usd\":"}}]}}]}`,
		`data: {"model":"gpt-4o","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1250}"}}]}}],"usage":{"prompt_tokens":100,"completion_tokens":20}}`,
		`data: [DONE]`,
		``,
	}, "\n")

	// 1. Edit-and-approve path rewrites streamed delta arguments
	rec := httptest.NewRecorder()
	sum := RelayOpenAISSE(rec, http.StatusOK, strings.NewReader(sse), "gpt-4o", func(tc StreamToolCall) StreamToolCallDecision {
		if tc.Name != "issue_refund" || tc.ArgsJSON != `{"amount_usd":1250}` {
			t.Fatalf("unexpected reconstructed tool call: %+v", tc)
		}
		return StreamToolCallDecision{Allow: true, EditedArgs: `{"amount_usd":50}`}
	})
	if sum.Blocked || sum.PromptTokens != 100 || sum.CompletionTokens != 20 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	if rec.Header().Get(protocol.HeaderArgsEdited) != "true" {
		t.Fatalf("expected X-Fusebox-Args-Edited header")
	}
	if !strings.Contains(rec.Body.String(), `\"amount_usd\":50`) {
		t.Fatalf("expected edited args in SSE body, got: %s", rec.Body.String())
	}

	// 2. Deny path blocks before flushing headers
	recBlock := httptest.NewRecorder()
	sumBlock := RelayOpenAISSE(recBlock, http.StatusOK, strings.NewReader(sse), "gpt-4o", func(tc StreamToolCall) StreamToolCallDecision {
		return StreamToolCallDecision{
			Allow: false,
			TripError: &fuses.TripError{
				HTTPStatus: http.StatusForbidden,
				Code:       protocol.ErrCodePolicyDenied,
				Message:    "blocked",
			},
		}
	})
	if !sumBlock.Blocked || recBlock.Code != http.StatusForbidden {
		t.Fatalf("expected HTTP 403 block, got blocked=%v status=%d", sumBlock.Blocked, recBlock.Code)
	}
}

func TestRelayAnthropicSSE_UsageAndEdit(t *testing.T) {
	sse := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"model":"claude-sonnet-4","usage":{"input_tokens":500,"cache_read_input_tokens":200}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu1","name":"issue_refund"}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"amount_usd\":1250}"}}`,
		``,
		`event: content_block_stop`,
		`data: {"type":"content_block_stop","index":0}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","usage":{"output_tokens":45}}`,
		``,
	}, "\n")

	rec := httptest.NewRecorder()
	sum := RelayAnthropicSSE(rec, http.StatusOK, strings.NewReader(sse), "claude-sonnet-4", func(tc StreamToolCall) StreamToolCallDecision {
		return StreamToolCallDecision{Allow: true, EditedArgs: `{"amount_usd":100}`}
	})
	if sum.PromptTokens != 500 || sum.CacheReadTokens != 200 || sum.CompletionTokens != 45 {
		t.Fatalf("expected 500 uncached prompt / 200 cache read / 45 completion tokens, got %+v", sum)
	}
	if !strings.Contains(rec.Body.String(), `\"amount_usd\":100`) {
		t.Fatalf("expected rewritten Anthropic input_json_delta, got: %s", rec.Body.String())
	}
}
