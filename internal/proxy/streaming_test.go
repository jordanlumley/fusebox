package proxy_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jordanlumley/fusebox/internal/proxy"
)

func TestRelayOpenAISSEParsesUsageAndStreamedToolCalls(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"id":"chatcmpl-1","model":"gpt-4o","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"search_orders","arguments":"{\"id\":"}}]}}]}`,
		``,
		`data: {"id":"chatcmpl-1","model":"gpt-4o","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"ORD-ERR\"}"}}]}}],"usage":{"prompt_tokens":410,"completion_tokens":38,"total_tokens":448}}`,
		``,
		`data: [DONE]`,
		``,
	}, "\n")

	rec := httptest.NewRecorder()
	sum := proxy.RelayOpenAISSE(rec, http.StatusOK, strings.NewReader(stream), "gpt-4o-mini")

	if !rec.Flushed {
		t.Fatalf("expected immediate flush on SSE relay")
	}
	if sum.Model != "gpt-4o" || sum.PromptTokens != 410 || sum.CompletionTokens != 38 {
		t.Fatalf("unexpected OpenAI SSE summary: %+v", sum)
	}
	if len(sum.ToolCalls) != 1 || sum.ToolCalls[0].Name != "search_orders" || sum.ToolCalls[0].ArgsJSON != `{"id":"ORD-ERR"}` {
		t.Fatalf("unexpected streamed tool calls: %+v", sum.ToolCalls)
	}
	if !strings.Contains(rec.Body.String(), "data: [DONE]") {
		t.Fatalf("expected [DONE] relayed to client")
	}
}

func TestRelayAnthropicSSEParsesUsageAndToolUseBlocks(t *testing.T) {
	stream := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_1","model":"claude-sonnet-4","usage":{"input_tokens":520,"output_tokens":0}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"search_orders"}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"id\":"}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"ORD-ERR\"}"}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":75}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")

	rec := httptest.NewRecorder()
	sum := proxy.RelayAnthropicSSE(rec, http.StatusOK, strings.NewReader(stream), "claude-3-5-haiku")

	if !rec.Flushed {
		t.Fatalf("expected immediate flush on Anthropic SSE relay")
	}
	if sum.Model != "claude-sonnet-4" || sum.PromptTokens != 520 || sum.CompletionTokens != 75 {
		t.Fatalf("unexpected Anthropic SSE summary: %+v", sum)
	}
	if len(sum.ToolCalls) != 1 || sum.ToolCalls[0].ID != "toolu_1" || sum.ToolCalls[0].Name != "search_orders" || sum.ToolCalls[0].ArgsJSON != `{"id":"ORD-ERR"}` {
		t.Fatalf("unexpected Anthropic streamed tool calls: %+v", sum.ToolCalls)
	}
}

func TestRelayAnthropicSSEIncludesCacheTokens(t *testing.T) {
	stream := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_cache","model":"claude-sonnet-4","usage":{"input_tokens":120,"cache_creation_input_tokens":1500,"cache_read_input_tokens":8000,"output_tokens":5}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Cached answer."}}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":42}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")

	rec := httptest.NewRecorder()
	sum := proxy.RelayAnthropicSSE(rec, http.StatusOK, strings.NewReader(stream), "claude-sonnet-4")

	if sum.PromptTokens != 120 || sum.CacheCreationTokens != 1500 || sum.CacheReadTokens != 8000 || sum.CompletionTokens != 42 {
		t.Fatalf("expected PromptTokens=120 CacheCreationTokens=1500 CacheReadTokens=8000 CompletionTokens=42, got %+v", sum)
	}
}
