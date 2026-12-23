package proxy

import (
	"io"
	"net/http"

	"github.com/jordanlumley/fusebox/pkg/llmwire"
)

// Type aliases onto pkg/llmwire so callers keep full compatibility.
type (
	StreamToolCall         = llmwire.StreamToolCall
	StreamSummary          = llmwire.StreamSummary
	StreamToolCallDecision = llmwire.StreamToolCallDecision
	StreamToolCallGate     = llmwire.StreamToolCallGate
)

// RelayOpenAISSE streams an upstream OpenAI text/event-stream response directly to w
// with zero buffering while extracting model, usage, and streamed delta.tool_calls.
func RelayOpenAISSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string) StreamSummary {
	return llmwire.RelayOpenAISSE(w, statusCode, body, defaultModel, nil)
}

func relayOpenAISSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string, gate StreamToolCallGate) StreamSummary {
	return llmwire.RelayOpenAISSE(w, statusCode, body, defaultModel, gate)
}

// RelayAnthropicSSE streams an upstream Anthropic Messages text/event-stream response
// directly to w while extracting usage and content_block tool_use invocations.
func RelayAnthropicSSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string) StreamSummary {
	return llmwire.RelayAnthropicSSE(w, statusCode, body, defaultModel, nil)
}

func relayAnthropicSSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string, gate StreamToolCallGate) StreamSummary {
	return llmwire.RelayAnthropicSSE(w, statusCode, body, defaultModel, gate)
}
