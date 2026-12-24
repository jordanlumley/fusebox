package llmwire

import (
	"encoding/json"
	"net/http"
)

// OpenAI wire types for /v1/chat/completions.
type OpenAIRequest struct {
	Model    string          `json:"model"`
	Stream   bool            `json:"stream"`
	Messages []OpenAIMessage `json:"messages"`
}

type OpenAIMessage struct {
	Role      string           `json:"role"`
	Content   any              `json:"content"`
	ToolCalls []OpenAIToolCall `json:"tool_calls"`
}

type OpenAIToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type OpenAIUsage struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	TotalTokens         int `json:"total_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details,omitempty"`
}

type OpenAIResponse struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index   int           `json:"index"`
		Message OpenAIMessage `json:"message"`
	} `json:"choices"`
	Usage *OpenAIUsage `json:"usage"`
}

// Anthropic wire types for /v1/messages.
type AnthropicRequest struct {
	Model    string             `json:"model"`
	Stream   bool               `json:"stream"`
	Messages []AnthropicMessage `json:"messages"`
}

type AnthropicMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type AnthropicContentBlock struct {
	Type  string          `json:"type"`
	ID    string          `json:"id,omitempty"`
	Name  string          `json:"name,omitempty"`
	Input json.RawMessage `json:"input,omitempty"`
	Text  string          `json:"text,omitempty"`
}

type AnthropicUsage struct {
	InputTokens              int `json:"input_tokens"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens"`
	OutputTokens             int `json:"output_tokens"`
}

type AnthropicResponse struct {
	ID      string                  `json:"id"`
	Model   string                  `json:"model"`
	Content []AnthropicContentBlock `json:"content"`
	Usage   *AnthropicUsage         `json:"usage"`
}

// MCP JSON-RPC 2.0 wire request for /mcp.
type MCPRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Method  string `json:"method"`
	Params  struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"params"`
}

// RewriteTopLevelModel replaces the top-level "model" field in a JSON request body.
func RewriteTopLevelModel(raw []byte, newModel string) ([]byte, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false
	}
	m["model"] = newModel
	out, err := json.Marshal(m)
	if err != nil {
		return nil, false
	}
	return out, true
}

// RewriteOpenAIToolCallArgs rewrites choices[choiceIdx].message.tool_calls[toolIdx].function.arguments.
func RewriteOpenAIToolCallArgs(raw []byte, choiceIdx, toolIdx int, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	choices, ok := doc["choices"].([]any)
	if !ok || choiceIdx < 0 || choiceIdx >= len(choices) {
		return nil, false
	}
	chMap, ok := choices[choiceIdx].(map[string]any)
	if !ok {
		return nil, false
	}
	msgMap, ok := chMap["message"].(map[string]any)
	if !ok {
		return nil, false
	}
	tcs, ok := msgMap["tool_calls"].([]any)
	if !ok || toolIdx < 0 || toolIdx >= len(tcs) {
		return nil, false
	}
	tcMap, ok := tcs[toolIdx].(map[string]any)
	if !ok {
		return nil, false
	}
	fnMap, ok := tcMap["function"].(map[string]any)
	if !ok {
		return nil, false
	}
	fnMap["arguments"] = newArgsJSON
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

// RewriteAnthropicToolUseInput rewrites content[blockIdx].input in an Anthropic Messages response.
func RewriteAnthropicToolUseInput(raw []byte, blockIdx int, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	content, ok := doc["content"].([]any)
	if !ok || blockIdx < 0 || blockIdx >= len(content) {
		return nil, false
	}
	blk, ok := content[blockIdx].(map[string]any)
	if !ok {
		return nil, false
	}
	var newInput any
	if err := json.Unmarshal([]byte(newArgsJSON), &newInput); err != nil {
		return nil, false
	}
	blk["input"] = newInput
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

// RewriteMCPArguments rewrites params.arguments in an MCP JSON-RPC 2.0 request.
func RewriteMCPArguments(raw []byte, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	params, ok := doc["params"].(map[string]any)
	if !ok {
		return nil, false
	}
	var newArgs any
	if err := json.Unmarshal([]byte(newArgsJSON), &newArgs); err != nil {
		return nil, false
	}
	params["arguments"] = newArgs
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

// CopyUpstreamHeaders copies safe diagnostic and session headers from an upstream provider response
// while clearing Content-Encoding and Content-Length so the response body can be modified cleanly.
func CopyUpstreamHeaders(w http.ResponseWriter, src http.Header) {
	for _, h := range []string{"X-Request-Id", "Openai-Organization", "Anthropic-Organization-Id", "Mcp-Session-Id", "Mcp-Protocol-Version"} {
		if v := src.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.Header().Del("Content-Encoding")
	w.Header().Del("Content-Length")
}

// IsMCPErrorResponse returns true when a JSON-RPC 2.0 MCP response contains a
// top-level error object or a tool execution result with result.isError == true.
func IsMCPErrorResponse(raw []byte) bool {
	var doc struct {
		Error  any `json:"error"`
		Result *struct {
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return false
	}
	return doc.Error != nil || (doc.Result != nil && doc.Result.IsError)
}
