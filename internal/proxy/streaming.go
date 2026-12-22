package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sort"
	"strings"
)

// StreamToolCall captures a tool invocation reconstructed from incremental SSE deltas.
type StreamToolCall struct {
	ID       string
	Name     string
	ArgsJSON string
}

// StreamSummary holds token usage, streamed output size, and reconstructed tool calls from an SSE stream.
type StreamSummary struct {
	Model            string
	PromptTokens     int
	CompletionTokens int
	OutputChars      int
	TotalBytes       int
	ToolCalls        []StreamToolCall
}

// RelayOpenAISSE streams an upstream OpenAI text/event-stream response directly to w
// with zero buffering (flushing every line via http.Flusher) while extracting model,
// usage, char-based fallback size, and streamed delta.tool_calls.
func RelayOpenAISSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string) StreamSummary {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(statusCode)

	flusher, canFlush := w.(http.Flusher)
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

	sum := StreamSummary{Model: defaultModel}
	type partialTool struct {
		id   string
		name string
		args strings.Builder
	}
	byIdx := make(map[int]*partialTool)

	for scanner.Scan() {
		line := scanner.Bytes()
		sum.TotalBytes += len(line) + 1
		_, _ = w.Write(line)
		_, _ = w.Write([]byte("\n"))
		if canFlush {
			flusher.Flush()
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
			continue
		}

		var chunk struct {
			Model   string       `json:"model"`
			Usage   *openAIUsage `json:"usage"`
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if json.Unmarshal(payload, &chunk) != nil {
			continue
		}
		if chunk.Model != "" {
			sum.Model = chunk.Model
		}
		if chunk.Usage != nil && (chunk.Usage.PromptTokens > 0 || chunk.Usage.CompletionTokens > 0) {
			sum.PromptTokens = chunk.Usage.PromptTokens
			sum.CompletionTokens = chunk.Usage.CompletionTokens
		}
		for _, ch := range chunk.Choices {
			sum.OutputChars += len(ch.Delta.Content)
			for _, tc := range ch.Delta.ToolCalls {
				pt, ok := byIdx[tc.Index]
				if !ok {
					pt = &partialTool{}
					byIdx[tc.Index] = pt
				}
				if tc.ID != "" {
					pt.id = tc.ID
				}
				if tc.Function.Name != "" {
					pt.name = tc.Function.Name
				}
				if tc.Function.Arguments != "" {
					pt.args.WriteString(tc.Function.Arguments)
					sum.OutputChars += len(tc.Function.Arguments)
				}
			}
		}
	}

	if len(byIdx) > 0 {
		idxs := make([]int, 0, len(byIdx))
		for idx := range byIdx {
			idxs = append(idxs, idx)
		}
		sort.Ints(idxs)
		for _, idx := range idxs {
			pt := byIdx[idx]
			if pt.name != "" {
				sum.ToolCalls = append(sum.ToolCalls, StreamToolCall{
					ID:       pt.id,
					Name:     pt.name,
					ArgsJSON: pt.args.String(),
				})
			}
		}
	}

	return sum
}

// RelayAnthropicSSE streams an upstream Anthropic Messages text/event-stream response
// directly to w with immediate flushing while parsing message_start/message_delta usage
// and content_block_start/content_block_delta tool_use invocations.
func RelayAnthropicSSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string) StreamSummary {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(statusCode)

	flusher, canFlush := w.(http.Flusher)
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

	sum := StreamSummary{Model: defaultModel}
	type partialTool struct {
		id   string
		name string
		args strings.Builder
	}
	byIdx := make(map[int]*partialTool)

	for scanner.Scan() {
		line := scanner.Bytes()
		sum.TotalBytes += len(line) + 1
		_, _ = w.Write(line)
		_, _ = w.Write([]byte("\n"))
		if canFlush {
			flusher.Flush()
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(payload) == 0 {
			continue
		}

		var ev struct {
			Type    string `json:"type"`
			Index   int    `json:"index"`
			Message *struct {
				Model string `json:"model"`
				Usage *struct {
					InputTokens  int `json:"input_tokens"`
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			} `json:"message"`
			ContentBlock *struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"content_block"`
			Delta *struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				PartialJSON string `json:"partial_json"`
			} `json:"delta"`
			Usage *struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(payload, &ev) != nil {
			continue
		}

		switch ev.Type {
		case "message_start":
			if ev.Message != nil {
				if ev.Message.Model != "" {
					sum.Model = ev.Message.Model
				}
				if ev.Message.Usage != nil {
					if ev.Message.Usage.InputTokens > 0 {
						sum.PromptTokens = ev.Message.Usage.InputTokens
					}
					if ev.Message.Usage.OutputTokens > 0 {
						sum.CompletionTokens = ev.Message.Usage.OutputTokens
					}
				}
			}
		case "content_block_start":
			if ev.ContentBlock != nil && ev.ContentBlock.Type == "tool_use" {
				byIdx[ev.Index] = &partialTool{
					id:   ev.ContentBlock.ID,
					name: ev.ContentBlock.Name,
				}
			}
		case "content_block_delta":
			if ev.Delta != nil {
				if ev.Delta.Text != "" {
					sum.OutputChars += len(ev.Delta.Text)
				}
				if ev.Delta.PartialJSON != "" {
					sum.OutputChars += len(ev.Delta.PartialJSON)
					if pt, ok := byIdx[ev.Index]; ok {
						pt.args.WriteString(ev.Delta.PartialJSON)
					}
				}
			}
		case "message_delta":
			if ev.Usage != nil {
				if ev.Usage.InputTokens > 0 {
					sum.PromptTokens = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > 0 {
					sum.CompletionTokens = ev.Usage.OutputTokens
				}
			}
		}
	}

	if len(byIdx) > 0 {
		idxs := make([]int, 0, len(byIdx))
		for idx := range byIdx {
			idxs = append(idxs, idx)
		}
		sort.Ints(idxs)
		for _, idx := range idxs {
			pt := byIdx[idx]
			if pt.name != "" {
				args := pt.args.String()
				if strings.TrimSpace(args) == "" {
					args = "{}"
				}
				sum.ToolCalls = append(sum.ToolCalls, StreamToolCall{
					ID:       pt.id,
					Name:     pt.name,
					ArgsJSON: args,
				})
			}
		}
	}

	return sum
}
