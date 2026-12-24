package llmwire

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/jordanlumley/fusebox/pkg/fuses"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

const (
	maxSSELineBytes      = 2 << 20 // 2 MiB max single SSE line
	maxBufferedToolBytes = 4 << 20 // 4 MiB cap on buffered SSE tool-call frames
)

// StreamToolCall captures a tool invocation reconstructed from incremental SSE deltas.
type StreamToolCall struct {
	ID       string
	Name     string
	ArgsJSON string
}

// StreamSummary holds token usage, streamed output size, and reconstructed tool calls from an SSE stream.
type StreamSummary struct {
	Model               string
	PromptTokens        int
	CacheCreationTokens int
	CacheReadTokens     int
	CompletionTokens    int
	OutputChars         int
	TotalBytes          int
	ResponsePreview     string
	ToolCalls           []StreamToolCall
	Blocked             bool
	TripError           *fuses.TripError
}

// StreamToolCallDecision communicates whether a reconstructed streamed tool call may be flushed.
type StreamToolCallDecision struct {
	Allow      bool
	EditedArgs string
	TripError  *fuses.TripError
}

// StreamToolCallGate evaluates a reconstructed tool call before its buffered SSE frames are flushed.
type StreamToolCallGate func(tc StreamToolCall) StreamToolCallDecision

// RelayOpenAISSE streams an upstream OpenAI text/event-stream response directly to w
// while extracting model, usage, char-based fallback size, and gating streamed delta.tool_calls.
func RelayOpenAISSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string, gate StreamToolCallGate) StreamSummary {
	flusher, canFlush := w.(http.Flusher)
	wroteHeader := false
	writeHeaders := func() {
		if wroteHeader {
			return
		}
		w.Header().Del("Content-Encoding")
		w.Header().Del("Content-Length")
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(statusCode)
		wroteHeader = true
	}
	writeLine := func(line []byte) {
		writeHeaders()
		_, _ = w.Write(line)
		_, _ = w.Write([]byte("\n"))
		if canFlush {
			flusher.Flush()
		}
	}

	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSELineBytes)

	sum := StreamSummary{Model: defaultModel}
	type partialTool struct {
		id   string
		name string
		args strings.Builder
	}
	byIdx := make(map[int]*partialTool)
	buffering := false
	bufferedBytes := 0
	var bufferedLines [][]byte

	for scanner.Scan() {
		line := scanner.Bytes()
		sum.TotalBytes += len(line) + 1

		if bytes.HasPrefix(line, []byte("data:")) {
			payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
			if len(payload) > 0 && !bytes.Equal(payload, []byte("[DONE]")) {
				var chunk struct {
					Model   string       `json:"model"`
					Usage   *OpenAIUsage `json:"usage"`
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
				if json.Unmarshal(payload, &chunk) == nil {
					if chunk.Model != "" {
						sum.Model = chunk.Model
					}
					if chunk.Usage != nil && (chunk.Usage.PromptTokens > 0 || chunk.Usage.CompletionTokens > 0) {
						cached := 0
						if chunk.Usage.PromptTokensDetails != nil && chunk.Usage.PromptTokensDetails.CachedTokens > 0 {
							cached = chunk.Usage.PromptTokensDetails.CachedTokens
						}
						uncached := chunk.Usage.PromptTokens - cached
						if uncached < 0 {
							uncached = 0
						}
						sum.PromptTokens = uncached
						sum.CacheReadTokens = cached
						sum.CompletionTokens = chunk.Usage.CompletionTokens
					}
					for _, ch := range chunk.Choices {
						sum.OutputChars += len(ch.Delta.Content)
						if len(ch.Delta.ToolCalls) > 0 && gate != nil {
							buffering = true
						}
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
			}
		}

		if buffering {
			bufferedBytes += len(line)
			if bufferedBytes > maxBufferedToolBytes {
				return sum
			}
			cp := make([]byte, len(line))
			copy(cp, line)
			bufferedLines = append(bufferedLines, cp)
		} else {
			writeLine(line)
		}
	}

	var idxs []int
	if len(byIdx) > 0 {
		idxs = make([]int, 0, len(byIdx))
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

	if buffering && gate != nil {
		editedByIdx := make(map[int]string)
		tcPos := 0
		for _, idx := range idxs {
			pt := byIdx[idx]
			if pt.name == "" {
				continue
			}
			tc := sum.ToolCalls[tcPos]
			dec := gate(tc)
			if !dec.Allow {
				sum.Blocked = true
				sum.TripError = dec.TripError
				if !wroteHeader {
					WriteTripError(w, dec.TripError)
				} else {
					WriteOpenAISSEError(w, flusher, canFlush, dec.TripError)
				}
				return sum
			}
			if dec.EditedArgs != "" {
				editedByIdx[idx] = dec.EditedArgs
				sum.ToolCalls[tcPos].ArgsJSON = dec.EditedArgs
			}
			tcPos++
		}

		if len(editedByIdx) > 0 {
			bufferedLines = rewriteOpenAISSELines(bufferedLines, editedByIdx)
			if !wroteHeader {
				w.Header().Set(protocol.HeaderArgsEdited, "true")
			}
		}
		for _, line := range bufferedLines {
			writeLine(line)
		}
		return sum
	}

	if !wroteHeader {
		writeHeaders()
	}
	return sum
}

// RelayAnthropicSSE streams an upstream Anthropic Messages text/event-stream response
// directly to w while extracting usage and gating content_block_start/delta tool_use calls.
func RelayAnthropicSSE(w http.ResponseWriter, statusCode int, body io.Reader, defaultModel string, gate StreamToolCallGate) StreamSummary {
	flusher, canFlush := w.(http.Flusher)
	wroteHeader := false
	writeHeaders := func() {
		if wroteHeader {
			return
		}
		w.Header().Del("Content-Encoding")
		w.Header().Del("Content-Length")
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(statusCode)
		wroteHeader = true
	}
	writeLine := func(line []byte) {
		writeHeaders()
		_, _ = w.Write(line)
		_, _ = w.Write([]byte("\n"))
		if canFlush {
			flusher.Flush()
		}
	}

	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSELineBytes)

	sum := StreamSummary{Model: defaultModel}
	var inTok, cacheCreateTok, cacheReadTok, outTok int

	type partialTool struct {
		id   string
		name string
		args strings.Builder
	}
	byIdx := make(map[int]*partialTool)

	buffering := false
	var currentFrame [][]byte
	var bufferedFrames [][][]byte
	anthropicBufferedBytes := 0

	flushCurrentFrame := func() {
		if len(currentFrame) == 0 {
			return
		}
		if buffering {
			for _, l := range currentFrame {
				anthropicBufferedBytes += len(l)
			}
			if anthropicBufferedBytes <= maxBufferedToolBytes {
				bufferedFrames = append(bufferedFrames, currentFrame)
			}
		} else {
			for _, l := range currentFrame {
				writeLine(l)
			}
		}
		currentFrame = nil
	}

	for scanner.Scan() {
		rawLine := scanner.Bytes()
		sum.TotalBytes += len(rawLine) + 1
		line := make([]byte, len(rawLine))
		copy(line, rawLine)
		currentFrame = append(currentFrame, line)

		if bytes.HasPrefix(line, []byte("data:")) {
			payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
			if len(payload) > 0 {
				var ev struct {
					Type    string `json:"type"`
					Index   int    `json:"index"`
					Message *struct {
						Model string          `json:"model"`
						Usage *AnthropicUsage `json:"usage"`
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
					Usage *AnthropicUsage `json:"usage"`
				}
				if json.Unmarshal(payload, &ev) == nil {
					switch ev.Type {
					case "message_start":
						if ev.Message != nil {
							if ev.Message.Model != "" {
								sum.Model = ev.Message.Model
							}
							if ev.Message.Usage != nil {
								if ev.Message.Usage.InputTokens > 0 {
									inTok = ev.Message.Usage.InputTokens
								}
								if ev.Message.Usage.CacheCreationInputTokens > 0 {
									cacheCreateTok = ev.Message.Usage.CacheCreationInputTokens
								}
								if ev.Message.Usage.CacheReadInputTokens > 0 {
									cacheReadTok = ev.Message.Usage.CacheReadInputTokens
								}
								if ev.Message.Usage.OutputTokens > 0 {
									outTok = ev.Message.Usage.OutputTokens
								}
							}
						}
					case "content_block_start":
						if ev.ContentBlock != nil && ev.ContentBlock.Type == "tool_use" {
							byIdx[ev.Index] = &partialTool{
								id:   ev.ContentBlock.ID,
								name: ev.ContentBlock.Name,
							}
							if gate != nil {
								buffering = true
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
								inTok = ev.Usage.InputTokens
							}
							if ev.Usage.CacheCreationInputTokens > 0 {
								cacheCreateTok = ev.Usage.CacheCreationInputTokens
							}
							if ev.Usage.CacheReadInputTokens > 0 {
								cacheReadTok = ev.Usage.CacheReadInputTokens
							}
							if ev.Usage.OutputTokens > 0 {
								outTok = ev.Usage.OutputTokens
							}
						}
					}
				}
			}
		}

		if len(line) == 0 {
			flushCurrentFrame()
		}
	}
	flushCurrentFrame()

	sum.PromptTokens = inTok
	sum.CacheCreationTokens = cacheCreateTok
	sum.CacheReadTokens = cacheReadTok
	sum.CompletionTokens = outTok

	var idxs []int
	if len(byIdx) > 0 {
		idxs = make([]int, 0, len(byIdx))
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

	if buffering && gate != nil {
		editedByIdx := make(map[int]string)
		tcPos := 0
		for _, idx := range idxs {
			pt := byIdx[idx]
			if pt.name == "" {
				continue
			}
			tc := sum.ToolCalls[tcPos]
			dec := gate(tc)
			if !dec.Allow {
				sum.Blocked = true
				sum.TripError = dec.TripError
				if !wroteHeader {
					WriteTripError(w, dec.TripError)
				} else {
					WriteAnthropicSSEError(w, flusher, canFlush, dec.TripError)
				}
				return sum
			}
			if dec.EditedArgs != "" {
				editedByIdx[idx] = dec.EditedArgs
				sum.ToolCalls[tcPos].ArgsJSON = dec.EditedArgs
			}
			tcPos++
		}

		if len(editedByIdx) > 0 {
			bufferedFrames = rewriteAnthropicSSEFrames(bufferedFrames, editedByIdx)
			if !wroteHeader {
				w.Header().Set(protocol.HeaderArgsEdited, "true")
			}
		}
		for _, frame := range bufferedFrames {
			for _, l := range frame {
				writeLine(l)
			}
		}
		return sum
	}

	if !wroteHeader {
		writeHeaders()
	}
	return sum
}

// WriteTripError writes a structured Fusebox trip error JSON envelope.
func WriteTripError(w http.ResponseWriter, trip *fuses.TripError) {
	if trip == nil {
		trip = &fuses.TripError{
			HTTPStatus: http.StatusForbidden,
			Code:       protocol.ErrCodePolicyDenied,
			Message:    "Tool call blocked by Fusebox policy",
		}
	}
	status := trip.HTTPStatus
	if status == 0 {
		status = http.StatusForbidden
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": trip})
}

// WriteOpenAISSEError writes a mid-stream OpenAI-compatible SSE error frame.
func WriteOpenAISSEError(w http.ResponseWriter, flusher http.Flusher, canFlush bool, trip *fuses.TripError) {
	if trip == nil {
		trip = &fuses.TripError{
			HTTPStatus: http.StatusForbidden,
			Code:       protocol.ErrCodePolicyDenied,
			Message:    "Streamed tool call blocked by Fusebox policy",
		}
	}
	raw, _ := json.Marshal(map[string]any{"error": trip})
	_, _ = w.Write([]byte("data: "))
	_, _ = w.Write(raw)
	_, _ = w.Write([]byte("\n\ndata: [DONE]\n\n"))
	if canFlush {
		flusher.Flush()
	}
}

// WriteAnthropicSSEError writes a mid-stream Anthropic-compatible SSE error event.
func WriteAnthropicSSEError(w http.ResponseWriter, flusher http.Flusher, canFlush bool, trip *fuses.TripError) {
	if trip == nil {
		trip = &fuses.TripError{
			HTTPStatus: http.StatusForbidden,
			Code:       protocol.ErrCodePolicyDenied,
			Message:    "Streamed tool call blocked by Fusebox policy",
		}
	}
	errType := trip.Code
	if errType == "" {
		errType = protocol.ErrCodePolicyDenied
	}
	payload := map[string]any{
		"type": "error",
		"error": map[string]any{
			"type":    errType,
			"code":    trip.Code,
			"fuse":    trip.Fuse,
			"run_id":  trip.RunID,
			"rule":    trip.Rule,
			"tool":    trip.Tool,
			"message": trip.Message,
		},
	}
	raw, _ := json.Marshal(payload)
	_, _ = w.Write([]byte("event: error\ndata: "))
	_, _ = w.Write(raw)
	_, _ = w.Write([]byte("\n\n"))
	if canFlush {
		flusher.Flush()
	}
}

func rewriteOpenAISSELines(lines [][]byte, editedByIdx map[int]string) [][]byte {
	replaced := make(map[int]bool, len(editedByIdx))
	out := make([][]byte, 0, len(lines))
	for _, line := range lines {
		if !bytes.HasPrefix(line, []byte("data:")) {
			out = append(out, line)
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
			out = append(out, line)
			continue
		}
		var doc map[string]any
		if json.Unmarshal(payload, &doc) != nil {
			out = append(out, line)
			continue
		}
		choices, ok := doc["choices"].([]any)
		if !ok {
			out = append(out, line)
			continue
		}
		modified := false
		for _, c := range choices {
			chMap, ok := c.(map[string]any)
			if !ok {
				continue
			}
			delta, ok := chMap["delta"].(map[string]any)
			if !ok {
				continue
			}
			tcs, ok := delta["tool_calls"].([]any)
			if !ok {
				continue
			}
			for _, rawTC := range tcs {
				tcMap, ok := rawTC.(map[string]any)
				if !ok {
					continue
				}
				idxF, ok := tcMap["index"].(float64)
				if !ok {
					continue
				}
				idx := int(idxF)
				newArgs, wantEdit := editedByIdx[idx]
				if !wantEdit {
					continue
				}
				fnMap, ok := tcMap["function"].(map[string]any)
				if !ok {
					fnMap = map[string]any{}
					tcMap["function"] = fnMap
				}
				if !replaced[idx] {
					fnMap["arguments"] = newArgs
					replaced[idx] = true
					modified = true
				} else {
					fnMap["arguments"] = ""
					modified = true
				}
			}
		}
		if modified {
			if raw, err := json.Marshal(doc); err == nil {
				out = append(out, append([]byte("data: "), raw...))
				continue
			}
		}
		out = append(out, line)
	}
	return out
}

func makeAnthropicInputDeltaFrame(idx int, partialJSON string) [][]byte {
	raw, _ := json.Marshal(map[string]any{
		"type":  "content_block_delta",
		"index": idx,
		"delta": map[string]any{
			"type":         "input_json_delta",
			"partial_json": partialJSON,
		},
	})
	return [][]byte{
		[]byte("event: content_block_delta"),
		append([]byte("data: "), raw...),
		[]byte(""),
	}
}

func rewriteAnthropicSSEFrames(frames [][][]byte, editedByIdx map[int]string) [][][]byte {
	replaced := make(map[int]bool, len(editedByIdx))
	out := make([][][]byte, 0, len(frames))

	for _, frame := range frames {
		dataIdx := -1
		var ev struct {
			Type  string `json:"type"`
			Index int    `json:"index"`
			Delta *struct {
				Type string `json:"type"`
			} `json:"delta"`
		}
		for i, line := range frame {
			if bytes.HasPrefix(line, []byte("data:")) {
				payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
				if json.Unmarshal(payload, &ev) == nil {
					dataIdx = i
				}
				break
			}
		}

		if dataIdx >= 0 && ev.Type == "content_block_delta" && ev.Delta != nil && ev.Delta.Type == "input_json_delta" {
			if newArgs, wantEdit := editedByIdx[ev.Index]; wantEdit {
				if !replaced[ev.Index] {
					var doc map[string]any
					payload := bytes.TrimSpace(bytes.TrimPrefix(frame[dataIdx], []byte("data:")))
					if json.Unmarshal(payload, &doc) == nil {
						if deltaMap, ok := doc["delta"].(map[string]any); ok {
							deltaMap["partial_json"] = newArgs
							if raw, err := json.Marshal(doc); err == nil {
								newFrame := make([][]byte, len(frame))
								copy(newFrame, frame)
								newFrame[dataIdx] = append([]byte("data: "), raw...)
								out = append(out, newFrame)
								replaced[ev.Index] = true
								continue
							}
						}
					}
				} else {
					continue
				}
			}
		}

		if dataIdx >= 0 && ev.Type == "content_block_stop" {
			if newArgs, wantEdit := editedByIdx[ev.Index]; wantEdit && !replaced[ev.Index] {
				out = append(out, makeAnthropicInputDeltaFrame(ev.Index, newArgs))
				replaced[ev.Index] = true
			}
		}

		if dataIdx >= 0 && (ev.Type == "message_delta" || ev.Type == "message_stop") {
			var missing []int
			for idx := range editedByIdx {
				if !replaced[idx] {
					missing = append(missing, idx)
				}
			}
			sort.Ints(missing)
			for _, idx := range missing {
				out = append(out, makeAnthropicInputDeltaFrame(idx, editedByIdx[idx]))
				replaced[idx] = true
			}
		}

		out = append(out, frame)
	}

	return out
}
