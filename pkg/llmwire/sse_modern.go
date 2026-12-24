package llmwire

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func appendBoundedUTF8(b *strings.Builder, delta string, limit int) {
	if delta == "" || b.Len() >= limit {
		return
	}
	rem := limit - b.Len()
	if len(delta) > rem {
		delta = TruncateUTF8(delta, rem)
	}
	b.WriteString(delta)
}

// RelayOpenAIResponsesSSE streams an upstream OpenAI /v1/responses SSE response
// directly to w while gating function_call items, rewriting arguments on Edit &
// Approve (including inside the final response.completed.response.output[]), and
// capturing bounded text + usage telemetry.
func RelayOpenAIResponsesSSE(
	w http.ResponseWriter,
	statusCode int,
	body io.Reader,
	defaultModel string,
	gate StreamToolCallGate,
) StreamSummary {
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
	writeBlock := func(lines [][]byte) {
		writeHeaders()
		for _, ln := range lines {
			_, _ = w.Write(ln)
			_, _ = w.Write([]byte("\n"))
		}
		_, _ = w.Write([]byte("\n"))
		if canFlush {
			flusher.Flush()
		}
	}

	sum := StreamSummary{Model: defaultModel}
	type partialRespTool struct {
		idx      int
		callID   string
		name     string
		args     strings.Builder
		fallback string
	}
	activeTools := make(map[int]*partialRespTool)
	editedByCallID := make(map[string]string)
	editedByName := make(map[string]string)
	var bufferedBlocks [][][]byte
	buffering := false
	bufferedBytes := 0
	var textBuf strings.Builder

	flushTools := func() bool {
		if len(activeTools) == 0 {
			for _, blk := range bufferedBlocks {
				writeBlock(blk)
			}
			bufferedBlocks = nil
			bufferedBytes = 0
			buffering = false
			return true
		}
		idxs := make([]int, 0, len(activeTools))
		for idx := range activeTools {
			idxs = append(idxs, idx)
		}
		sort.Ints(idxs)

		for _, idx := range idxs {
			pt := activeTools[idx]
			args := strings.TrimSpace(pt.args.String())
			if args == "" {
				args = strings.TrimSpace(pt.fallback)
			}
			if args == "" {
				args = "{}"
			}
			tc := StreamToolCall{ID: pt.callID, Name: pt.name, ArgsJSON: args}
			if gate != nil {
				dec := gate(tc)
				if !dec.Allow {
					sum.Blocked = true
					sum.TripError = dec.TripError
					sum.ToolCalls = append(sum.ToolCalls, tc)
					writeHeaders()
					payload, _ := json.Marshal(protocol.ErrorEnvelope{Error: dec.TripError})
					_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", payload)
					if canFlush {
						flusher.Flush()
					}
					return false
				}
				if strings.TrimSpace(dec.EditedArgs) != "" {
					edited := strings.TrimSpace(dec.EditedArgs)
					tc.ArgsJSON = edited
					if pt.callID != "" {
						editedByCallID[pt.callID] = edited
					}
					if pt.name != "" {
						editedByName[pt.name] = edited
					}
					bufferedBlocks = rewriteResponsesSSEBlocks(bufferedBlocks, idx, edited)
				}
			}
			sum.ToolCalls = append(sum.ToolCalls, tc)
		}

		for _, blk := range bufferedBlocks {
			writeBlock(blk)
		}
		bufferedBlocks = nil
		bufferedBytes = 0
		activeTools = make(map[int]*partialRespTool)
		buffering = false
		return true
	}

	processBlock := func(lines [][]byte) bool {
		if len(lines) == 0 {
			return true
		}
		payload := extractSSEBlockData(lines)
		if len(payload) == 0 {
			if buffering {
				bufferedBlocks = append(bufferedBlocks, lines)
			} else {
				writeBlock(lines)
			}
			return true
		}
		var chunk map[string]any
		if json.Unmarshal(payload, &chunk) != nil {
			if buffering {
				bufferedBlocks = append(bufferedBlocks, lines)
			} else {
				writeBlock(lines)
			}
			return true
		}

		if respObj, ok := chunk["response"].(map[string]any); ok {
			if m, ok := respObj["model"].(string); ok && m != "" {
				sum.Model = m
			}
			if u, ok := respObj["usage"].(map[string]any); ok {
				cached := 0
				if details, ok := u["input_tokens_details"].(map[string]any); ok {
					if cv, ok := details["cached_tokens"].(float64); ok && int(cv) > 0 {
						cached = int(cv)
					}
				}
				if v, ok := u["input_tokens"].(float64); ok {
					uncached := int(v) - cached
					if uncached < 0 {
						uncached = 0
					}
					if uncached > sum.PromptTokens {
						sum.PromptTokens = uncached
					}
					if cached > sum.CacheReadTokens {
						sum.CacheReadTokens = cached
					}
				}
				if v, ok := u["output_tokens"].(float64); ok && int(v) > sum.CompletionTokens {
					sum.CompletionTokens = int(v)
				}
			}
		}

		evType, _ := chunk["type"].(string)
		switch evType {
		case "response.output_text.delta":
			if txt, ok := chunk["delta"].(string); ok && txt != "" {
				sum.OutputChars += len(txt)
				appendBoundedUTF8(&textBuf, txt, DefaultPayloadPreviewLimit)
			}
		case "response.output_item.added":
			if item, ok := chunk["item"].(map[string]any); ok && item["type"] == "function_call" {
				idx := intFromAny(chunk["output_index"])
				callID, _ := item["call_id"].(string)
				if callID == "" {
					callID, _ = item["id"].(string)
				}
				name, _ := item["name"].(string)
				args, _ := item["arguments"].(string)
				activeTools[idx] = &partialRespTool{idx: idx, callID: callID, name: name, fallback: args}
				buffering = true
				bufferedBlocks = append(bufferedBlocks, lines)
				bufferedBytes += len(payload)
				return true
			}
		case "response.function_call_arguments.delta":
			if buffering {
				idx := intFromAny(chunk["output_index"])
				if pt, ok := activeTools[idx]; ok {
					if d, ok := chunk["delta"].(string); ok {
						pt.args.WriteString(d)
					}
				}
				bufferedBlocks = append(bufferedBlocks, lines)
				bufferedBytes += len(payload)
				if bufferedBytes > maxBufferedToolBytes {
					return flushTools()
				}
				return true
			}
		case "response.function_call_arguments.done":
			if buffering {
				idx := intFromAny(chunk["output_index"])
				if pt, ok := activeTools[idx]; ok {
					if a, ok := chunk["arguments"].(string); ok && pt.args.Len() == 0 {
						pt.fallback = a
					}
				}
				bufferedBlocks = append(bufferedBlocks, lines)
				return true
			}
		case "response.output_item.done":
			if buffering {
				idx := intFromAny(chunk["output_index"])
				if item, ok := chunk["item"].(map[string]any); ok {
					if pt, exists := activeTools[idx]; exists {
						if a, ok := item["arguments"].(string); ok && pt.args.Len() == 0 {
							pt.fallback = a
						}
					}
				}
				bufferedBlocks = append(bufferedBlocks, lines)
				if _, isTracked := activeTools[idx]; isTracked {
					return flushTools()
				}
				return true
			}
		case "response.completed":
			if buffering {
				if !flushTools() {
					return false
				}
			}
			// Rewrite any previously Edit-and-Approved function_call arguments in the final summary payload.
			if len(editedByCallID) > 0 || len(editedByName) > 0 {
				lines = rewriteResponsesCompletedBlock(lines, editedByCallID, editedByName)
			}
		}

		if buffering {
			bufferedBlocks = append(bufferedBlocks, lines)
			return true
		}
		writeBlock(lines)
		return true
	}

	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSELineBytes)
	var curBlock [][]byte
	for scanner.Scan() {
		raw := scanner.Bytes()
		sum.TotalBytes += len(raw) + 1
		if len(bytes.TrimSpace(raw)) == 0 {
			if !processBlock(curBlock) {
				sum.ResponsePreview = textBuf.String()
				return sum
			}
			curBlock = nil
			continue
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		curBlock = append(curBlock, cp)
	}
	if len(curBlock) > 0 {
		if !processBlock(curBlock) {
			sum.ResponsePreview = textBuf.String()
			return sum
		}
	}
	if buffering {
		_ = flushTools()
	}
	sum.ResponsePreview = textBuf.String()
	return sum
}

// RelayGeminiSSE streams an upstream Google Gemini `?alt=sse` response directly
// to w while gating functionCall parts, rewriting arguments on Edit & Approve,
// and capturing bounded text + usageMetadata telemetry.
func RelayGeminiSSE(
	w http.ResponseWriter,
	statusCode int,
	body io.Reader,
	defaultModel string,
	gate StreamToolCallGate,
) StreamSummary {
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
	writeBlock := func(lines [][]byte) {
		writeHeaders()
		for _, ln := range lines {
			_, _ = w.Write(ln)
			_, _ = w.Write([]byte("\n"))
		}
		_, _ = w.Write([]byte("\n"))
		if canFlush {
			flusher.Flush()
		}
	}

	sum := StreamSummary{Model: defaultModel}
	var textBuf strings.Builder

	processBlock := func(lines [][]byte) bool {
		if len(lines) == 0 {
			return true
		}
		payload := extractSSEBlockData(lines)
		if len(payload) == 0 {
			writeBlock(lines)
			return true
		}
		var chunk map[string]any
		if json.Unmarshal(payload, &chunk) != nil {
			writeBlock(lines)
			return true
		}

		if uMeta, ok := chunk["usageMetadata"].(map[string]any); ok {
			cached := 0
			if cv, ok := uMeta["cachedContentTokenCount"].(float64); ok && int(cv) > 0 {
				cached = int(cv)
			}
			if v, ok := uMeta["promptTokenCount"].(float64); ok {
				uncached := int(v) - cached
				if uncached < 0 {
					uncached = 0
				}
				if uncached > sum.PromptTokens {
					sum.PromptTokens = uncached
				}
				if cached > sum.CacheReadTokens {
					sum.CacheReadTokens = cached
				}
			}
			if v, ok := uMeta["candidatesTokenCount"].(float64); ok && int(v) > sum.CompletionTokens {
				sum.CompletionTokens = int(v)
			}
		}

		modified := false
		if cands, ok := chunk["candidates"].([]any); ok {
			for _, cRaw := range cands {
				c, ok := cRaw.(map[string]any)
				if !ok {
					continue
				}
				content, _ := c["content"].(map[string]any)
				parts, _ := content["parts"].([]any)
				for _, pRaw := range parts {
					p, ok := pRaw.(map[string]any)
					if !ok {
						continue
					}
					if txt, ok := p["text"].(string); ok && txt != "" {
						sum.OutputChars += len(txt)
						appendBoundedUTF8(&textBuf, txt, DefaultPayloadPreviewLimit)
					}
					if fc, ok := p["functionCall"].(map[string]any); ok {
						name, _ := fc["name"].(string)
						if name == "" {
							continue
						}
						id, _ := fc["id"].(string)
						argsBytes, _ := json.Marshal(fc["args"])
						if string(argsBytes) == "null" || len(argsBytes) == 0 {
							argsBytes = []byte("{}")
						}
						tc := StreamToolCall{ID: id, Name: name, ArgsJSON: string(argsBytes)}
						if gate != nil {
							dec := gate(tc)
							if !dec.Allow {
								sum.Blocked = true
								sum.TripError = dec.TripError
								sum.ToolCalls = append(sum.ToolCalls, tc)
								writeHeaders()
								errPayload, _ := json.Marshal(protocol.ErrorEnvelope{Error: dec.TripError})
								_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", errPayload)
								if canFlush {
									flusher.Flush()
								}
								return false
							}
							if strings.TrimSpace(dec.EditedArgs) != "" {
								var parsed any
								if json.Unmarshal([]byte(dec.EditedArgs), &parsed) == nil {
									fc["args"] = parsed
									tc.ArgsJSON = strings.TrimSpace(dec.EditedArgs)
									modified = true
								}
							}
						}
						sum.ToolCalls = append(sum.ToolCalls, tc)
					}
				}
			}
		}

		if modified {
			if out, err := json.Marshal(chunk); err == nil {
				lines = replaceSSEBlockData(lines, out)
			}
		}
		writeBlock(lines)
		return true
	}

	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSELineBytes)
	var curBlock [][]byte
	for scanner.Scan() {
		raw := scanner.Bytes()
		sum.TotalBytes += len(raw) + 1
		if len(bytes.TrimSpace(raw)) == 0 {
			if !processBlock(curBlock) {
				sum.ResponsePreview = textBuf.String()
				return sum
			}
			curBlock = nil
			continue
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		curBlock = append(curBlock, cp)
	}
	if len(curBlock) > 0 {
		_ = processBlock(curBlock)
	}
	sum.ResponsePreview = textBuf.String()
	return sum
}

func extractSSEBlockData(lines [][]byte) []byte {
	var parts [][]byte
	for _, ln := range lines {
		trimmed := bytes.TrimSpace(ln)
		if bytes.HasPrefix(trimmed, []byte("data:")) {
			parts = append(parts, bytes.TrimSpace(bytes.TrimPrefix(trimmed, []byte("data:"))))
		}
	}
	if len(parts) == 0 {
		return nil
	}
	return bytes.Join(parts, []byte("\n"))
}

func replaceSSEBlockData(lines [][]byte, newJSON []byte) [][]byte {
	var out [][]byte
	for _, ln := range lines {
		trimmed := bytes.TrimSpace(ln)
		if !bytes.HasPrefix(trimmed, []byte("data:")) {
			out = append(out, ln)
		}
	}
	out = append(out, append([]byte("data: "), newJSON...))
	return out
}

func rewriteResponsesSSEBlocks(blocks [][][]byte, outputIndex int, editedArgs string) [][][]byte {
	sentDelta := false
	out := make([][][]byte, 0, len(blocks))
	for _, blk := range blocks {
		payload := extractSSEBlockData(blk)
		var chunk map[string]any
		if len(payload) == 0 || json.Unmarshal(payload, &chunk) != nil {
			out = append(out, blk)
			continue
		}
		if intFromAny(chunk["output_index"]) != outputIndex {
			out = append(out, blk)
			continue
		}
		evType, _ := chunk["type"].(string)
		switch evType {
		case "response.function_call_arguments.delta":
			if !sentDelta {
				chunk["delta"] = editedArgs
				sentDelta = true
				if raw, err := json.Marshal(chunk); err == nil {
					out = append(out, replaceSSEBlockData(blk, raw))
					continue
				}
			} else {
				// Drop subsequent argument delta frames so the single rewritten delta is exact.
				continue
			}
		case "response.function_call_arguments.done":
			chunk["arguments"] = editedArgs
			if raw, err := json.Marshal(chunk); err == nil {
				out = append(out, replaceSSEBlockData(blk, raw))
				continue
			}
		case "response.output_item.done":
			if item, ok := chunk["item"].(map[string]any); ok {
				item["arguments"] = editedArgs
				if raw, err := json.Marshal(chunk); err == nil {
					out = append(out, replaceSSEBlockData(blk, raw))
					continue
				}
			}
		}
		out = append(out, blk)
	}
	return out
}

func rewriteResponsesCompletedBlock(lines [][]byte, byCallID, byName map[string]string) [][]byte {
	payload := extractSSEBlockData(lines)
	var chunk map[string]any
	if len(payload) == 0 || json.Unmarshal(payload, &chunk) != nil {
		return lines
	}
	respObj, ok := chunk["response"].(map[string]any)
	if !ok {
		return lines
	}
	outputs, ok := respObj["output"].([]any)
	if !ok {
		return lines
	}
	changed := false
	for _, it := range outputs {
		m, ok := it.(map[string]any)
		if !ok || m["type"] != "function_call" {
			continue
		}
		callID, _ := m["call_id"].(string)
		if callID == "" {
			callID, _ = m["id"].(string)
		}
		name, _ := m["name"].(string)
		if edited, ok := byCallID[callID]; ok {
			m["arguments"] = edited
			changed = true
		} else if edited, ok := byName[name]; ok {
			m["arguments"] = edited
			changed = true
		}
	}
	if !changed {
		return lines
	}
	if raw, err := json.Marshal(chunk); err == nil {
		return replaceSSEBlockData(lines, raw)
	}
	return lines
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	default:
		return 0
	}
}
