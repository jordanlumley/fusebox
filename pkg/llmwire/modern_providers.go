package llmwire

import (
	"encoding/json"
	"strings"
)

// ExtractedToolCall is a provider-agnostic tool invocation parsed from
// OpenAI Chat Completions, OpenAI Responses, Anthropic Messages, or Google Gemini.
type ExtractedToolCall struct {
	ID       string
	Name     string
	ArgsJSON string
}

// ExtractGeminiModelFromPath parses the model identifier from a Gemini REST path
// such as "/v1beta/models/gemini-2.5-pro:generateContent" or
// "/v1/models/gemini-2.5-flash:streamGenerateContent".
func ExtractGeminiModelFromPath(urlPath string) string {
	const marker = "/models/"
	idx := strings.Index(urlPath, marker)
	if idx < 0 {
		return ""
	}
	rest := urlPath[idx+len(marker):]
	if slash := strings.IndexByte(rest, '/'); slash >= 0 {
		rest = rest[:slash]
	}
	if colon := strings.IndexByte(rest, ':'); colon >= 0 {
		rest = rest[:colon]
	}
	return strings.TrimSpace(rest)
}

// RewriteGeminiModelInPath swaps the model segment in a Gemini REST path while
// preserving the API version prefix and `:generateContent` / `:streamGenerateContent` verb.
func RewriteGeminiModelInPath(urlPath, newModel string) string {
	newModel = strings.TrimSpace(newModel)
	if newModel == "" {
		return urlPath
	}
	const marker = "/models/"
	idx := strings.Index(urlPath, marker)
	if idx < 0 {
		return urlPath
	}
	prefix := urlPath[:idx+len(marker)]
	rest := urlPath[idx+len(marker):]
	if colon := strings.IndexByte(rest, ':'); colon >= 0 {
		return prefix + newModel + rest[colon:]
	}
	if slash := strings.IndexByte(rest, '/'); slash >= 0 {
		return prefix + newModel + rest[slash:]
	}
	return prefix + newModel
}

// ExtractOpenAIResponsesHistoryTools extracts prior function_call items from a
// /v1/responses request `input` array for loop detection.
func ExtractOpenAIResponsesHistoryTools(raw []byte) []ExtractedToolCall {
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil
	}
	items, ok := body["input"].([]any)
	if !ok {
		return nil
	}
	var out []ExtractedToolCall
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		if m["type"] == "function_call" {
			id, _ := m["call_id"].(string)
			if id == "" {
				id, _ = m["id"].(string)
			}
			name, _ := m["name"].(string)
			args, _ := m["arguments"].(string)
			if name != "" {
				out = append(out, ExtractedToolCall{ID: id, Name: name, ArgsJSON: args})
			}
		}
	}
	return out
}

// ExtractOpenAIResponsesToolCalls parses `output[]` items with `type == "function_call"`
// from an OpenAI /v1/responses JSON response.
func ExtractOpenAIResponsesToolCalls(raw []byte) []ExtractedToolCall {
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil
	}
	items, ok := body["output"].([]any)
	if !ok {
		return nil
	}
	var out []ExtractedToolCall
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok || m["type"] != "function_call" {
			continue
		}
		id, _ := m["call_id"].(string)
		if id == "" {
			id, _ = m["id"].(string)
		}
		name, _ := m["name"].(string)
		args, _ := m["arguments"].(string)
		if name != "" {
			out = append(out, ExtractedToolCall{ID: id, Name: name, ArgsJSON: args})
		}
	}
	return out
}

// ExtractOpenAIResponsesUsageDetailed parses uncached input, cached input, and output tokens
// from an OpenAI /v1/responses JSON response.
func ExtractOpenAIResponsesUsageDetailed(raw []byte) (uncachedIn, cacheRead, compTok int) {
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return 0, 0, 0
	}
	u, ok := body["usage"].(map[string]any)
	if !ok {
		return 0, 0, 0
	}
	var totalIn int
	if v, ok := u["input_tokens"].(float64); ok {
		totalIn = int(v)
	}
	if details, ok := u["input_tokens_details"].(map[string]any); ok {
		if v, ok := details["cached_tokens"].(float64); ok {
			cacheRead = int(v)
		}
	}
	uncachedIn = totalIn - cacheRead
	if uncachedIn < 0 {
		uncachedIn = 0
	}
	if v, ok := u["output_tokens"].(float64); ok {
		compTok = int(v)
	}
	return uncachedIn, cacheRead, compTok
}

// ExtractOpenAIResponsesUsage parses total input and output tokens from an OpenAI /v1/responses response.
func ExtractOpenAIResponsesUsage(raw []byte) (promptTok, compTok int) {
	uncachedIn, cacheRead, out := ExtractOpenAIResponsesUsageDetailed(raw)
	return uncachedIn + cacheRead, out
}

// RewriteOpenAIResponsesToolCallArgs rewrites `output[].arguments` in-place for a
// matching OpenAI /v1/responses `function_call` item during Edit & Approve.
func RewriteOpenAIResponsesToolCallArgs(raw []byte, callID, toolName, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	items, ok := doc["output"].([]any)
	if !ok {
		return nil, false
	}
	changed := false
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok || m["type"] != "function_call" {
			continue
		}
		id, _ := m["call_id"].(string)
		if id == "" {
			id, _ = m["id"].(string)
		}
		name, _ := m["name"].(string)
		if (callID != "" && id == callID) || (callID == "" && name == toolName) {
			m["arguments"] = newArgsJSON
			changed = true
		}
	}
	if !changed {
		return nil, false
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

// ExtractGeminiHistoryTools extracts prior functionCall parts from a Gemini
// `contents[]` request array for loop detection.
func ExtractGeminiHistoryTools(raw []byte) []ExtractedToolCall {
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil
	}
	contents, ok := body["contents"].([]any)
	if !ok {
		return nil
	}
	var out []ExtractedToolCall
	for _, cRaw := range contents {
		c, ok := cRaw.(map[string]any)
		if !ok {
			continue
		}
		parts, _ := c["parts"].([]any)
		for _, pRaw := range parts {
			p, ok := pRaw.(map[string]any)
			if !ok {
				continue
			}
			fc, ok := p["functionCall"].(map[string]any)
			if !ok {
				continue
			}
			name, _ := fc["name"].(string)
			if name == "" {
				continue
			}
			id, _ := fc["id"].(string)
			argsBytes, _ := json.Marshal(fc["args"])
			if string(argsBytes) == "null" || len(argsBytes) == 0 {
				argsBytes = []byte("{}")
			}
			out = append(out, ExtractedToolCall{ID: id, Name: name, ArgsJSON: string(argsBytes)})
		}
	}
	return out
}

// decodeGeminiDocs supports both single-object generateContent responses and
// top-level JSON array responses returned by :streamGenerateContent without ?alt=sse.
func decodeGeminiDocs(raw []byte) []map[string]any {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var arr []map[string]any
		if json.Unmarshal(raw, &arr) == nil {
			return arr
		}
		return nil
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) == nil && obj != nil {
		return []map[string]any{obj}
	}
	return nil
}

// ExtractGeminiFunctionCalls parses `candidates[].content.parts[].functionCall`
// from a Gemini generateContent JSON object or JSON-array stream response.
func ExtractGeminiFunctionCalls(raw []byte) []ExtractedToolCall {
	docs := decodeGeminiDocs(raw)
	var out []ExtractedToolCall
	for _, body := range docs {
		cands, ok := body["candidates"].([]any)
		if !ok {
			continue
		}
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
				fc, ok := p["functionCall"].(map[string]any)
				if !ok {
					continue
				}
				name, _ := fc["name"].(string)
				if name == "" {
					continue
				}
				id, _ := fc["id"].(string)
				argsBytes, _ := json.Marshal(fc["args"])
				if string(argsBytes) == "null" || len(argsBytes) == 0 {
					argsBytes = []byte("{}")
				}
				out = append(out, ExtractedToolCall{ID: id, Name: name, ArgsJSON: string(argsBytes)})
			}
		}
	}
	return out
}

// ExtractGeminiUsageDetailed parses uncached input, cached input, and output tokens
// from a Gemini object or JSON-array response.
func ExtractGeminiUsageDetailed(raw []byte) (uncachedIn, cacheRead, compTok int) {
	var totalIn int
	for _, body := range decodeGeminiDocs(raw) {
		u, ok := body["usageMetadata"].(map[string]any)
		if !ok {
			continue
		}
		if v, ok := u["promptTokenCount"].(float64); ok && int(v) > totalIn {
			totalIn = int(v)
		}
		if v, ok := u["cachedContentTokenCount"].(float64); ok && int(v) > cacheRead {
			cacheRead = int(v)
		}
		if v, ok := u["candidatesTokenCount"].(float64); ok && int(v) > compTok {
			compTok = int(v)
		}
	}
	uncachedIn = totalIn - cacheRead
	if uncachedIn < 0 {
		uncachedIn = 0
	}
	return uncachedIn, cacheRead, compTok
}

// ExtractGeminiUsage parses `usageMetadata.promptTokenCount` and
// `usageMetadata.candidatesTokenCount` from a Gemini object or JSON-array response.
func ExtractGeminiUsage(raw []byte) (promptTok, compTok int) {
	uncachedIn, cacheRead, out := ExtractGeminiUsageDetailed(raw)
	return uncachedIn + cacheRead, out
}

// RewriteGeminiFunctionCallArgs rewrites the first matching
// `candidates[].content.parts[].functionCall.args` (by callID when present, or
// toolName) in a Gemini JSON object or JSON-array response during Edit & Approve.
func RewriteGeminiFunctionCallArgs(raw []byte, callID, toolName, newArgsJSON string) ([]byte, bool) {
	var parsedArgs any
	if err := json.Unmarshal([]byte(newArgsJSON), &parsedArgs); err != nil {
		return nil, false
	}
	rewriteInDoc := func(doc map[string]any) bool {
		cands, ok := doc["candidates"].([]any)
		if !ok {
			return false
		}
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
				fc, ok := p["functionCall"].(map[string]any)
				if !ok {
					continue
				}
				id, _ := fc["id"].(string)
				name, _ := fc["name"].(string)
				if (callID != "" && id == callID) || ((callID == "" || id == "") && name == toolName) {
					fc["args"] = parsedArgs
					return true
				}
			}
		}
		return false
	}

	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "[") {
		var arr []map[string]any
		if err := json.Unmarshal(raw, &arr); err != nil {
			return nil, false
		}
		changed := false
		for _, doc := range arr {
			if rewriteInDoc(doc) {
				changed = true
				break
			}
		}
		if !changed {
			return nil, false
		}
		out, err := json.Marshal(arr)
		if err != nil {
			return nil, false
		}
		return out, true
	}

	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	if !rewriteInDoc(doc) {
		return nil, false
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}
