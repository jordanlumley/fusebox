package llmwire

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

const DefaultPayloadPreviewLimit = 4096

// TruncateUTF8 returns s truncated to at most maxBytes without splitting a
// multi-byte UTF-8 rune.
func TruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// TruncatePreview trims whitespace and caps text at maxBytes on a valid UTF-8
// rune boundary with an ellipsis.
func TruncatePreview(s string, maxBytes int) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ""
	}
	if maxBytes <= 0 {
		maxBytes = DefaultPayloadPreviewLimit
	}
	if len(trimmed) <= maxBytes {
		return trimmed
	}
	if maxBytes <= 3 {
		return TruncateUTF8(trimmed, maxBytes)
	}
	return strings.TrimSpace(TruncateUTF8(trimmed, maxBytes-3)) + "…"
}

// ExtractPromptPreview extracts a concise, readable summary of the system prompt
// and latest user message from OpenAI Chat/Responses, Anthropic, or Gemini requests.
func ExtractPromptPreview(raw []byte, provider string, maxBytes int) string {
	if len(raw) == 0 {
		return ""
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return ""
	}

	var sysText string
	var lastUserText string

	if provider == "gemini" || provider == "google" {
		if sysObj, ok := body["systemInstruction"].(map[string]any); ok {
			sysText = extractContentText(sysObj["parts"])
		}
		if contents, ok := body["contents"].([]any); ok {
			for _, item := range contents {
				msg, ok := item.(map[string]any)
				if !ok {
					continue
				}
				role, _ := msg["role"].(string)
				text := extractContentText(msg["parts"])
				if text == "" {
					continue
				}
				if role == "" || strings.EqualFold(role, "user") {
					lastUserText = text
				}
			}
		}
	}

	if provider == "anthropic" {
		sysText = extractContentText(body["system"])
	}

	// OpenAI Responses API (/v1/responses): instructions + input (string or array)
	if instr, ok := body["instructions"].(string); ok && strings.TrimSpace(instr) != "" && sysText == "" {
		sysText = strings.TrimSpace(instr)
	}
	if rawInput, exists := body["input"]; exists && lastUserText == "" {
		switch iv := rawInput.(type) {
		case string:
			lastUserText = strings.TrimSpace(iv)
		case []any:
			for _, item := range iv {
				msg, ok := item.(map[string]any)
				if !ok {
					continue
				}
				role, _ := msg["role"].(string)
				text := extractContentText(msg["content"])
				if text == "" {
					continue
				}
				switch strings.ToLower(strings.TrimSpace(role)) {
				case "system", "developer":
					if sysText == "" {
						sysText = text
					}
				case "user", "":
					lastUserText = text
				}
			}
		}
	}

	if msgs, ok := body["messages"].([]any); ok {
		for _, item := range msgs {
			msg, ok := item.(map[string]any)
			if !ok {
				continue
			}
			role, _ := msg["role"].(string)
			text := extractContentText(msg["content"])
			if text == "" {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(role)) {
			case "system", "developer":
				if sysText == "" {
					sysText = text
				}
			case "user":
				lastUserText = text
			}
		}
	}

	var parts []string
	if sysText != "" {
		parts = append(parts, "System: "+TruncatePreview(sysText, 600))
	}
	if lastUserText != "" {
		parts = append(parts, "User: "+lastUserText)
	}
	if len(parts) == 0 {
		return ""
	}
	return TruncatePreview(strings.Join(parts, "\n\n"), maxBytes)
}

// ExtractResponsePreview extracts the assistant's text completion (or raw error
// message on HTTP >= 400) from OpenAI Chat/Responses, Anthropic, or Gemini responses.
func ExtractResponsePreview(raw []byte, statusCode int, provider string, maxBytes int) string {
	if len(raw) == 0 {
		return ""
	}
	if statusCode >= 400 {
		return TruncatePreview(string(raw), maxBytes)
	}
	if provider == "gemini" || provider == "google" {
		docs := decodeGeminiDocs(raw)
		var parts []string
		for _, doc := range docs {
			if cands, ok := doc["candidates"].([]any); ok && len(cands) > 0 {
				if c, ok := cands[0].(map[string]any); ok {
					if content, ok := c["content"].(map[string]any); ok {
						if txt := extractContentText(content["parts"]); txt != "" {
							parts = append(parts, txt)
						}
					}
				}
			}
		}
		return TruncatePreview(strings.Join(parts, ""), maxBytes)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return ""
	}
	if provider == "anthropic" {
		return TruncatePreview(extractContentText(body["content"]), maxBytes)
	}
	if outText, ok := body["output_text"].(string); ok && strings.TrimSpace(outText) != "" {
		return TruncatePreview(outText, maxBytes)
	}
	if outputs, ok := body["output"].([]any); ok && len(outputs) > 0 {
		var parts []string
		for _, item := range outputs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if m["type"] == "message" {
				if txt := extractContentText(m["content"]); txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		if len(parts) > 0 {
			return TruncatePreview(strings.Join(parts, "\n"), maxBytes)
		}
	}
	if choices, ok := body["choices"].([]any); ok && len(choices) > 0 {
		if ch, ok := choices[0].(map[string]any); ok {
			if msg, ok := ch["message"].(map[string]any); ok {
				return TruncatePreview(extractContentText(msg["content"]), maxBytes)
			}
		}
	}
	return ""
}

func extractContentText(raw any) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, block := range v {
			m, ok := block.(map[string]any)
			if !ok {
				continue
			}
			if t, ok := m["text"].(string); ok && strings.TrimSpace(t) != "" {
				parts = append(parts, strings.TrimSpace(t))
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}
