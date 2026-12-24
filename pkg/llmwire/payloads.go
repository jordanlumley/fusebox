package llmwire

import (
	"encoding/json"
	"strings"
)

const DefaultPayloadPreviewLimit = 4096

// TruncatePreview trims whitespace and caps text at maxBytes with an ellipsis.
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
		return trimmed[:maxBytes]
	}
	return strings.TrimSpace(trimmed[:maxBytes-1]) + "…"
}

// ExtractPromptPreview extracts a concise, readable summary of the system prompt
// and latest user message from an OpenAI or Anthropic JSON request body.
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

	if provider == "anthropic" {
		sysText = extractContentText(body["system"])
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
// message on HTTP >= 400) from an OpenAI or Anthropic JSON response body.
func ExtractResponsePreview(raw []byte, statusCode int, provider string, maxBytes int) string {
	if len(raw) == 0 {
		return ""
	}
	if statusCode >= 400 {
		return TruncatePreview(string(raw), maxBytes)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return ""
	}
	if provider == "anthropic" {
		return TruncatePreview(extractContentText(body["content"]), maxBytes)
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
