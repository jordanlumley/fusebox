package llmwire

import (
	"strings"
	"testing"
)

func TestExtractPromptAndResponsePreview(t *testing.T) {
	openAIReq := []byte(`{
		"model": "gpt-4o",
		"messages": [
			{"role": "system", "content": "You are a helpful billing agent."},
			{"role": "user", "content": "Issue a refund for order ORD-4491."}
		]
	}`)
	gotPrompt := ExtractPromptPreview(openAIReq, "openai", 2048)
	if !strings.Contains(gotPrompt, "System: You are a helpful billing agent.") || !strings.Contains(gotPrompt, "User: Issue a refund for order ORD-4491.") {
		t.Fatalf("unexpected OpenAI prompt preview: %q", gotPrompt)
	}

	openAIResp := []byte(`{"choices":[{"message":{"role":"assistant","content":"Checking order ORD-4491 now."}}]}`)
	if got := ExtractResponsePreview(openAIResp, 200, "openai", 2048); got != "Checking order ORD-4491 now." {
		t.Fatalf("unexpected OpenAI response preview: %q", got)
	}

	anthReq := []byte(`{
		"model": "claude-sonnet-4",
		"system": [{"type":"text","text":"Follow security policy."}],
		"messages": [{"role":"user","content":[{"type":"text","text":"Check invoice 42"}]}]
	}`)
	gotAnthPrompt := ExtractPromptPreview(anthReq, "anthropic", 2048)
	if !strings.Contains(gotAnthPrompt, "Follow security policy.") || !strings.Contains(gotAnthPrompt, "Check invoice 42") {
		t.Fatalf("unexpected Anthropic prompt preview: %q", gotAnthPrompt)
	}

	anthResp := []byte(`{"content":[{"type":"text","text":"Invoice 42 is paid."}]}`)
	if got := ExtractResponsePreview(anthResp, 200, "anthropic", 2048); got != "Invoice 42 is paid." {
		t.Fatalf("unexpected Anthropic response preview: %q", got)
	}

	errResp := []byte(`{"error":{"message":"rate limit exceeded"}}`)
	if got := ExtractResponsePreview(errResp, 429, "openai", 2048); !strings.Contains(got, "rate limit exceeded") {
		t.Fatalf("expected error preview on HTTP 429, got %q", got)
	}
}
