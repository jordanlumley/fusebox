package pricing

import (
	"math"
	"testing"
)

func TestEstimateCostUSD(t *testing.T) {
	tests := []struct {
		model   string
		inTok   int
		outTok  int
		wantUSD float64
	}{
		{"gpt-4o", 1_000_000, 1_000_000, 12.50},
		{"gpt-4o-mini", 1_000_000, 1_000_000, 0.75},
		{"gpt-4.1", 500_000, 500_000, 5.00},
		{"gpt-4.1-mini", 1_000_000, 1_000_000, 2.00},
		{"o3-mini", 1_000_000, 1_000_000, 5.50},
		{"claude-sonnet-4", 1_000_000, 1_000_000, 18.00},
		{"claude-sonnet-4-20250514", 1_000_000, 0, 3.00},
		{"claude-3-7-sonnet", 1_000_000, 0, 3.00},
		{"claude-3-5-haiku", 1_000_000, 1_000_000, 4.80},
		{"claude-opus-4", 1_000_000, 1_000_000, 90.00},
		{"gemini-2.5-pro", 1_000_000, 1_000_000, 11.25},
		{"gemini-2.5-flash", 1_000_000, 1_000_000, 0.75},
		{"qwen2.5:14b", 1_000_000, 1_000_000, 0.00},
		{"ollama/llama3.3:70b", 500_000, 500_000, 0.00},
		{"ollama/custom-model", 1_000_000, 1_000_000, 0.00},
		{"llama3.2:latest", 1_000_000, 1_000_000, 0.00},
		{"mistral:7b", 1_000_000, 1_000_000, 0.00},
		{"deepseek-r1:32b", 1_000_000, 1_000_000, 0.00},
		{"phi4:14b", 1_000_000, 1_000_000, 0.00},
		{"gemma2:9b", 1_000_000, 1_000_000, 0.00},
		{"codellama:13b", 1_000_000, 1_000_000, 0.00},
		{"nomic-embed-text:latest", 1_000_000, 1_000_000, 0.00},
		{"mixtral:8x7b", 1_000_000, 1_000_000, 0.00},
		// AWS Bedrock models must resolve to Anthropic pricing, not $0.00 Ollama.
		{"anthropic.claude-sonnet-4-20250514-v1:0", 1_000_000, 1_000_000, 18.00},
		{"us.anthropic.claude-3-7-sonnet-20250219-v1:0", 1_000_000, 1_000_000, 18.00},
		{"eu.anthropic.claude-3-5-haiku-20241022-v1:0", 1_000_000, 1_000_000, 4.80},
		{"anthropic.claude-opus-4-20250514-v1:0", 1_000_000, 1_000_000, 90.00},
		// OpenAI fine-tunes must resolve to underlying base model pricing.
		{"ft:gpt-4o-2024-08-06:acme-org:support:9abc123", 1_000_000, 1_000_000, 12.50},
		{"ft:gpt-4o-mini:acme-org:triage:xyz789", 1_000_000, 1_000_000, 0.75},
		// OpenRouter :extended / :nitro variants must resolve to underlying provider pricing.
		{"anthropic/claude-sonnet-4:extended", 1_000_000, 1_000_000, 18.00},
		{"openai/gpt-4o:extended", 1_000_000, 1_000_000, 12.50},
		{"google/gemini-2.5-pro:extended", 1_000_000, 1_000_000, 11.25},
		// Unknown tagged cloud models must use default fallback, never $0.00.
		{"meta.llama3-70b-instruct-v1:0", 1_000_000, 1_000_000, 10.00},
		{"deepseek/deepseek-r1:extended", 1_000_000, 1_000_000, 10.00},
	}

	for _, tc := range tests {
		got := EstimateCostUSD(tc.model, tc.inTok, tc.outTok)
		if math.Abs(got-tc.wantUSD) > 1e-6 {
			t.Errorf("EstimateCostUSD(%q, %d, %d) = %f, want %f", tc.model, tc.inTok, tc.outTok, got, tc.wantUSD)
		}
	}
}

func TestEstimateFallback(t *testing.T) {
	inTok, outTok, cost := EstimateFallback("gpt-4o-mini", 4000, 800)
	if inTok != 1000 || outTok != 200 || cost <= 0 {
		t.Fatalf("unexpected fallback: in=%d out=%d cost=%f", inTok, outTok, cost)
	}
}
