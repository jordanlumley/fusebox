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
