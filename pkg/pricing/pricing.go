package pricing

import (
	"math"
	"strings"
)

// ModelPrice holds per-1M token pricing in USD.
type ModelPrice struct {
	Provider       string  `json:"provider"`
	InputPer1MUSD  float64 `json:"input_per_1m_usd"`
	OutputPer1MUSD float64 `json:"output_per_1m_usd"`
}

// Catalog holds 2026 per-1M input/output token pricing across major LLM providers and local models.
var Catalog = map[string]ModelPrice{
	"gpt-4o":            {Provider: "openai", InputPer1MUSD: 2.50, OutputPer1MUSD: 10.00},
	"gpt-4o-mini":       {Provider: "openai", InputPer1MUSD: 0.15, OutputPer1MUSD: 0.60},
	"gpt-4.1":           {Provider: "openai", InputPer1MUSD: 2.00, OutputPer1MUSD: 8.00},
	"gpt-4.1-mini":      {Provider: "openai", InputPer1MUSD: 0.40, OutputPer1MUSD: 1.60},
	"o3-mini":           {Provider: "openai", InputPer1MUSD: 1.10, OutputPer1MUSD: 4.40},
	"claude-sonnet-4":   {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00},
	"claude-3-7-sonnet": {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00},
	"claude-3-5-haiku":  {Provider: "anthropic", InputPer1MUSD: 0.80, OutputPer1MUSD: 4.00},
	"claude-opus-4":     {Provider: "anthropic", InputPer1MUSD: 15.00, OutputPer1MUSD: 75.00},
	"gemini-2.5-pro":    {Provider: "google", InputPer1MUSD: 1.25, OutputPer1MUSD: 10.00},
	"gemini-2.5-flash":  {Provider: "google", InputPer1MUSD: 0.15, OutputPer1MUSD: 0.60},
	"qwen2.5:14b":       {Provider: "ollama", InputPer1MUSD: 0.00, OutputPer1MUSD: 0.00},
}

var defaultFallbackPrice = ModelPrice{
	Provider:       "unknown",
	InputPer1MUSD:  2.00,
	OutputPer1MUSD: 8.00,
}

// Lookup finds pricing for a model name, normalizing dated suffixes and provider prefixes.
func Lookup(model string) ModelPrice {
	norm := strings.ToLower(strings.TrimSpace(model))
	if norm == "" {
		return defaultFallbackPrice
	}
	if p, ok := Catalog[norm]; ok {
		return p
	}
	if idx := strings.LastIndexByte(norm, '/'); idx != -1 && idx < len(norm)-1 {
		base := norm[idx+1:]
		if strings.HasPrefix(norm, "ollama/") {
			return ModelPrice{Provider: "ollama", InputPer1MUSD: 0, OutputPer1MUSD: 0}
		}
		if p, ok := Catalog[base]; ok {
			return p
		}
		norm = base
	}
	if strings.Contains(norm, ":") {
		return ModelPrice{Provider: "ollama", InputPer1MUSD: 0, OutputPer1MUSD: 0}
	}
	bestKey := ""
	var bestPrice ModelPrice
	for k, p := range Catalog {
		if strings.HasPrefix(norm, k) && len(k) > len(bestKey) {
			bestKey = k
			bestPrice = p
		}
	}
	if bestKey != "" {
		return bestPrice
	}
	return defaultFallbackPrice
}

// EstimateCostUSD computes USD cost for the given model and token counts.
func EstimateCostUSD(model string, promptTokens, completionTokens int) float64 {
	if promptTokens < 0 {
		promptTokens = 0
	}
	if completionTokens < 0 {
		completionTokens = 0
	}
	p := Lookup(model)
	cost := (float64(promptTokens)/1_000_000.0)*p.InputPer1MUSD +
		(float64(completionTokens)/1_000_000.0)*p.OutputPer1MUSD
	return math.Round(cost*1_000_000) / 1_000_000
}

// EstimateTokensFromBytes approximates token count (~4 UTF-8 bytes per token) when upstream omits usage.
func EstimateTokensFromBytes(byteLen int) int {
	if byteLen <= 0 {
		return 0
	}
	toks := byteLen / 4
	if toks < 1 {
		return 1
	}
	return toks
}

// EstimateFallback computes fallback prompt/completion tokens and cost from raw payload sizes.
func EstimateFallback(model string, reqBytes, respBytes int) (promptTokens, completionTokens int, costUSD float64) {
	promptTokens = EstimateTokensFromBytes(reqBytes)
	completionTokens = EstimateTokensFromBytes(respBytes)
	costUSD = EstimateCostUSD(model, promptTokens, completionTokens)
	return promptTokens, completionTokens, costUSD
}
