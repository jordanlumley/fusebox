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
	"gpt-5":                 {Provider: "openai", InputPer1MUSD: 1.25, OutputPer1MUSD: 10.00},
	"gpt-5-mini":            {Provider: "openai", InputPer1MUSD: 0.25, OutputPer1MUSD: 2.00},
	"gpt-4o":                {Provider: "openai", InputPer1MUSD: 2.50, OutputPer1MUSD: 10.00},
	"gpt-4o-mini":           {Provider: "openai", InputPer1MUSD: 0.15, OutputPer1MUSD: 0.60},
	"gpt-4.1":               {Provider: "openai", InputPer1MUSD: 2.00, OutputPer1MUSD: 8.00},
	"gpt-4.1-mini":          {Provider: "openai", InputPer1MUSD: 0.40, OutputPer1MUSD: 1.60},
	"gpt-4.1-nano":          {Provider: "openai", InputPer1MUSD: 0.10, OutputPer1MUSD: 0.40},
	"o3":                    {Provider: "openai", InputPer1MUSD: 2.00, OutputPer1MUSD: 8.00},
	"o3-mini":               {Provider: "openai", InputPer1MUSD: 1.10, OutputPer1MUSD: 4.40},
	"o4-mini":               {Provider: "openai", InputPer1MUSD: 1.10, OutputPer1MUSD: 4.40},
	"claude-opus-4-1":       {Provider: "anthropic", InputPer1MUSD: 15.00, OutputPer1MUSD: 75.00},
	"claude-opus-4":         {Provider: "anthropic", InputPer1MUSD: 15.00, OutputPer1MUSD: 75.00},
	"claude-sonnet-4-5":     {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00},
	"claude-sonnet-4":       {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00},
	"claude-3-7-sonnet":     {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00},
	"claude-3-5-sonnet":     {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00},
	"claude-3-5-haiku":      {Provider: "anthropic", InputPer1MUSD: 0.80, OutputPer1MUSD: 4.00},
	"gemini-2.5-pro":        {Provider: "google", InputPer1MUSD: 1.25, OutputPer1MUSD: 10.00},
	"gemini-2.5-flash":      {Provider: "google", InputPer1MUSD: 0.15, OutputPer1MUSD: 0.60},
	"gemini-2.5-flash-lite": {Provider: "google", InputPer1MUSD: 0.075, OutputPer1MUSD: 0.30},
	"gemini-2.0-flash":      {Provider: "google", InputPer1MUSD: 0.10, OutputPer1MUSD: 0.40},
	"gemini-1.5-pro":        {Provider: "google", InputPer1MUSD: 1.25, OutputPer1MUSD: 5.00},
	"qwen2.5:14b":           {Provider: "ollama", InputPer1MUSD: 0.00, OutputPer1MUSD: 0.00},
}

var defaultFallbackPrice = ModelPrice{
	Provider:       "unknown",
	InputPer1MUSD:  2.00,
	OutputPer1MUSD: 8.00,
}

var localModelFamilies = []string{
	"llama",
	"qwen",
	"mistral",
	"deepseek",
	"phi",
	"gemma",
	"codellama",
	"nomic-embed",
	"mixtral",
}

func isLocalTaggedModel(norm string) bool {
	if !strings.Contains(norm, ":") {
		return false
	}
	for _, fam := range localModelFamilies {
		if strings.HasPrefix(norm, fam) {
			return true
		}
	}
	return false
}

// Lookup finds pricing for a model name, normalizing dated suffixes, Bedrock/OpenRouter/fine-tune
// conventions, and local Ollama tags.
func Lookup(model string) ModelPrice {
	norm := strings.ToLower(strings.TrimSpace(model))
	if norm == "" {
		return defaultFallbackPrice
	}
	if p, ok := Catalog[norm]; ok {
		return p
	}
	if strings.HasPrefix(norm, "ollama/") {
		return ModelPrice{Provider: "ollama", InputPer1MUSD: 0, OutputPer1MUSD: 0}
	}

	hasSlash := false
	if idx := strings.LastIndexByte(norm, '/'); idx != -1 && idx < len(norm)-1 {
		hasSlash = true
		norm = norm[idx+1:]
		if p, ok := Catalog[norm]; ok {
			return p
		}
	}

	// OpenAI fine-tuned models: ft:<base-model>:<org>:<suffix>:<id>
	if strings.HasPrefix(norm, "ft:") {
		parts := strings.SplitN(norm, ":", 3)
		if len(parts) >= 2 && parts[1] != "" {
			norm = parts[1]
		}
	}

	// Bare local model families with :tag (e.g. llama3.3:70b, qwen2.5:14b) are billed at $0.00.
	if !hasSlash && isLocalTaggedModel(norm) {
		return ModelPrice{Provider: "ollama", InputPer1MUSD: 0, OutputPer1MUSD: 0}
	}

	// Strip AWS Bedrock provider/region prefixes (e.g. anthropic., us.anthropic., eu.anthropic.).
	for _, prov := range []string{"anthropic.", "openai.", "google."} {
		if strings.HasPrefix(norm, prov) {
			norm = norm[len(prov):]
			break
		}
		if idx := strings.Index(norm, "."+prov); idx != -1 {
			norm = norm[idx+1+len(prov):]
			break
		}
	}

	// Strip trailing tags like Bedrock :0 or OpenRouter :extended / :nitro.
	if idx := strings.IndexByte(norm, ':'); idx != -1 {
		norm = norm[:idx]
	}

	// Normalize OpenRouter dot-notation Claude versions (e.g. claude-3.5-sonnet -> claude-3-5-sonnet).
	if strings.HasPrefix(norm, "claude-") && strings.Contains(norm, ".") {
		norm = strings.ReplaceAll(norm, ".", "-")
	}

	if p, ok := Catalog[norm]; ok {
		return p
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
