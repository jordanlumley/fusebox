package pricing

import (
	"math"
	"strings"
)

// ModelPrice holds per-1M token pricing in USD, including prompt-cache read/write rates.
type ModelPrice struct {
	Provider           string  `json:"provider"`
	InputPer1MUSD      float64 `json:"input_per_1m_usd"`
	OutputPer1MUSD     float64 `json:"output_per_1m_usd"`
	CacheReadPer1MUSD  float64 `json:"cache_read_per_1m_usd,omitempty"`
	CacheWritePer1MUSD float64 `json:"cache_write_per_1m_usd,omitempty"`
}

// TokenUsage separates uncached input, cache creation, cache read, and output tokens
// so prompt-cached runs are metered accurately instead of overstating bills 5x–10x.
type TokenUsage struct {
	UncachedInputTokens int
	CacheCreationTokens int
	CacheReadTokens     int
	OutputTokens        int
}

// Catalog holds 2026 per-1M input/output/cache token pricing across major LLM providers and local models.
var Catalog = map[string]ModelPrice{
	// OpenAI
	"gpt-5.4":      {Provider: "openai", InputPer1MUSD: 2.50, OutputPer1MUSD: 15.00, CacheReadPer1MUSD: 0.25},
	"gpt-5.2":      {Provider: "openai", InputPer1MUSD: 1.75, OutputPer1MUSD: 14.00, CacheReadPer1MUSD: 0.175},
	"gpt-5":        {Provider: "openai", InputPer1MUSD: 1.25, OutputPer1MUSD: 10.00, CacheReadPer1MUSD: 0.125},
	"gpt-5-mini":   {Provider: "openai", InputPer1MUSD: 0.25, OutputPer1MUSD: 2.00, CacheReadPer1MUSD: 0.025},
	"gpt-5-nano":   {Provider: "openai", InputPer1MUSD: 0.05, OutputPer1MUSD: 0.40, CacheReadPer1MUSD: 0.005},
	"gpt-4o":       {Provider: "openai", InputPer1MUSD: 2.50, OutputPer1MUSD: 10.00, CacheReadPer1MUSD: 1.25},
	"gpt-4o-mini":  {Provider: "openai", InputPer1MUSD: 0.15, OutputPer1MUSD: 0.60, CacheReadPer1MUSD: 0.075},
	"gpt-4.1":      {Provider: "openai", InputPer1MUSD: 2.00, OutputPer1MUSD: 8.00, CacheReadPer1MUSD: 0.50},
	"gpt-4.1-mini": {Provider: "openai", InputPer1MUSD: 0.40, OutputPer1MUSD: 1.60, CacheReadPer1MUSD: 0.10},
	"gpt-4.1-nano": {Provider: "openai", InputPer1MUSD: 0.10, OutputPer1MUSD: 0.40, CacheReadPer1MUSD: 0.025},
	"o3":           {Provider: "openai", InputPer1MUSD: 2.00, OutputPer1MUSD: 8.00, CacheReadPer1MUSD: 0.50},
	"o3-mini":      {Provider: "openai", InputPer1MUSD: 1.10, OutputPer1MUSD: 4.40, CacheReadPer1MUSD: 0.55},
	"o4-mini":      {Provider: "openai", InputPer1MUSD: 1.10, OutputPer1MUSD: 4.40, CacheReadPer1MUSD: 0.275},
	// Anthropic (5m ephemeral cache write = 1.25x input, cache read = 0.10x input)
	"claude-opus-4-6":   {Provider: "anthropic", InputPer1MUSD: 5.00, OutputPer1MUSD: 25.00, CacheReadPer1MUSD: 0.50, CacheWritePer1MUSD: 6.25},
	"claude-opus-4-5":   {Provider: "anthropic", InputPer1MUSD: 5.00, OutputPer1MUSD: 25.00, CacheReadPer1MUSD: 0.50, CacheWritePer1MUSD: 6.25},
	"claude-opus-4-1":   {Provider: "anthropic", InputPer1MUSD: 15.00, OutputPer1MUSD: 75.00, CacheReadPer1MUSD: 1.50, CacheWritePer1MUSD: 18.75},
	"claude-opus-4":     {Provider: "anthropic", InputPer1MUSD: 15.00, OutputPer1MUSD: 75.00, CacheReadPer1MUSD: 1.50, CacheWritePer1MUSD: 18.75},
	"claude-sonnet-4-6": {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00, CacheReadPer1MUSD: 0.30, CacheWritePer1MUSD: 3.75},
	"claude-sonnet-4-5": {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00, CacheReadPer1MUSD: 0.30, CacheWritePer1MUSD: 3.75},
	"claude-sonnet-4":   {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00, CacheReadPer1MUSD: 0.30, CacheWritePer1MUSD: 3.75},
	"claude-haiku-4-5":  {Provider: "anthropic", InputPer1MUSD: 1.00, OutputPer1MUSD: 5.00, CacheReadPer1MUSD: 0.10, CacheWritePer1MUSD: 1.25},
	"claude-3-7-sonnet": {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00, CacheReadPer1MUSD: 0.30, CacheWritePer1MUSD: 3.75},
	"claude-3-5-sonnet": {Provider: "anthropic", InputPer1MUSD: 3.00, OutputPer1MUSD: 15.00, CacheReadPer1MUSD: 0.30, CacheWritePer1MUSD: 3.75},
	"claude-3-5-haiku":  {Provider: "anthropic", InputPer1MUSD: 0.80, OutputPer1MUSD: 4.00, CacheReadPer1MUSD: 0.08, CacheWritePer1MUSD: 1.00},
	// Google Gemini (cached input = 0.25x base input)
	"gemini-3-pro":          {Provider: "google", InputPer1MUSD: 2.00, OutputPer1MUSD: 12.00, CacheReadPer1MUSD: 0.50},
	"gemini-3-flash":        {Provider: "google", InputPer1MUSD: 0.50, OutputPer1MUSD: 3.00, CacheReadPer1MUSD: 0.125},
	"gemini-2.5-pro":        {Provider: "google", InputPer1MUSD: 1.25, OutputPer1MUSD: 10.00, CacheReadPer1MUSD: 0.3125},
	"gemini-2.5-flash":      {Provider: "google", InputPer1MUSD: 0.15, OutputPer1MUSD: 0.60, CacheReadPer1MUSD: 0.0375},
	"gemini-2.5-flash-lite": {Provider: "google", InputPer1MUSD: 0.075, OutputPer1MUSD: 0.30, CacheReadPer1MUSD: 0.01875},
	"gemini-2.0-flash":      {Provider: "google", InputPer1MUSD: 0.10, OutputPer1MUSD: 0.40, CacheReadPer1MUSD: 0.025},
	"gemini-1.5-pro":        {Provider: "google", InputPer1MUSD: 1.25, OutputPer1MUSD: 5.00, CacheReadPer1MUSD: 0.3125},
	// Local
	"qwen2.5:14b": {Provider: "ollama", InputPer1MUSD: 0.00, OutputPer1MUSD: 0.00},
}

var defaultFallbackPrice = ModelPrice{
	Provider:           "unknown",
	InputPer1MUSD:      2.00,
	OutputPer1MUSD:     8.00,
	CacheReadPer1MUSD:  0.20,
	CacheWritePer1MUSD: 2.50,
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

// LookupKnown resolves a model price and reports whether the model matched the known catalog (or local $0 model).
func LookupKnown(model string) (ModelPrice, bool) {
	norm := strings.ToLower(strings.TrimSpace(model))
	if norm == "" {
		return defaultFallbackPrice, false
	}
	if p, ok := Catalog[norm]; ok {
		return p, true
	}
	if strings.HasPrefix(norm, "ollama/") {
		return ModelPrice{Provider: "ollama", InputPer1MUSD: 0, OutputPer1MUSD: 0}, true
	}

	hasSlash := false
	if idx := strings.LastIndexByte(norm, '/'); idx != -1 && idx < len(norm)-1 {
		hasSlash = true
		norm = norm[idx+1:]
		if p, ok := Catalog[norm]; ok {
			return p, true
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
		return ModelPrice{Provider: "ollama", InputPer1MUSD: 0, OutputPer1MUSD: 0}, true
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
		return p, true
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
		return bestPrice, true
	}
	return defaultFallbackPrice, false
}

// Lookup finds pricing for a model name, normalizing dated suffixes, Bedrock/OpenRouter/fine-tune
// conventions, and local Ollama tags.
func Lookup(model string) ModelPrice {
	p, _ := LookupKnown(model)
	return p
}

// EffectiveCacheReadRate returns the per-1M USD rate for cached input reads.
func (p ModelPrice) EffectiveCacheReadRate() float64 {
	if p.CacheReadPer1MUSD > 0 {
		return p.CacheReadPer1MUSD
	}
	if p.InputPer1MUSD == 0 {
		return 0
	}
	switch p.Provider {
	case "anthropic":
		return p.InputPer1MUSD * 0.10
	case "google":
		return p.InputPer1MUSD * 0.25
	default:
		return p.InputPer1MUSD * 0.50
	}
}

// EffectiveCacheWriteRate returns the per-1M USD rate for prompt-cache creation tokens.
func (p ModelPrice) EffectiveCacheWriteRate() float64 {
	if p.CacheWritePer1MUSD > 0 {
		return p.CacheWritePer1MUSD
	}
	if p.InputPer1MUSD == 0 {
		return 0
	}
	if p.Provider == "anthropic" {
		return p.InputPer1MUSD * 1.25
	}
	return p.InputPer1MUSD
}

// EstimateDetailedCostUSD computes USD cost separating uncached input, cache creation,
// cache reads, and output tokens.
func EstimateDetailedCostUSD(model string, u TokenUsage) float64 {
	if u.UncachedInputTokens < 0 {
		u.UncachedInputTokens = 0
	}
	if u.CacheCreationTokens < 0 {
		u.CacheCreationTokens = 0
	}
	if u.CacheReadTokens < 0 {
		u.CacheReadTokens = 0
	}
	if u.OutputTokens < 0 {
		u.OutputTokens = 0
	}
	p := Lookup(model)
	cost := (float64(u.UncachedInputTokens)/1_000_000.0)*p.InputPer1MUSD +
		(float64(u.CacheCreationTokens)/1_000_000.0)*p.EffectiveCacheWriteRate() +
		(float64(u.CacheReadTokens)/1_000_000.0)*p.EffectiveCacheReadRate() +
		(float64(u.OutputTokens)/1_000_000.0)*p.OutputPer1MUSD
	return math.Round(cost*1_000_000) / 1_000_000
}

// EstimateCostUSD computes USD cost for the given model and uncached prompt/completion token counts.
func EstimateCostUSD(model string, promptTokens, completionTokens int) float64 {
	return EstimateDetailedCostUSD(model, TokenUsage{
		UncachedInputTokens: promptTokens,
		OutputTokens:        completionTokens,
	})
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
