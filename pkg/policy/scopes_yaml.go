package policy

import (
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
)

// MatchScopePattern matches a value against an exact string, glob (*, ?, []), or regex (/.../).
// An empty pattern matches any value.
func MatchScopePattern(pattern, value string) bool {
	p := strings.TrimSpace(pattern)
	if p == "" || p == "*" {
		return true
	}
	v := strings.TrimSpace(value)
	if strings.EqualFold(p, v) {
		return true
	}
	if len(p) > 2 && strings.HasPrefix(p, "/") && strings.HasSuffix(p, "/") {
		if re, err := compileCachedRegexp(p[1 : len(p)-1]); err == nil {
			return re.MatchString(v)
		}
	}
	if strings.ContainsAny(p, "*?[") {
		if ok, err := path.Match(strings.ToLower(p), strings.ToLower(v)); err == nil && ok {
			return true
		}
	}
	return false
}

// ResolveForContext resolves the effective Policy for a specific (agent, tenant, env)
// tuple by layering all matching Scopes in order on top of the global base Policy.
func ResolveForContext(base Policy, agent, tenant, env string) Policy {
	if len(base.Scopes) == 0 {
		return base
	}
	eff := base
	eff.Tools = append([]ToolRule(nil), base.Tools...)
	if len(base.DLP.CustomPatterns) > 0 {
		eff.DLP.CustomPatterns = append([]DLPPattern(nil), base.DLP.CustomPatterns...)
	}

	var scopedTools []ToolRule
	for _, sc := range base.Scopes {
		if !MatchScopePattern(sc.Agent, agent) {
			continue
		}
		if !MatchScopePattern(sc.Tenant, tenant) {
			continue
		}
		if !MatchScopePattern(sc.Env, env) {
			continue
		}
		if sc.Limits != nil {
			if sc.Limits.MaxUSDPerRun > 0 {
				eff.Limits.MaxUSDPerRun = sc.Limits.MaxUSDPerRun
			}
			if sc.Limits.MaxUSDPerMinute > 0 {
				eff.Limits.MaxUSDPerMinute = sc.Limits.MaxUSDPerMinute
			}
			if sc.Limits.MaxTurnsPerRun > 0 {
				eff.Limits.MaxTurnsPerRun = sc.Limits.MaxTurnsPerRun
			}
			if sc.Limits.MaxTokensPerRun > 0 {
				eff.Limits.MaxTokensPerRun = sc.Limits.MaxTokensPerRun
			}
		}
		if sc.LoopDetection != nil {
			if sc.LoopDetection.MaxIdenticalToolCalls > 0 {
				eff.LoopDetection.MaxIdenticalToolCalls = sc.LoopDetection.MaxIdenticalToolCalls
			}
			if sc.LoopDetection.DetectOscillation {
				eff.LoopDetection.DetectOscillation = true
			}
			if sc.LoopDetection.SimilarityThreshold > 0 {
				eff.LoopDetection.SimilarityThreshold = sc.LoopDetection.SimilarityThreshold
			}
		}
		if sc.DLP != nil {
			if sc.DLP.BlockSecretsEgress {
				eff.DLP.BlockSecretsEgress = true
			}
			if sc.DLP.RedactPIIInLogs {
				eff.DLP.RedactPIIInLogs = true
			}
			if sc.DLP.DisablePayloadCapture {
				eff.DLP.DisablePayloadCapture = true
			}
			if len(sc.DLP.CustomPatterns) > 0 {
				eff.DLP.CustomPatterns = append(eff.DLP.CustomPatterns, sc.DLP.CustomPatterns...)
			}
		}
		if len(sc.Tools) > 0 {
			scopedTools = append(scopedTools, sc.Tools...)
		}
	}
	if len(scopedTools) > 0 {
		eff.Tools = append(scopedTools, eff.Tools...)
	}
	return eff
}

// FormatYAML serializes a Policy into a clean, canonical fusebox.yaml document
// without any external YAML dependency.
func FormatYAML(p Policy) string {
	var b strings.Builder

	b.WriteString("limits:\n")
	fmt.Fprintf(&b, "  max_usd_per_run: %s\n", formatFloat(p.Limits.MaxUSDPerRun))
	fmt.Fprintf(&b, "  max_usd_per_minute: %s\n", formatFloat(p.Limits.MaxUSDPerMinute))
	fmt.Fprintf(&b, "  max_turns_per_run: %d\n", p.Limits.MaxTurnsPerRun)
	fmt.Fprintf(&b, "  max_tokens_per_run: %d\n", p.Limits.MaxTokensPerRun)

	b.WriteString("\nloop_detection:\n")
	fmt.Fprintf(&b, "  max_identical_tool_calls: %d\n", p.LoopDetection.MaxIdenticalToolCalls)
	fmt.Fprintf(&b, "  detect_oscillation: %t\n", p.LoopDetection.DetectOscillation)
	fmt.Fprintf(&b, "  similarity_threshold: %s\n", formatFloat(p.LoopDetection.SimilarityThreshold))

	b.WriteString("\ntenant_downgrade:\n")
	fmt.Fprintf(&b, "  enabled: %t\n", p.TenantDowngrade.Enabled)
	fmt.Fprintf(&b, "  monthly_spend_threshold_usd: %s\n", formatFloat(p.TenantDowngrade.MonthlySpendThresholdUSD))
	if strings.TrimSpace(p.TenantDowngrade.FallbackModel) != "" {
		fmt.Fprintf(&b, "  fallback_model: %s\n", quoteYAML(p.TenantDowngrade.FallbackModel))
	}
	if len(p.TenantDowngrade.ProviderFallbacks) > 0 {
		keys := make([]string, 0, len(p.TenantDowngrade.ProviderFallbacks))
		for k := range p.TenantDowngrade.ProviderFallbacks {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		b.WriteString("  provider_fallbacks:\n")
		for _, k := range keys {
			v := strings.TrimSpace(p.TenantDowngrade.ProviderFallbacks[k])
			if v != "" {
				fmt.Fprintf(&b, "    %s: %s\n", k, quoteYAML(v))
			}
		}
	}

	b.WriteString("\ndlp:\n")
	fmt.Fprintf(&b, "  block_secrets_egress: %t\n", p.DLP.BlockSecretsEgress)
	fmt.Fprintf(&b, "  redact_pii_in_logs: %t\n", p.DLP.RedactPIIInLogs)
	if p.DLP.DisablePayloadCapture {
		b.WriteString("  disable_payload_capture: true\n")
	}
	if len(p.DLP.CustomPatterns) > 0 {
		b.WriteString("  custom_patterns:\n")
		for _, pat := range p.DLP.CustomPatterns {
			fmt.Fprintf(&b, "    - name: %s\n", quoteYAML(pat.Name))
			fmt.Fprintf(&b, "      pattern: %s\n", quoteYAML(pat.Pattern))
			action := strings.TrimSpace(pat.Action)
			if action == "" {
				action = "block"
			}
			fmt.Fprintf(&b, "      action: %s\n", action)
		}
	}

	if len(p.Tools) == 0 {
		b.WriteString("\ntools: []\n")
	} else {
		b.WriteString("\ntools:\n")
		for _, t := range p.Tools {
			writeYAMLTool(&b, "  ", t)
		}
	}

	if len(p.Scopes) > 0 {
		b.WriteString("\nscopes:\n")
		for _, sc := range p.Scopes {
			fmt.Fprintf(&b, "  - name: %s\n", quoteYAML(sc.Name))
			if strings.TrimSpace(sc.Agent) != "" {
				fmt.Fprintf(&b, "    agent: %s\n", quoteYAML(sc.Agent))
			}
			if strings.TrimSpace(sc.Tenant) != "" {
				fmt.Fprintf(&b, "    tenant: %s\n", quoteYAML(sc.Tenant))
			}
			if strings.TrimSpace(sc.Env) != "" {
				fmt.Fprintf(&b, "    env: %s\n", quoteYAML(sc.Env))
			}
			if sc.Limits != nil {
				b.WriteString("    limits:\n")
				if sc.Limits.MaxUSDPerRun > 0 {
					fmt.Fprintf(&b, "      max_usd_per_run: %s\n", formatFloat(sc.Limits.MaxUSDPerRun))
				}
				if sc.Limits.MaxUSDPerMinute > 0 {
					fmt.Fprintf(&b, "      max_usd_per_minute: %s\n", formatFloat(sc.Limits.MaxUSDPerMinute))
				}
				if sc.Limits.MaxTurnsPerRun > 0 {
					fmt.Fprintf(&b, "      max_turns_per_run: %d\n", sc.Limits.MaxTurnsPerRun)
				}
				if sc.Limits.MaxTokensPerRun > 0 {
					fmt.Fprintf(&b, "      max_tokens_per_run: %d\n", sc.Limits.MaxTokensPerRun)
				}
			}
			if sc.LoopDetection != nil {
				b.WriteString("    loop_detection:\n")
				if sc.LoopDetection.MaxIdenticalToolCalls > 0 {
					fmt.Fprintf(&b, "      max_identical_tool_calls: %d\n", sc.LoopDetection.MaxIdenticalToolCalls)
				}
				fmt.Fprintf(&b, "      detect_oscillation: %t\n", sc.LoopDetection.DetectOscillation)
				if sc.LoopDetection.SimilarityThreshold > 0 {
					fmt.Fprintf(&b, "      similarity_threshold: %s\n", formatFloat(sc.LoopDetection.SimilarityThreshold))
				}
			}
			if sc.DLP != nil {
				b.WriteString("    dlp:\n")
				if sc.DLP.BlockSecretsEgress {
					b.WriteString("      block_secrets_egress: true\n")
				}
				if sc.DLP.RedactPIIInLogs {
					b.WriteString("      redact_pii_in_logs: true\n")
				}
				if sc.DLP.DisablePayloadCapture {
					b.WriteString("      disable_payload_capture: true\n")
				}
				if len(sc.DLP.CustomPatterns) > 0 {
					b.WriteString("      custom_patterns:\n")
					for _, pat := range sc.DLP.CustomPatterns {
						fmt.Fprintf(&b, "        - name: %s\n", quoteYAML(pat.Name))
						fmt.Fprintf(&b, "          pattern: %s\n", quoteYAML(pat.Pattern))
						action := strings.TrimSpace(pat.Action)
						if action == "" {
							action = "block"
						}
						fmt.Fprintf(&b, "          action: %s\n", action)
					}
				}
			}
			if len(sc.Tools) > 0 {
				b.WriteString("    tools:\n")
				for _, t := range sc.Tools {
					writeYAMLTool(&b, "      ", t)
				}
			}
		}
	}

	return b.String()
}

func writeYAMLTool(b *strings.Builder, indent string, t ToolRule) {
	fmt.Fprintf(b, "%s- name: %s\n", indent, quoteYAML(t.Name))
	fmt.Fprintf(b, "%s  match: %s\n", indent, quoteYAML(t.Match))
	if strings.TrimSpace(t.WhenArgsMatch) != "" {
		fmt.Fprintf(b, "%s  when_args_match: %s\n", indent, quoteYAML(t.WhenArgsMatch))
	}
	if strings.TrimSpace(t.WhenArgGt) != "" {
		fmt.Fprintf(b, "%s  when_arg_gt: %s\n", indent, quoteYAML(t.WhenArgGt))
	}
	if strings.TrimSpace(t.WhenArgLt) != "" {
		fmt.Fprintf(b, "%s  when_arg_lt: %s\n", indent, quoteYAML(t.WhenArgLt))
	}
	if strings.TrimSpace(t.WhenArgEq) != "" {
		fmt.Fprintf(b, "%s  when_arg_eq: %s\n", indent, quoteYAML(t.WhenArgEq))
	}
	if strings.TrimSpace(t.WhenArgNeq) != "" {
		fmt.Fprintf(b, "%s  when_arg_neq: %s\n", indent, quoteYAML(t.WhenArgNeq))
	}
	fmt.Fprintf(b, "%s  action: %s\n", indent, t.Action)
	if strings.TrimSpace(t.Reason) != "" {
		fmt.Fprintf(b, "%s  reason: %s\n", indent, quoteYAML(t.Reason))
	}
}

func quoteYAML(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return `""`
	}
	needsQuote := strings.ContainsAny(trimmed, `:#{}[]"'*?&!|>%@\`+"`") ||
		strings.Contains(trimmed, " ") ||
		trimmed != s
	if needsQuote {
		return strconv.Quote(trimmed)
	}
	return trimmed
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func parseFieldValuePair(expr, fieldName string) (string, string, error) {
	idx := strings.IndexByte(expr, ':')
	if idx <= 0 || idx == len(expr)-1 {
		return "", "", fmt.Errorf("invalid %s %q (expected field:value)", fieldName, expr)
	}
	field := strings.TrimSpace(expr[:idx])
	val := strings.TrimSpace(expr[idx+1:])
	if field == "" || val == "" {
		return "", "", fmt.Errorf("invalid %s %q (expected field:value)", fieldName, expr)
	}
	return field, val, nil
}

func findAnyField(node any, field string) (any, bool) {
	if node == nil {
		return nil, false
	}
	if strings.Contains(field, ".") {
		parts := strings.Split(field, ".")
		cur := node
		ok := true
		for _, part := range parts {
			m, isMap := cur.(map[string]any)
			if !isMap {
				ok = false
				break
			}
			next, exists := m[part]
			if !exists {
				ok = false
				break
			}
			cur = next
		}
		if ok {
			return cur, true
		}
	}
	switch v := node.(type) {
	case map[string]any:
		if raw, exists := v[field]; exists {
			return raw, true
		}
		for _, child := range v {
			if found, ok := findAnyField(child, field); ok {
				return found, true
			}
		}
	case []any:
		for _, item := range v {
			if found, ok := findAnyField(item, field); ok {
				return found, true
			}
		}
	}
	return nil, false
}

func valuesEqual(actual any, expected string) bool {
	if actualNum, ok := toFloat64(actual); ok {
		if expNum, err := strconv.ParseFloat(strings.TrimSpace(expected), 64); err == nil {
			return actualNum == expNum
		}
	}
	return strings.EqualFold(strings.TrimSpace(fmt.Sprintf("%v", actual)), strings.TrimSpace(expected))
}
