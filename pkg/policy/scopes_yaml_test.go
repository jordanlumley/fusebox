package policy

import (
	"strings"
	"testing"
)

func TestResolveForContextAndStructuredToolOperators(t *testing.T) {
	base := DefaultPolicy()
	base.Limits.MaxUSDPerRun = 5.00
	base.Scopes = []PolicyScope{
		{
			Name:   "billing-prod",
			Agent:  "billing-agent*",
			Tenant: "acme-*",
			Env:    "production",
			Limits: &LimitsConfig{
				MaxUSDPerRun:   1.25,
				MaxTurnsPerRun: 8,
			},
			LoopDetection: &LoopDetectionConfig{
				MaxIdenticalToolCalls: 2,
				DetectOscillation:     true,
			},
			Tools: []ToolRule{
				{
					Name:       "refund-low-confidence",
					Match:      "issue_refund",
					WhenArgLt:  "confidence:0.75",
					Action:     "require_approval",
					Reason:     "Low confidence refunds require approval",
				},
				{
					Name:       "block-non-usd",
					Match:      "issue_refund",
					WhenArgNeq: "currency:USD",
					Action:     "deny",
					Reason:     "Only USD refunds permitted",
				},
				{
					Name:      "approve-prod-delete",
					Match:     "delete_*",
					WhenArgEq: "env:production",
					Action:    "require_approval",
					Reason:    "Production deletes require sign-off",
				},
			},
		},
	}

	if err := Validate(base); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}

	// Non-matching agent inherits global base policy
	other := ResolveForContext(base, "research-agent@v1", "acme-corp", "production")
	if other.Limits.MaxUSDPerRun != 5.00 {
		t.Fatalf("expected global cap 5.00 for non-matching agent, got %.2f", other.Limits.MaxUSDPerRun)
	}

	// Matching scope overrides limits & prepends scoped tool rules
	billing := ResolveForContext(base, "billing-agent@v2", "acme-corp", "production")
	if billing.Limits.MaxUSDPerRun != 1.25 || billing.Limits.MaxTurnsPerRun != 8 || billing.LoopDetection.MaxIdenticalToolCalls != 2 {
		t.Fatalf("unexpected resolved billing scope: %+v", billing)
	}
	if act, rule := EvaluateToolCall(billing, "issue_refund", `{"confidence":0.42,"currency":"USD","amount_usd":50}`); act != "require_approval" || rule == nil || rule.Name != "refund-low-confidence" {
		t.Fatalf("expected WhenArgLt to trigger require_approval, got act=%s rule=%+v", act, rule)
	}
	if act, rule := EvaluateToolCall(billing, "issue_refund", `{"confidence":0.95,"currency":"EUR","amount_usd":50}`); act != "deny" || rule == nil || rule.Name != "block-non-usd" {
		t.Fatalf("expected WhenArgNeq to trigger deny, got act=%s rule=%+v", act, rule)
	}
	if act, rule := EvaluateToolCall(billing, "delete_invoice", `{"env":"production"}`); act != "require_approval" || rule == nil || rule.Name != "approve-prod-delete" {
		t.Fatalf("expected WhenArgEq to trigger require_approval, got act=%s rule=%+v", act, rule)
	}
}

func TestFormatAndParseYAMLRoundTrip(t *testing.T) {
	orig := DefaultPolicy()
	orig.DLP.CustomPatterns = []DLPPattern{
		{Name: "internal_token", Pattern: `int_[a-z0-9]{16}`, Action: "block"},
	}
	orig.Scopes = []PolicyScope{
		{
			Name:  "staging-relaxed",
			Agent: "qa-*",
			Env:   "staging",
			Limits: &LimitsConfig{
				MaxUSDPerRun:   0.50,
				MaxTurnsPerRun: 5,
			},
			Tools: []ToolRule{
				{
					Name:      "allow-staging-sql",
					Match:     "run_sql",
					WhenArgEq: "env:staging",
					Action:    "allow",
					Reason:    "Allowed in staging",
				},
			},
		},
	}

	yamlStr := FormatYAML(orig)
	if !strings.Contains(yamlStr, "provider_fallbacks:") || !strings.Contains(yamlStr, "custom_patterns:") || !strings.Contains(yamlStr, "scopes:") {
		t.Fatalf("FormatYAML missing expected sections:\n%s", yamlStr)
	}

	parsed, err := ParseYAML([]byte(yamlStr))
	if err != nil {
		t.Fatalf("ParseYAML round-trip failed: %v\nYAML:\n%s", err, yamlStr)
	}
	if parsed.TenantDowngrade.ProviderFallbacks["anthropic"] != "claude-3-5-haiku" {
		t.Fatalf("expected anthropic fallback preserved, got %+v", parsed.TenantDowngrade.ProviderFallbacks)
	}
	if len(parsed.DLP.CustomPatterns) != 1 || parsed.DLP.CustomPatterns[0].Name != "internal_token" {
		t.Fatalf("expected custom DLP pattern preserved, got %+v", parsed.DLP.CustomPatterns)
	}
	if len(parsed.Scopes) != 1 || parsed.Scopes[0].Name != "staging-relaxed" || parsed.Scopes[0].Limits.MaxUSDPerRun != 0.50 {
		t.Fatalf("expected scope preserved, got %+v", parsed.Scopes)
	}
	if len(parsed.Scopes[0].Tools) != 1 || parsed.Scopes[0].Tools[0].WhenArgEq != "env:staging" {
		t.Fatalf("expected scoped tool rule preserved, got %+v", parsed.Scopes[0].Tools)
	}
}
