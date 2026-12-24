package fuses

import (
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/pkg/policy"
)

func TestScopedPolicyProviderSafeDowngradeAndCustomDLP(t *testing.T) {
	p := policy.DefaultPolicy()
	p.Limits.MaxUSDPerRun = 5.00
	p.TenantDowngrade.Enabled = true
	p.TenantDowngrade.MonthlySpendThresholdUSD = 1.00
	p.TenantDowngrade.ProviderFallbacks = map[string]string{
		"openai":    "gpt-4o-mini",
		"anthropic": "claude-3-5-haiku",
	}
	p.DLP.CustomPatterns = []policy.DLPPattern{
		{Name: "acme_secret", Pattern: `ACME_SECRET_[0-9]{6}`, Action: "block"},
	}
	p.Scopes = []policy.PolicyScope{
		{
			Name:   "tight-research",
			Agent:  "research-*",
			Limits: &policy.LimitsConfig{MaxUSDPerRun: 0.25},
		},
	}

	eng := NewEngine(p, nil)
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	eng.SetClock(func() time.Time { return now })

	// 1. Custom DLP + Anthropic key detection
	if _, trip := eng.CheckPreRequest(PreRequestInput{
		RunID: "run-dlp-1", Tenant: "acme", Agent: "helper", Model: "gpt-4o",
		RawBody: "here is ACME_SECRET_987654",
	}); trip == nil || trip.Code != "fusebox_policy_denied" {
		t.Fatalf("expected custom DLP pattern to block, got %+v", trip)
	}
	if _, trip := eng.CheckPreRequest(PreRequestInput{
		RunID: "run-dlp-2", Tenant: "acme", Agent: "helper", Model: "claude-sonnet-4",
		RawBody: "key=sk-ant-api03-abcdefghijklmnopqrstuvwx123456",
	}); trip == nil {
		t.Fatalf("expected Anthropic API key to be blocked by DLP")
	}

	// 2. Scoped cap enforces $0.25 on research-bot while allowing $1.00 on billing-bot
	eng.RecordTurn(TurnRecordInput{RunID: "run-res", Tenant: "acme", Agent: "research-bot", Model: "gpt-4o", CostUSD: 0.30})
	if _, trip := eng.CheckPreRequest(PreRequestInput{
		RunID: "run-res", Tenant: "acme", Agent: "research-bot", Model: "gpt-4o", RawBody: "hi",
	}); trip == nil || trip.Fuse != "spend_cap" {
		t.Fatalf("expected scoped $0.25 cap to trip research-bot, got %+v", trip)
	}

	// 3. Provider-safe auto-downgrade: Anthropic stays on Anthropic (claude-3-5-haiku), never gpt-4o-mini!
	eng.RecordTurn(TurnRecordInput{RunID: "run-bill-1", Tenant: "acme", Agent: "billing-bot", Model: "claude-sonnet-4", CostUSD: 1.50})
	dec, trip := eng.CheckPreRequest(PreRequestInput{
		RunID: "run-bill-2", Tenant: "acme", Agent: "billing-bot", Model: "claude-sonnet-4", RawBody: "hi",
	})
	if trip != nil {
		t.Fatalf("unexpected trip: %+v", trip)
	}
	if !dec.Downgraded || dec.EffectiveModel != "claude-3-5-haiku" {
		t.Fatalf("expected provider-safe downgrade to claude-3-5-haiku, got %+v", dec)
	}

	// 4. Monthly threshold resets cleanly on new calendar month
	now = time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	decNextMonth, trip := eng.CheckPreRequest(PreRequestInput{
		RunID: "run-bill-3", Tenant: "acme", Agent: "billing-bot", Model: "claude-sonnet-4", RawBody: "hi",
	})
	if trip != nil || decNextMonth.Downgraded {
		t.Fatalf("expected monthly spend counter to reset in Jan 2027, got dec=%+v trip=%+v", decNextMonth, trip)
	}
}
