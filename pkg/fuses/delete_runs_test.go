package fuses

import (
	"testing"

	"github.com/jordanlumley/fusebox/pkg/policy"
)

func TestDeleteRunsMatchingAndEnvPropagation(t *testing.T) {
	pol := policy.DefaultPolicy()
	pol.TenantDowngrade.Enabled = true
	pol.TenantDowngrade.MonthlySpendThresholdUSD = 1.00
	pol.TenantDowngrade.FallbackModel = "gpt-4o-mini"

	eng := NewEngine(pol, nil)

	// Record a demo run and a prod run under different tenants + one demo run under acme-corp
	eng.RecordTurn(TurnRecordInput{
		RunID:   "demo-1",
		Tenant:  "demo",
		Agent:   "demo-agent",
		Env:     "demo",
		Model:   "gpt-4o",
		CostUSD: 0.40,
	})
	eng.RecordTurn(TurnRecordInput{
		RunID:   "demo-2",
		Tenant:  "acme-corp",
		Agent:   "demo-agent",
		Env:     "demo",
		Model:   "gpt-4o",
		CostUSD: 0.90,
	})
	eng.RecordTurn(TurnRecordInput{
		RunID:   "prod-1",
		Tenant:  "acme-corp",
		Agent:   "billing-agent",
		Env:     "prod",
		Model:   "claude-sonnet-4",
		CostUSD: 0.25,
	})

	// Verify Env was stored
	rDemo, ok := eng.GetRun("demo-1")
	if !ok || rDemo.Env != "demo" {
		t.Fatalf("expected demo-1 env=demo, got ok=%v env=%q", ok, rDemo.Env)
	}
	// acme-corp total spend is 0.90 + 0.25 = 1.15 >= 1.00 threshold -> auto-downgrade active before deletion
	decBefore, _ := eng.CheckPreRequest(PreRequestInput{RunID: "prod-check", Tenant: "acme-corp", Model: "gpt-4o"})
	if !decBefore.Downgraded {
		t.Fatalf("expected tenant downgrade before deleting demo runs")
	}

	// Delete all env=="demo" runs (plus our synthetic prod-check)
	deleted := eng.DeleteRunsMatching(func(r RunSummary) bool {
		return r.Env == "demo" || r.RunID == "prod-check"
	})
	if len(deleted) != 3 {
		t.Fatalf("expected 3 deleted runs, got %v", deleted)
	}

	// Remaining runs: only prod-1
	runs := eng.SnapshotRuns()
	if len(runs) != 1 || runs[0].RunID != "prod-1" {
		t.Fatalf("expected only prod-1 remaining, got %+v", runs)
	}

	// FinOpsSummary must reflect ONLY prod-1 ($0.25 under acme-corp, no demo tenant)
	fin := eng.FinOpsSummary()
	if fin.TotalSpentUSD != 0.25 || len(fin.Tenants) != 1 || fin.Tenants[0].Tenant != "acme-corp" {
		t.Fatalf("unexpected FinOpsSummary after DeleteRunsMatching: %+v", fin)
	}

	// Rebuilt tenant spend ($0.25 < $1.00) must NO LONGER trigger auto-downgrade!
	decAfter, _ := eng.CheckPreRequest(PreRequestInput{RunID: "prod-2", Tenant: "acme-corp", Model: "gpt-4o"})
	if decAfter.Downgraded {
		t.Fatalf("expected tenant downgrade cleared after deleting demo spend, got %+v", decAfter)
	}
}
