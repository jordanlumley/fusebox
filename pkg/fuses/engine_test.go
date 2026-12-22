package fuses

import (
	"errors"
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestSpendVelocityAndTenantDowngrade(t *testing.T) {
	pol := policy.DefaultPolicy()
	pol.Limits.MaxUSDPerRun = 1.00
	pol.Limits.MaxUSDPerMinute = 0.60
	pol.TenantDowngrade.Enabled = true
	pol.TenantDowngrade.MonthlySpendThresholdUSD = 0.80
	pol.TenantDowngrade.FallbackModel = "gpt-4o-mini"

	eng := NewEngine(pol, nil)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	eng.SetClock(func() time.Time { return now })

	if _, trip := eng.CheckPreRequest(PreRequestInput{RunID: "r1", Tenant: "acme-corp", Agent: "a1", Model: "gpt-4o"}); trip != nil {
		t.Fatalf("unexpected trip on turn 1: %+v", trip)
	}
	eng.RecordTurn(TurnRecordInput{RunID: "r1", Tenant: "acme-corp", Agent: "a1", Model: "gpt-4o", CostUSD: 0.45})

	now = now.Add(10 * time.Second)
	eng.RecordTurn(TurnRecordInput{RunID: "r1", Tenant: "acme-corp", Agent: "a1", Model: "gpt-4o", CostUSD: 0.40})

	now = now.Add(5 * time.Second)
	_, trip := eng.CheckPreRequest(PreRequestInput{RunID: "r1", Tenant: "acme-corp", Agent: "a1", Model: "gpt-4o"})
	if trip == nil || trip.HTTPStatus != 402 || !errors.Is(trip, protocol.ErrBudgetTripped) {
		t.Fatalf("expected 402 ErrBudgetTripped velocity trip, got %+v", trip)
	}

	now = now.Add(70 * time.Second)
	dec, trip := eng.CheckPreRequest(PreRequestInput{RunID: "r2", Tenant: "acme-corp", Agent: "a1", Model: "gpt-4o"})
	if trip != nil {
		t.Fatalf("unexpected trip on r2: %+v", trip)
	}
	if !dec.Downgraded || dec.EffectiveModel != "gpt-4o-mini" {
		t.Fatalf("expected tenant auto-downgrade to gpt-4o-mini, got %+v", dec)
	}
}

func TestLoopExactOscillationAndNearDuplicate(t *testing.T) {
	pol := policy.DefaultPolicy()
	pol.LoopDetection.MaxIdenticalToolCalls = 3
	pol.LoopDetection.DetectOscillation = true
	pol.LoopDetection.SimilarityThreshold = 0.85
	eng := NewEngine(pol, nil)

	for i := 1; i <= 2; i++ {
		if _, trip := eng.CheckToolCall("run-exact", "acme", "agent", "", "search_orders", `{"id":"ORD-ERR"}`); trip != nil {
			t.Fatalf("call %d should not trip yet: %+v", i, trip)
		}
	}
	_, trip := eng.CheckToolCall("run-exact", "acme", "agent", "", "search_orders", `{"id":"ORD-ERR"}`)
	if trip == nil || trip.HTTPStatus != 429 || trip.Pattern != "identical_tool_call" || !errors.Is(trip, protocol.ErrLoopDetected) {
		t.Fatalf("expected 429 identical_tool_call, got %+v", trip)
	}

	seq := []struct{ name, args string }{
		{"read_config", `{"env":"prod","v":1}`},
		{"apply_patch", `{"env":"prod","v":2}`},
		{"read_config", `{"env":"prod","v":3}`},
		{"apply_patch", `{"env":"prod","v":4}`},
	}
	var oscTrip *TripError
	for _, s := range seq {
		_, oscTrip = eng.CheckToolCall("run-osc", "globex", "healer", "", s.name, s.args)
	}
	if oscTrip == nil || oscTrip.HTTPStatus != 429 || oscTrip.Pattern != "oscillation_cycle" {
		t.Fatalf("expected 429 oscillation_cycle on 4th call, got %+v", oscTrip)
	}

	nearArgs := []string{
		`{"customer":"acme_corp","region":"us_east_1","status":"pending","currency":"usd","tier":"enterprise","page":"1"}`,
		`{"customer":"acme_corp","region":"us_east_1","status":"pending","currency":"usd","tier":"enterprise","page":"2"}`,
		`{"customer":"acme_corp","region":"us_east_1","status":"pending","currency":"usd","tier":"enterprise","page":"3"}`,
	}
	var simTrip *TripError
	for _, a := range nearArgs {
		_, simTrip = eng.CheckToolCall("run-sim", "acme", "searcher", "", "query_ledger", a)
	}
	if simTrip == nil || simTrip.HTTPStatus != 429 || simTrip.Pattern != "near_duplicate_thrash" {
		t.Fatalf("expected 429 near_duplicate_thrash, got %+v", simTrip)
	}
}

func TestDLPSecretEgressBlocking(t *testing.T) {
	eng := NewEngine(policy.DefaultPolicy(), nil)
	secrets := []string{
		"here is my openai key sk-proj-abcdefghijklmnopqrstuvwxyz123456",
		"stripe key sk_live_1234567890abcdef1234",
		"aws key AKIAIOSFODNN7EXAMPLE",
		"github token ghp_1234567890abcdefghij1234567890",
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAK...",
	}
	for i, s := range secrets {
		_, trip := eng.CheckPreRequest(PreRequestInput{
			RunID:   "dlp-test-" + string(rune('a'+i)),
			Tenant:  "initech",
			Agent:   "sec-bot",
			Model:   "gpt-4o",
			RawBody: s,
		})
		if trip == nil || trip.HTTPStatus != 403 || trip.Rule != "dlp-secret-egress" || !errors.Is(trip, protocol.ErrPolicyDenied) {
			t.Fatalf("secret %d was not blocked by DLP: %+v", i, trip)
		}
	}
}

func TestKillSwitchAndReset(t *testing.T) {
	eng := NewEngine(policy.DefaultPolicy(), nil)
	eng.SetGlobalKilled(true)
	_, trip := eng.CheckPreRequest(PreRequestInput{RunID: "k1", Model: "gpt-4o"})
	if trip == nil || trip.HTTPStatus != 423 || !errors.Is(trip, protocol.ErrCircuitKilled) {
		t.Fatalf("expected 423 ErrCircuitKilled, got %+v", trip)
	}

	eng.SetGlobalKilled(false)
	eng.KillRun("k2", "manual stop")
	_, trip = eng.CheckPreRequest(PreRequestInput{RunID: "k2", Model: "gpt-4o"})
	if trip == nil || trip.HTTPStatus != 423 {
		t.Fatalf("expected 423 per-run kill, got %+v", trip)
	}

	if _, ok := eng.ResetRun("k2"); !ok {
		t.Fatalf("ResetRun failed")
	}
	if _, trip := eng.CheckPreRequest(PreRequestInput{RunID: "k2", Model: "gpt-4o"}); trip != nil {
		t.Fatalf("expected run k2 to proceed after reset, got %+v", trip)
	}
}
