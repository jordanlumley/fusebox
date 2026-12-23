package fuses

import (
	"errors"
	"strings"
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
		{"read_config", `{"env":"prod","service":"billing"}`},
		{"apply_patch", `{"env":"prod","service":"billing","patch":"v1"}`},
		{"read_config", `{"env":"prod","service":"billing"}`},
		{"apply_patch", `{"env":"prod","service":"billing","patch":"v1"}`},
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

func TestOscillationRequiresMatchingOrSimilarArgs(t *testing.T) {
	pol := policy.DefaultPolicy()
	pol.LoopDetection.DetectOscillation = true
	pol.LoopDetection.SimilarityThreshold = 0.85
	eng := NewEngine(pol, nil)

	// 1. Normal coding agent alternating read_file / edit_file across different files must PASS.
	codingSeq := []struct{ name, args string }{
		{"read_file", `{"path":"internal/auth/login.go"}`},
		{"edit_file", `{"path":"internal/auth/login.go","old":"return nil","new":"return err"}`},
		{"read_file", `{"path":"pkg/billing/invoice.go"}`},
		{"edit_file", `{"path":"pkg/billing/invoice.go","old":"total := 0","new":"total := subtotal"}`},
	}
	for i, s := range codingSeq {
		if _, trip := eng.CheckToolCall("run-coding-ok", "acme", "coder", "", s.name, s.args); trip != nil {
			t.Fatalf("normal coding sequence falsely tripped on step %d: %+v", i+1, trip)
		}
	}

	// 2. Identical alternating args must TRIP oscillation_cycle.
	identicalSeq := []struct{ name, args string }{
		{"read_file", `{"path":"internal/auth/login.go"}`},
		{"edit_file", `{"path":"internal/auth/login.go","diff":"retry"}`},
		{"read_file", `{"path":"internal/auth/login.go"}`},
		{"edit_file", `{"path":"internal/auth/login.go","diff":"retry"}`},
	}
	var oscTrip *TripError
	for _, s := range identicalSeq {
		_, oscTrip = eng.CheckToolCall("run-osc-identical", "acme", "coder", "", s.name, s.args)
	}
	if oscTrip == nil || oscTrip.HTTPStatus != 429 || oscTrip.Pattern != "oscillation_cycle" {
		t.Fatalf("expected 429 oscillation_cycle for identical alternating args, got %+v", oscTrip)
	}

	// 3. Near-identical alternating args (Jaccard >= SimilarityThreshold) must TRIP oscillation_cycle.
	nearSeq := []struct{ name, args string }{
		{"read_config", `{"cluster":"prod_us_east","namespace":"payments","service":"checkout","region":"us_east_1","tier":"primary","rev":"1"}`},
		{"apply_patch", `{"cluster":"prod_us_east","namespace":"payments","service":"checkout","region":"us_east_1","tier":"primary","rev":"1"}`},
		{"read_config", `{"cluster":"prod_us_east","namespace":"payments","service":"checkout","region":"us_east_1","tier":"primary","rev":"2"}`},
		{"apply_patch", `{"cluster":"prod_us_east","namespace":"payments","service":"checkout","region":"us_east_1","tier":"primary","rev":"2"}`},
	}
	var nearTrip *TripError
	for _, s := range nearSeq {
		_, nearTrip = eng.CheckToolCall("run-osc-near", "acme", "healer", "", s.name, s.args)
	}
	if nearTrip == nil || nearTrip.HTTPStatus != 429 || nearTrip.Pattern != "oscillation_cycle" {
		t.Fatalf("expected 429 oscillation_cycle for near-identical alternating args, got %+v", nearTrip)
	}

	// 4. Zero SimilarityThreshold falls back to sensible default: different args pass, identical trip.
	polZero := policy.DefaultPolicy()
	polZero.LoopDetection.DetectOscillation = true
	polZero.LoopDetection.SimilarityThreshold = 0
	engZero := NewEngine(polZero, nil)
	for i, s := range codingSeq {
		if _, trip := engZero.CheckToolCall("run-zero-ok", "acme", "coder", "", s.name, s.args); trip != nil {
			t.Fatalf("zero-threshold fallback falsely tripped normal coding step %d: %+v", i+1, trip)
		}
	}
	var zeroTrip *TripError
	for _, s := range identicalSeq {
		_, zeroTrip = engZero.CheckToolCall("run-zero-trip", "acme", "coder", "", s.name, s.args)
	}
	if zeroTrip == nil || zeroTrip.HTTPStatus != 429 || zeroTrip.Pattern != "oscillation_cycle" {
		t.Fatalf("expected zero-threshold fallback to trip identical oscillation, got %+v", zeroTrip)
	}
}

func TestOpenAIKeyRegexTighteningAndToolArgsRedaction(t *testing.T) {
	// Benign lowercase hyphenated slugs must NOT false-positive.
	benign := []string{
		"ticket reference sk-support-ticket-2026-04-01",
		"slug sk-customer-onboarding-flow-v2",
		"plain lowercase sk-thisisjustalowercaseslug",
	}
	for _, txt := range benign {
		if matched, kind := ScanSecrets(txt); matched {
			t.Fatalf("benign string %q falsely flagged as %q", txt, kind)
		}
		if got := RedactSensitive(txt); got != txt {
			t.Fatalf("benign string %q was unexpectedly redacted to %q", txt, got)
		}
	}

	// Real OpenAI key formats must still match and redact.
	realKeys := []string{
		"sk-proj-abcdefghijklmnopqrstuvwxyz123456",
		"sk-svcacct-1234567890abcdefghij_KL99",
		"sk-AbCdEf1234567890GhIjKlMnOpQr",
		"sk-abcdef1234567890abcdef123456",
	}
	for _, key := range realKeys {
		if matched, kind := ScanSecrets("token=" + key); !matched || kind != "openai_api_key" {
			t.Fatalf("real OpenAI key %q was not detected (matched=%v kind=%q)", key, matched, kind)
		}
		redacted := RedactSensitive("token=" + key)
		if strings.Contains(redacted, key) || !strings.Contains(redacted, "[REDACTED:OPENAI_KEY]") {
			t.Fatalf("real OpenAI key %q was not redacted: %q", key, redacted)
		}
	}

	// RedactPIIInLogs must also redact ev.ToolArgs.
	pol := policy.DefaultPolicy()
	pol.DLP.RedactPIIInLogs = true
	eng := NewEngine(pol, nil)
	ev := eng.RecordTurn(TurnRecordInput{
		RunID:      "redact-args-run",
		Tenant:     "acme",
		Agent:      "support-bot",
		Model:      "gpt-4o",
		ToolName:   "lookup_customer",
		ToolArgs:   `{"ssn":"123-45-6789","api_key":"sk-proj-abcdefghijklmnopqrstuvwxyz123456"}`,
		ToolOutput: `{"note":"ok"}`,
		Message:    "lookup customer 123-45-6789",
	})
	if strings.Contains(ev.ToolArgs, "123-45-6789") || strings.Contains(ev.ToolArgs, "sk-proj-") {
		t.Fatalf("expected ev.ToolArgs to be redacted, got %q", ev.ToolArgs)
	}
	if !strings.Contains(ev.ToolArgs, "[REDACTED:SSN]") || !strings.Contains(ev.ToolArgs, "[REDACTED:OPENAI_KEY]") {
		t.Fatalf("expected redaction markers in ev.ToolArgs, got %q", ev.ToolArgs)
	}
	run, ok := eng.GetRun("redact-args-run")
	if !ok || len(run.Events) == 0 || strings.Contains(run.Events[0].ToolArgs, "123-45-6789") {
		t.Fatalf("expected stored run event ToolArgs to be redacted, got %+v", run.Events)
	}
}
