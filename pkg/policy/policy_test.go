package policy

import (
	"path/filepath"
	"testing"
)

func TestLoadFuseboxYAML(t *testing.T) {
	p, err := LoadFile(filepath.Join("..", "..", "fusebox.yaml"))
	if err != nil {
		t.Fatalf("LoadFile(fusebox.yaml) failed: %v", err)
	}

	if p.Limits.MaxUSDPerRun != 2.00 {
		t.Fatalf("expected max_usd_per_run=2.00, got %v", p.Limits.MaxUSDPerRun)
	}
	if p.Limits.MaxUSDPerMinute != 0.75 {
		t.Fatalf("expected max_usd_per_minute=0.75, got %v", p.Limits.MaxUSDPerMinute)
	}
	if p.Limits.MaxTurnsPerRun != 20 {
		t.Fatalf("expected max_turns_per_run=20, got %v", p.Limits.MaxTurnsPerRun)
	}
	if p.Limits.MaxTokensPerRun != 120000 {
		t.Fatalf("expected max_tokens_per_run=120000, got %v", p.Limits.MaxTokensPerRun)
	}
	if len(p.Tools) != 3 {
		t.Fatalf("expected 3 tool rules, got %d", len(p.Tools))
	}
}

func TestEvaluateToolCall(t *testing.T) {
	p := DefaultPolicy()
	p.Tools = append(p.Tools, ToolRule{
		Name:   "glob-stripe",
		Match:  "stripe_*",
		Action: "require_approval",
		Reason: "Stripe mutations require approval",
	})

	act, rule := EvaluateToolCall(p, "run_sql", `{"query":"DROP TABLE invoices;"}`)
	if act != "deny" || rule == nil || rule.Name != "block-destructive-sql" {
		t.Fatalf("expected deny block-destructive-sql, got act=%s rule=%+v", act, rule)
	}

	act, rule = EvaluateToolCall(p, "run_sql", `{"query":"SELECT id FROM invoices LIMIT 10;"}`)
	if act != "allow" || rule != nil {
		t.Fatalf("expected allow for safe SELECT, got act=%s rule=%+v", act, rule)
	}

	act, _ = EvaluateToolCall(p, "issue_refund", `{"amount_usd":500,"order":"ORD-1"}`)
	if act != "allow" {
		t.Fatalf("expected allow at boundary 500, got %s", act)
	}

	act, rule = EvaluateToolCall(p, "issue_refund", `{"payload":{"amount_usd":1250.5},"order":"ORD-2"}`)
	if act != "require_approval" || rule == nil || rule.Name != "approve-high-refund" {
		t.Fatalf("expected require_approval for nested amount_usd=1250.5, got act=%s rule=%+v", act, rule)
	}

	act, rule = EvaluateToolCall(p, "stripe_cancel_sub", `{"sub_id":"sub_123"}`)
	if act != "require_approval" || rule == nil || rule.Name != "glob-stripe" {
		t.Fatalf("expected glob-stripe require_approval, got act=%s rule=%+v", act, rule)
	}
}

func TestParseYAMLRejectsInvalidAction(t *testing.T) {
	bad := `
tools:
  - name: bad-rule
    match: foo
    action: explode
`
	if _, err := ParseYAML([]byte(bad)); err == nil {
		t.Fatalf("expected validation error for invalid action")
	}
}
