package receipt

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/pkg/mcpguard"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestBuildAndFormatters(t *testing.T) {
	runs := []protocol.RunSummary{
		{
			RunID:               "run-root1",
			Agent:               "claude",
			Model:               "claude-sonnet-4-5",
			Status:              "closed",
			Turns:               2,
			SpentUSD:            0.145, // includes rolled-up child spend
			UncachedInputTokens: 2000,
			CacheCreationTokens: 1000,
			CacheReadTokens:     7000,
			OutputTokens:        900,
			SubagentSpendUSD: map[string]float64{
				"worker-a": 0.045,
			},
			Events: []protocol.TraceEvent{
				{Kind: "tool_call", ToolName: "get_charge", Status: "ok"},
				{Kind: "tool_call", ToolName: "issue_refund", ToolArgs: `{"amount_usd":1250}`, Status: "rehearsed", Message: "Rehearsed MCP issue_refund without dispatch (active policy: require_approval)"},
				{Kind: "tool_call", ToolName: "lookup_ticket", Status: "mcp_error", Message: "MCP isError"},
				{Kind: "fuse_trip", ToolName: "drop_table", Fuse: "blast_radius", Rule: "deny-destructive", Status: "denied", Message: "Blocked destructive tool"},
			},
		},
		{
			RunID:               "run-child1",
			ParentRunID:         "run-root1",
			Agent:               "worker-a",
			Model:               "claude-haiku-4-5",
			Status:              "closed",
			Turns:               1,
			SpentUSD:            0.045,
			UncachedInputTokens: 500,
			CacheReadTokens:     1500,
			OutputTokens:        300,
		},
	}

	rec := Build(BuildInput{
		RunID:          "run-root1",
		Agent:          "claude",
		Duration:       4200 * time.Millisecond,
		ExitCode:       0,
		BudgetLimitUSD: 2.00,
		RehearsalMode:  true,
		Runs:           runs,
		MCPDiet: &mcpguard.DietStats{
			OriginalTools:  12,
			AllowedTools:   3,
			RemovedTools:   9,
			EstTokensSaved: 1850,
		},
		MCPLockStatus: "verified (12 tools)",
	})

	// Ensure child spend was not double-counted (root already includes child spend).
	if rec.SpentUSD != 0.145 {
		t.Fatalf("expected non-double-counted SpentUSD=0.145, got %.6f", rec.SpentUSD)
	}
	if rec.Turns != 3 {
		t.Fatalf("expected 3 total turns across root+child, got %d", rec.Turns)
	}
	if rec.ToolsAllowed != 1 || rec.ToolsRehearsed != 1 || rec.ToolsBlocked != 1 || rec.MCPErrors != 1 {
		t.Fatalf("unexpected tool action counts: ok=%d reh=%d blk=%d err=%d",
			rec.ToolsAllowed, rec.ToolsRehearsed, rec.ToolsBlocked, rec.MCPErrors)
	}
	if rec.CacheHitRatePct <= 60 || rec.CacheHitRatePct >= 80 {
		t.Fatalf("expected cache hit rate ~70.8%%, got %.1f%%", rec.CacheHitRatePct)
	}

	term := FormatTerminal(rec)
	for _, want := range []string{
		"Fusebox Run Receipt",
		"run-root1",
		"COMPLETED (REHEARSAL)",
		"$0.1450",
		"claude-haiku-4-5, claude-sonnet-4-5",
		"worker-a ($0.0450)",
		"1 ok · 1 rehearsed · 0 held · 1 blocked · 1 MCP isError",
		"[REHEARSED] issue_refund",
		"12 -> 3 tools (saved ~1850 ctx tokens/turn) · lock: verified (12 tools)",
		"Not Seen",
	} {
		if !strings.Contains(term, want) {
			t.Errorf("terminal receipt missing %q:\n%s", want, term)
		}
	}

	md := FormatMarkdown(rec)
	for _, want := range []string{
		"### Fusebox Run Receipt",
		"`run-root1`",
		"$0.1450 / $2.00",
		"12 → 3 tools",
		"**REHEARSED** `issue_refund`",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown receipt missing %q:\n%s", want, md)
		}
	}

	rawJSON, err := FormatJSON(rec)
	if err != nil {
		t.Fatalf("FormatJSON error: %v", err)
	}
	var roundTrip RunReceipt
	if err := json.Unmarshal(rawJSON, &roundTrip); err != nil {
		t.Fatalf("unmarshal receipt JSON: %v", err)
	}
	if roundTrip.RunID != rec.RunID || roundTrip.SpentUSD != rec.SpentUSD {
		t.Fatalf("JSON roundtrip mismatch: %+v", roundTrip)
	}
}
