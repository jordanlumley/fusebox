package receipt

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jordanlumley/fusebox/pkg/mcpguard"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

// ToolActionSummary captures a concise, reviewer-friendly record of an external tool or MCP action.
type ToolActionSummary struct {
	Tool    string `json:"tool"`
	Status  string `json:"status"` // ok | edited | rehearsed | held | denied | mcp_error | blocked
	Detail  string `json:"detail,omitempty"`
	Rule    string `json:"rule,omitempty"`
	Args    string `json:"args,omitempty"`
	IsWrite bool   `json:"is_write,omitempty"`
}

// RunReceipt is the canonical Day-1 output printed in terminals and GitHub Actions summaries.
type RunReceipt struct {
	RunID               string              `json:"run_id"`
	Agent               string              `json:"agent"`
	Status              string              `json:"status"`
	DurationMs          int64               `json:"duration_ms"`
	ExitCode            int                 `json:"exit_code"`
	Models              []string            `json:"models,omitempty"`
	Turns               int                 `json:"turns"`
	BudgetLimitUSD      float64             `json:"budget_limit_usd,omitempty"`
	SpentUSD            float64             `json:"spent_usd"`
	UncachedInputTokens int                 `json:"uncached_input_tokens"`
	CacheCreationTokens int                 `json:"cache_creation_tokens"`
	CacheReadTokens     int                 `json:"cache_read_tokens"`
	OutputTokens        int                 `json:"output_tokens"`
	CacheHitRatePct     float64             `json:"cache_hit_rate_pct"`
	SubagentSpendUSD    map[string]float64  `json:"subagent_spend_usd,omitempty"`
	ToolActions         []ToolActionSummary `json:"tool_actions,omitempty"`
	ToolsAllowed        int                 `json:"tools_allowed"`
	ToolsRehearsed      int                 `json:"tools_rehearsed"`
	ToolsBlocked        int                 `json:"tools_blocked"`
	ToolsHeld           int                 `json:"tools_held"`
	MCPErrors           int                 `json:"mcp_errors"`
	MCPDiet             *mcpguard.DietStats `json:"mcp_diet,omitempty"`
	MCPLockStatus       string              `json:"mcp_lock_status,omitempty"`
	RehearsalMode       bool                `json:"rehearsal_mode,omitempty"`
	Coverage            string              `json:"coverage"`
	CoverageGaps        string              `json:"coverage_gaps"`
	TrippedFuse         string              `json:"tripped_fuse,omitempty"`
	TrippedReason       string              `json:"tripped_reason,omitempty"`
}

// BuildInput supplies the recorded runs and launcher metadata needed to construct a RunReceipt.
type BuildInput struct {
	RunID          string
	Agent          string
	Duration       time.Duration
	ExitCode       int
	BudgetLimitUSD float64
	RehearsalMode  bool
	Runs           []protocol.RunSummary
	MCPDiet        *mcpguard.DietStats
	MCPLockStatus  string
}

// Build aggregates a root run and any correlated child subagent runs into one RunReceipt.
func Build(in BuildInput) RunReceipt {
	r := RunReceipt{
		RunID:          in.RunID,
		Agent:          in.Agent,
		Status:         "completed",
		DurationMs:     in.Duration.Milliseconds(),
		ExitCode:       in.ExitCode,
		BudgetLimitUSD: in.BudgetLimitUSD,
		RehearsalMode:  in.RehearsalMode,
		MCPDiet:        in.MCPDiet,
		MCPLockStatus:  in.MCPLockStatus,
		Coverage:       "Routed OpenAI/Anthropic/Gemini + HTTP MCP",
		CoverageGaps:   "Local shell commands, direct DB/SDK calls, and Git outside proxy coverage",
	}

	modelSet := make(map[string]struct{})
	subagentSpend := make(map[string]float64)

	hasParent := false
	for _, run := range in.Runs {
		if run.ParentRunID == "" || run.RunID == in.RunID {
			hasParent = true
			break
		}
	}

	for _, run := range in.Runs {
		isChild := run.ParentRunID != "" && run.RunID != in.RunID
		if run.Model != "" && !strings.HasPrefix(run.Model, "mcp") {
			modelSet[run.Model] = struct{}{}
		}
		r.Turns += run.Turns
		r.UncachedInputTokens += run.UncachedInputTokens
		r.CacheCreationTokens += run.CacheCreationTokens
		r.CacheReadTokens += run.CacheReadTokens
		r.OutputTokens += run.OutputTokens

		if !isChild {
			r.SpentUSD += run.SpentUSD
			for k, v := range run.SubagentSpendUSD {
				subagentSpend[k] += v
			}
		} else {
			if !hasParent {
				r.SpentUSD += run.SpentUSD
			}
			label := run.Agent
			if label == "" || label == "unnamed-agent" {
				label = run.RunID
			}
			if _, exists := subagentSpend[label]; !exists && run.SpentUSD > 0 {
				subagentSpend[label] = run.SpentUSD
			}
		}

		if run.Status == "tripped" {
			r.Status = "tripped"
			if r.TrippedFuse == "" {
				r.TrippedFuse = run.TrippedFuse
				r.TrippedReason = run.TrippedReason
			}
		} else if run.Status == "hold" && r.Status != "tripped" {
			r.Status = "hold"
		}

		for _, ev := range run.Events {
			if ev.Model != "" && !strings.HasPrefix(ev.Model, "mcp") {
				modelSet[ev.Model] = struct{}{}
			}
			switch ev.Kind {
			case "dlp_redacted":
				r.ToolsBlocked++
				r.ToolActions = append(r.ToolActions, ToolActionSummary{
					Tool:   "dlp_egress",
					Status: "blocked",
					Rule:   ev.Rule,
					Detail: ev.Message,
				})
			case "fuse_trip":
				r.ToolsBlocked++
				tool := ev.ToolName
				if tool == "" {
					tool = ev.Fuse
				}
				r.ToolActions = append(r.ToolActions, ToolActionSummary{
					Tool:   tool,
					Status: "denied",
					Rule:   ev.Rule,
					Args:   ev.ToolArgs,
					Detail: ev.Message,
				})
			case "approval_requested":
				r.ToolsHeld++
			case "tool_call", "mcp_tool_call":
				switch ev.Status {
				case "rehearsed":
					r.ToolsRehearsed++
					r.ToolActions = append(r.ToolActions, ToolActionSummary{
						Tool:    ev.ToolName,
						Status:  "rehearsed",
						Args:    ev.ToolArgs,
						Detail:  ev.Message,
						IsWrite: true,
					})
				case "mcp_error":
					r.MCPErrors++
					r.ToolActions = append(r.ToolActions, ToolActionSummary{
						Tool:   ev.ToolName,
						Status: "mcp_error",
						Args:   ev.ToolArgs,
						Detail: ev.Message,
					})
				default:
					if strings.HasPrefix(ev.Status, "http_") {
						r.MCPErrors++
						r.ToolActions = append(r.ToolActions, ToolActionSummary{
							Tool:   ev.ToolName,
							Status: ev.Status,
							Args:   ev.ToolArgs,
							Detail: ev.Message,
						})
					} else if ev.ToolName != "" {
						r.ToolsAllowed++
						r.ToolActions = append(r.ToolActions, ToolActionSummary{
							Tool:   ev.ToolName,
							Status: "ok",
							Args:   ev.ToolArgs,
							Detail: ev.Message,
						})
					}
				}
			}
		}
	}

	r.SpentUSD = math.Round(r.SpentUSD*1_000_000) / 1_000_000
	if len(subagentSpend) > 0 {
		r.SubagentSpendUSD = subagentSpend
	}
	for m := range modelSet {
		r.Models = append(r.Models, m)
	}
	sort.Strings(r.Models)

	totalIn := r.UncachedInputTokens + r.CacheCreationTokens + r.CacheReadTokens
	if totalIn > 0 && r.CacheReadTokens > 0 {
		r.CacheHitRatePct = math.Round((float64(r.CacheReadTokens)/float64(totalIn))*1000) / 10
	}

	if in.ExitCode != 0 && r.Status == "completed" {
		r.Status = fmt.Sprintf("exit_%d", in.ExitCode)
	}
	return r
}

// FormatTerminal renders a crisp, scannable run receipt for developer terminals.
func FormatTerminal(r RunReceipt) string {
	var b strings.Builder
	b.WriteString("\n── Fusebox Run Receipt ─────────────────────────────────────────\n")
	dur := fmt.Sprintf("%.1fs", float64(r.DurationMs)/1000.0)
	if r.DurationMs < 1000 {
		dur = fmt.Sprintf("%dms", r.DurationMs)
	}
	status := strings.ToUpper(r.Status)
	if r.RehearsalMode {
		status += " (REHEARSAL)"
	}
	fmt.Fprintf(&b, "Run ID      %s  ·  Status: %s  ·  Duration: %s\n", r.RunID, status, dur)

	modelStr := "none observed"
	if len(r.Models) > 0 {
		modelStr = strings.Join(r.Models, ", ")
	}
	fmt.Fprintf(&b, "Model Cost  $%.4f (%s)\n", r.SpentUSD, modelStr)

	if r.UncachedInputTokens > 0 || r.CacheCreationTokens > 0 || r.CacheReadTokens > 0 || r.OutputTokens > 0 {
		cacheNote := ""
		if r.CacheReadTokens > 0 {
			cacheNote = fmt.Sprintf(" (%.1f%% hit)", r.CacheHitRatePct)
		}
		fmt.Fprintf(&b, "Tokens      %d uncached · %d cache write · %d cache read%s · %d output\n",
			r.UncachedInputTokens, r.CacheCreationTokens, r.CacheReadTokens, cacheNote, r.OutputTokens)
	}

	if r.BudgetLimitUSD > 0 {
		pct := (r.SpentUSD / r.BudgetLimitUSD) * 100
		fmt.Fprintf(&b, "Budget      $%.4f / $%.2f (%.1f%%)  ·  %d turns\n", r.SpentUSD, r.BudgetLimitUSD, pct, r.Turns)
	} else {
		fmt.Fprintf(&b, "Activity    %d turns\n", r.Turns)
	}

	if len(r.SubagentSpendUSD) > 0 {
		keys := make([]string, 0, len(r.SubagentSpendUSD))
		for k := range r.SubagentSpendUSD {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s ($%.4f)", k, r.SubagentSpendUSD[k]))
		}
		fmt.Fprintf(&b, "Subagents   %s\n", strings.Join(parts, " · "))
	}

	fmt.Fprintf(&b, "Tools/MCP   %d ok · %d rehearsed · %d held · %d blocked · %d MCP isError\n",
		r.ToolsAllowed, r.ToolsRehearsed, r.ToolsHeld, r.ToolsBlocked, r.MCPErrors)

	for _, act := range r.ToolActions {
		if act.Status == "ok" {
			continue
		}
		line := fmt.Sprintf("  - [%s] %s", strings.ToUpper(act.Status), act.Tool)
		if act.Args != "" && len(act.Args) <= 96 {
			line += " " + act.Args
		}
		if act.Detail != "" {
			line += " — " + act.Detail
		}
		b.WriteString(line + "\n")
	}

	if r.MCPDiet != nil && r.MCPDiet.OriginalTools > 0 {
		lockNote := ""
		if r.MCPLockStatus != "" {
			lockNote = " · lock: " + r.MCPLockStatus
		}
		fmt.Fprintf(&b, "MCP Diet    %d -> %d tools (saved ~%d ctx tokens/turn)%s\n",
			r.MCPDiet.OriginalTools, r.MCPDiet.AllowedTools, r.MCPDiet.EstTokensSaved, lockNote)
	} else if r.MCPLockStatus != "" {
		fmt.Fprintf(&b, "MCP Lock    %s\n", r.MCPLockStatus)
	}

	if r.TrippedReason != "" {
		fmt.Fprintf(&b, "Stopped By  %s — %s\n", r.TrippedFuse, r.TrippedReason)
	}

	fmt.Fprintf(&b, "Coverage    %s\n", r.Coverage)
	fmt.Fprintf(&b, "Not Seen    %s\n", r.CoverageGaps)
	b.WriteString("────────────────────────────────────────────────────────────────\n")
	return b.String()
}

// FormatMarkdown renders a concise Markdown summary suitable for GitHub Actions ($GITHUB_STEP_SUMMARY) or PR comments.
func FormatMarkdown(r RunReceipt) string {
	var b strings.Builder
	b.WriteString("### Fusebox Run Receipt\n\n")
	models := "none"
	if len(r.Models) > 0 {
		models = strings.Join(r.Models, ", ")
	}
	budgetStr := fmt.Sprintf("$%.4f", r.SpentUSD)
	if r.BudgetLimitUSD > 0 {
		budgetStr = fmt.Sprintf("$%.4f / $%.2f", r.SpentUSD, r.BudgetLimitUSD)
	}
	b.WriteString("| Field | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| **Run ID** | `%s` (%s) |\n", r.RunID, strings.ToUpper(r.Status))
	fmt.Fprintf(&b, "| **Model Cost** | %s (`%s`) |\n", budgetStr, models)
	fmt.Fprintf(&b, "| **Tokens** | %d uncached · %d cache write · %d cache read (%.1f%% hit) · %d output |\n",
		r.UncachedInputTokens, r.CacheCreationTokens, r.CacheReadTokens, r.CacheHitRatePct, r.OutputTokens)
	fmt.Fprintf(&b, "| **Tools & MCP** | %d ok · %d rehearsed · %d held · %d blocked · %d MCP errors |\n",
		r.ToolsAllowed, r.ToolsRehearsed, r.ToolsHeld, r.ToolsBlocked, r.MCPErrors)
	if r.MCPDiet != nil && r.MCPDiet.OriginalTools > 0 {
		fmt.Fprintf(&b, "| **MCP Diet** | %d → %d tools (~%d tokens saved/turn) |\n",
			r.MCPDiet.OriginalTools, r.MCPDiet.AllowedTools, r.MCPDiet.EstTokensSaved)
	}
	fmt.Fprintf(&b, "| **Coverage** | %s _(Outside coverage: %s)_ |\n", r.Coverage, r.CoverageGaps)

	if len(r.ToolActions) > 0 {
		hasNotable := false
		for _, act := range r.ToolActions {
			if act.Status != "ok" {
				if !hasNotable {
					b.WriteString("\n**Notable Actions**\n")
					hasNotable = true
				}
				fmt.Fprintf(&b, "- **%s** `%s`: %s\n", strings.ToUpper(act.Status), act.Tool, act.Detail)
			}
		}
	}
	return b.String()
}

// FormatJSON marshals a RunReceipt as indented JSON.
func FormatJSON(r RunReceipt) ([]byte, error) {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}
