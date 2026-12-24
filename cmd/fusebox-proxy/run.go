package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jordanlumley/fusebox/internal/proxy"
	"github.com/jordanlumley/fusebox/pkg/obs"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/protocol"
	"github.com/jordanlumley/fusebox/pkg/receipt"
)

type runConfig struct {
	Command           []string
	BudgetUSD         float64
	PolicyFile        string
	PolicyExplicit    bool
	Agent             string
	OpenAIUpstream    string
	AnthropicUpstream string
	GeminiUpstream    string
	MCPUpstream       string
	Rehearse          bool
	RehearseAllow     []string
	MCPAllow          []string
	MCPLock           string
	MCPLockUpdate     bool
	ReceiptJSONPath   string
	GitHubSummary     bool
	GitHubSummaryPath string
	Stdout            io.Writer
	Stderr            io.Writer
	ReceiptOut        io.Writer
}

func runWrapCommand(args []string) int {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	budgetUSD := fs.Float64("budget", 0, "Override max_usd_per_run budget cap in USD (e.g. 2.00)")
	policyFile := fs.String("policy", envOrDefault("POLICY_FILE", "fusebox.yaml"), "Optional path to fusebox.yaml policy file")
	agent := fs.String("agent", "", "Agent label for receipts and policy scoping (defaults to command name)")
	openaiUp := fs.String("openai-upstream", envOrDefault("OPENAI_UPSTREAM_URL", "https://api.openai.com"), "Upstream OpenAI base URL")
	anthropicUp := fs.String("anthropic-upstream", envOrDefault("ANTHROPIC_UPSTREAM_URL", "https://api.anthropic.com"), "Upstream Anthropic base URL")
	geminiUp := fs.String("gemini-upstream", envOrDefault("GEMINI_UPSTREAM_URL", "https://generativelanguage.googleapis.com"), "Upstream Google Gemini base URL")
	mcpUp := fs.String("mcp-upstream", envOrDefault("MCP_UPSTREAM_URL", ""), "Optional upstream Streamable HTTP MCP server URL")
	rehearse := fs.Bool("rehearse", false, "Disable external MCP writes and return structured rehearsal responses")
	rehearseAllow := fs.String("rehearse-allow", "", "Comma-separated read-only MCP tool glob patterns still dispatched in --rehearse mode")
	mcpAllow := fs.String("mcp-allow", "", "Comma-separated MCP tools/list allowlist glob patterns to cut context bloat")
	mcpLock := fs.String("mcp-lock", "", "Optional fusebox.lock SHA-256 MCP tool schema lockfile path")
	mcpLockUpdate := fs.Bool("mcp-lock-update", false, "Write or update --mcp-lock from live tools/list definitions")
	receiptJSON := fs.String("receipt-json", "", "Optional path to write the machine-readable JSON Run Receipt")
	ghSummary := fs.Bool("github-summary", false, "Append Markdown Run Receipt to $GITHUB_STEP_SUMMARY")

	if err := fs.Parse(args); err != nil {
		return 2
	}
	cmdArgs := fs.Args()
	if len(cmdArgs) == 0 {
		fmt.Fprintln(os.Stderr, "usage: fusebox-proxy run [flags] -- <command> [args...]")
		return 2
	}

	policyExplicit := strings.TrimSpace(os.Getenv("POLICY_FILE")) != ""
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "policy" {
			policyExplicit = true
		}
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	_, exitCode, err := executeRunWrap(ctx, runConfig{
		Command:           cmdArgs,
		BudgetUSD:         *budgetUSD,
		PolicyFile:        *policyFile,
		PolicyExplicit:    policyExplicit,
		Agent:             *agent,
		OpenAIUpstream:    *openaiUp,
		AnthropicUpstream: *anthropicUp,
		GeminiUpstream:    *geminiUp,
		MCPUpstream:       *mcpUp,
		Rehearse:          *rehearse,
		RehearseAllow:     splitCSVPatterns(*rehearseAllow),
		MCPAllow:          splitCSVPatterns(*mcpAllow),
		MCPLock:           *mcpLock,
		MCPLockUpdate:     *mcpLockUpdate,
		ReceiptJSONPath:   *receiptJSON,
		GitHubSummary:     *ghSummary,
		GitHubSummaryPath: os.Getenv("GITHUB_STEP_SUMMARY"),
		Stdout:            os.Stdout,
		Stderr:            os.Stderr,
		ReceiptOut:        os.Stderr,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fusebox-proxy run failed: %v\n", err)
		if exitCode == 0 {
			return 1
		}
	}
	return exitCode
}

func splitCSVPatterns(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func randomRunHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func executeRunWrap(ctx context.Context, cfg runConfig) (receipt.RunReceipt, int, error) {
	if len(cfg.Command) == 0 {
		return receipt.RunReceipt{}, 2, errors.New("missing command to execute")
	}
	if cfg.Stdout == nil {
		cfg.Stdout = io.Discard
	}
	if cfg.Stderr == nil {
		cfg.Stderr = io.Discard
	}
	if cfg.ReceiptOut == nil {
		cfg.ReceiptOut = cfg.Stderr
	}

	pol := policy.DefaultPolicy()
	if strings.TrimSpace(cfg.PolicyFile) != "" {
		loaded, err := policy.LoadFile(cfg.PolicyFile)
		if err == nil {
			pol = loaded
		} else if !cfg.PolicyExplicit && errors.Is(err, os.ErrNotExist) {
			// Fall back cleanly to built-in default policy when default fusebox.yaml is absent.
		} else {
			return receipt.RunReceipt{}, 1, fmt.Errorf("load policy %s: %w", cfg.PolicyFile, err)
		}
	}
	if cfg.BudgetUSD > 0 {
		pol.Limits.MaxUSDPerRun = cfg.BudgetUSD
	}

	agentName := strings.TrimSpace(cfg.Agent)
	if agentName == "" {
		agentName = filepath.Base(cfg.Command[0])
	}
	runID := "run-" + randomRunHex(4)

	// Quiet logger so child command output stays clean; receipt prints on exit.
	quietLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	p, err := proxy.New(proxy.Config{
		UpstreamURL:          cfg.OpenAIUpstream,
		OpenAIUpstreamURL:    cfg.OpenAIUpstream,
		AnthropicUpstreamURL: cfg.AnthropicUpstream,
		GeminiUpstreamURL:    cfg.GeminiUpstream,
		MCPUpstreamURL:       cfg.MCPUpstream,
		Policy:               pol,
		RehearsalMode:        cfg.Rehearse,
		RehearsalAllowTools:  cfg.RehearseAllow,
		MCPAllowTools:        cfg.MCPAllow,
		MCPLockFile:          cfg.MCPLock,
		MCPLockUpdate:        cfg.MCPLockUpdate,
		Logger:               quietLogger,
		Metrics:              obs.NewRegistry(),
	})
	if err != nil {
		return receipt.RunReceipt{}, 1, fmt.Errorf("init local proxy: %w", err)
	}
	defer p.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return receipt.RunReceipt{}, 1, fmt.Errorf("listen ephemeral proxy: %w", err)
	}
	srv := &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	proxyBase := "http://" + ln.Addr().String()
	start := time.Now()

	cmd := exec.CommandContext(ctx, cfg.Command[0], cfg.Command[1:]...)
	cmd.Stdout = cfg.Stdout
	cmd.Stderr = cfg.Stderr
	cmd.Stdin = os.Stdin
	cmd.Env = buildWrappedEnv(os.Environ(), proxyBase, runID, agentName)

	runErr := cmd.Run()
	elapsed := time.Since(start)
	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = 1
		}
	}

	// Collect all runs captured during this process invocation.
	allRuns := p.Engine().SnapshotRuns()
	var matchedRuns []protocol.RunSummary
	for _, r := range allRuns {
		if r.RunID == runID || r.ParentRunID == runID || len(allRuns) == 1 {
			matchedRuns = append(matchedRuns, r)
		}
	}
	if len(matchedRuns) == 0 {
		matchedRuns = allRuns
	}

	diet, lockStatus := p.MCPGuardSnapshot()
	rec := receipt.Build(receipt.BuildInput{
		RunID:          runID,
		Agent:          agentName,
		Duration:       elapsed,
		ExitCode:       exitCode,
		BudgetLimitUSD: pol.Limits.MaxUSDPerRun,
		RehearsalMode:  cfg.Rehearse,
		Runs:           matchedRuns,
		MCPDiet:        diet,
		MCPLockStatus:  lockStatus,
	})

	_, _ = io.WriteString(cfg.ReceiptOut, receipt.FormatTerminal(rec))

	if strings.TrimSpace(cfg.ReceiptJSONPath) != "" {
		if raw, err := receipt.FormatJSON(rec); err == nil {
			if writeErr := os.WriteFile(cfg.ReceiptJSONPath, raw, 0o600); writeErr != nil {
				return rec, exitCode, fmt.Errorf("write receipt json: %w", writeErr)
			}
		}
	}

	if cfg.GitHubSummary && strings.TrimSpace(cfg.GitHubSummaryPath) != "" {
		f, openErr := os.OpenFile(cfg.GitHubSummaryPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if openErr == nil {
			_, _ = io.WriteString(f, "\n"+receipt.FormatMarkdown(rec)+"\n")
			_ = f.Close()
		}
	}

	return rec, exitCode, nil
}

func buildWrappedEnv(baseEnv []string, proxyBase, runID, agent string) []string {
	overrides := map[string]string{
		"OPENAI_BASE_URL":    proxyBase + "/v1",
		"ANTHROPIC_BASE_URL": proxyBase,
		"GEMINI_BASE_URL":    proxyBase,
		"FUSEBOX_PROXY_URL":  proxyBase,
		"FUSEBOX_MCP_URL":    proxyBase + "/mcp",
		"FUSEBOX_RUN_ID":     runID,
		"FUSEBOX_AGENT":      agent,
	}

	existingCustom := ""
	out := make([]string, 0, len(baseEnv)+len(overrides)+1)
	for _, kv := range baseEnv {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			out = append(out, kv)
			continue
		}
		if k == "ANTHROPIC_CUSTOM_HEADERS" {
			existingCustom = v
			continue
		}
		if _, replaced := overrides[k]; replaced {
			continue
		}
		out = append(out, kv)
	}
	for k, v := range overrides {
		out = append(out, k+"="+v)
	}

	fbHeaders := fmt.Sprintf("X-Fusebox-Run-Id: %s\nX-Fusebox-Agent: %s", runID, agent)
	if strings.TrimSpace(existingCustom) != "" {
		fbHeaders = strings.TrimRight(existingCustom, "\n") + "\n" + fbHeaders
	}
	out = append(out, "ANTHROPIC_CUSTOM_HEADERS="+fbHeaders)
	return out
}
