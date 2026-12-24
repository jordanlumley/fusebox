package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jordanlumley/fusebox/internal/proxy"
	"github.com/jordanlumley/fusebox/pkg/chaos"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

type demoConfig struct {
	CloudURL        string
	APIKey          string
	ApprovalTimeout time.Duration
	SkipApproval    bool
	Out             io.Writer
	SyncWait        time.Duration
}

type demoStepResult struct {
	Name   string
	RunID  string
	Status string // "passed" | "skipped" | "timeout" | "failed"
	Detail string
}

type demoResult struct {
	DLP      demoStepResult
	Approval demoStepResult
	Loop     demoStepResult
}

func runDemoCommand(args []string) int {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	cloudURL := fs.String("cloud", envOrDefault("CLOUD_URL", "https://app.usefusebox.dev"), "Fusebox Cloud control plane URL")
	apiKey := fs.String("api-key", envOrDefault("FUSEBOX_API_KEY", ""), "Fusebox Cloud API key (Bearer token)")
	approvalTimeout := fs.Duration("approval-timeout", 120*time.Second, "Maximum time to wait for operator approval decision")
	skipApproval := fs.Bool("skip-approval", false, "Skip the interactive human-in-the-loop approval check")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	_, err := runDemo(ctx, demoConfig{
		CloudURL:        *cloudURL,
		APIKey:          *apiKey,
		ApprovalTimeout: *approvalTimeout,
		SkipApproval:    *skipApproval,
		Out:             os.Stdout,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fusebox-proxy demo failed: %v\n", err)
		return 1
	}
	return 0
}

func runDemo(ctx context.Context, cfg demoConfig) (demoResult, error) {
	if cfg.Out == nil {
		cfg.Out = os.Stdout
	}
	if cfg.ApprovalTimeout <= 0 {
		cfg.ApprovalTimeout = 120 * time.Second
	}
	if cfg.SyncWait <= 0 {
		cfg.SyncWait = 300 * time.Millisecond
	}
	cloudURL := strings.TrimRight(strings.TrimSpace(cfg.CloudURL), "/")
	apiKey := strings.TrimSpace(cfg.APIKey)

	if cloudURL != "" {
		if err := preflightDemoCloudAuth(ctx, cloudURL, apiKey); err != nil {
			return demoResult{}, err
		}
	}

	// 1. Start ephemeral in-process mock LLM upstream on 127.0.0.1:0
	mockLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return demoResult{}, fmt.Errorf("listen mock upstream: %w", err)
	}
	mockSrv := &http.Server{
		Handler:           chaos.NewMockUpstreamHandler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() { _ = mockSrv.Serve(mockLn) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = mockSrv.Shutdown(shutCtx)
	}()
	mockURL := "http://" + mockLn.Addr().String()

	// 2. Start ephemeral in-process fusebox-proxy on 127.0.0.1:0
	p, err := proxy.New(proxy.Config{
		UpstreamURL:     mockURL,
		CloudURL:        cloudURL,
		APIKey:          strings.TrimSpace(cfg.APIKey),
		ApprovalTimeout: cfg.ApprovalTimeout,
		SyncEvents:      true,
		Policy:          policy.DefaultPolicy(),
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		return demoResult{}, fmt.Errorf("init ephemeral proxy: %w", err)
	}
	defer p.Close()

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return demoResult{}, fmt.Errorf("listen ephemeral proxy: %w", err)
	}
	proxySrv := &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() { _ = proxySrv.Serve(proxyLn) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = proxySrv.Shutdown(shutCtx)
	}()
	proxyURL := "http://" + proxyLn.Addr().String()

	if cloudURL != "" {
		p.StartSync(ctx)
		select {
		case <-ctx.Done():
			return demoResult{}, ctx.Err()
		case <-time.After(cfg.SyncWait):
		}
	}

	fmt.Fprintf(cfg.Out, "\nFusebox Interactive Demo (ephemeral proxy %s -> zero LLM API spend)\n", proxyURL)
	if cloudURL != "" {
		fmt.Fprintf(cfg.Out, "Control Plane: %s\n", cloudURL)
	}
	fmt.Fprintln(cfg.Out, "────────────────────────────────────────────────────────────────────")

	client := &http.Client{Timeout: cfg.ApprovalTimeout + 15*time.Second}
	var res demoResult

	// Step [1/3]: Secret DLP Egress
	dlpRunID := "demo-dlp-" + demoRandHex(3)
	res.DLP = runDemoDLPStep(ctx, client, proxyURL, cloudURL, dlpRunID, cfg.Out)

	// Step [2/3]: Live Human-in-the-Loop Approval Hold
	aprRunID := "demo-approval-" + demoRandHex(3)
	if cfg.SkipApproval {
		res.Approval = demoStepResult{
			Name:   "Approval Hold",
			RunID:  aprRunID,
			Status: "skipped",
			Detail: "skipped (--skip-approval)",
		}
		fmt.Fprintln(cfg.Out, "⊘ [2/3] Approval Hold skipped (--skip-approval)")
	} else {
		res.Approval = runDemoApprovalStep(ctx, client, proxyURL, cloudURL, aprRunID, cfg.ApprovalTimeout, cfg.Out)
	}

	// Step [3/3]: Runaway Loop Circuit Breaker
	loopRunID := "demo-loop-" + demoRandHex(3)
	res.Loop = runDemoLoopStep(ctx, client, proxyURL, cloudURL, loopRunID, cfg.Out)

	// Summary
	fmt.Fprintln(cfg.Out, "────────────────────────────────────────────────────────────────────")
	fmt.Fprintln(cfg.Out, "Demo Summary:")
	fmt.Fprintf(cfg.Out, "  [1/3] Secret DLP Egress: %s (%s)\n", strings.ToUpper(res.DLP.Status), res.DLP.Detail)
	fmt.Fprintf(cfg.Out, "  [2/3] Approval Hold:     %s (%s)\n", strings.ToUpper(res.Approval.Status), res.Approval.Detail)
	fmt.Fprintf(cfg.Out, "  [3/3] Runaway Loop:      %s (%s)\n", strings.ToUpper(res.Loop.Status), res.Loop.Detail)
	fmt.Fprintln(cfg.Out, "")
	fmt.Fprintln(cfg.Out, "Ready for real traffic?")
	fmt.Fprintln(cfg.Out, "  Wrap a single agent run with a cap & Run Receipt:")
	fmt.Fprintln(cfg.Out, "    fusebox-proxy run --budget 2.00 --rehearse -- <command>")
	if cloudURL != "" {
		fmt.Fprintln(cfg.Out, "  Or run a persistent proxy synced with Fusebox Cloud:")
		fmt.Fprintf(cfg.Out, "    fusebox-proxy --port 4100 --upstream https://api.openai.com --cloud %s --api-key $FUSEBOX_API_KEY\n\n", cloudURL)
	} else {
		fmt.Fprintln(cfg.Out, "  Or run a persistent local proxy:")
		fmt.Fprintln(cfg.Out, "    fusebox-proxy --port 4100 --upstream https://api.openai.com")
		fmt.Fprintln(cfg.Out, "")
	}

	if res.DLP.Status == "failed" || res.Approval.Status == "failed" || res.Loop.Status == "failed" {
		return res, fmt.Errorf("one or more demo checks failed")
	}
	return res, nil
}

func preflightDemoCloudAuth(ctx context.Context, cloudURL, apiKey string) error {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, cloudURL+"/api/v1/internal/policy", nil)
	if err != nil {
		return fmt.Errorf("invalid cloud URL %q: %w", cloudURL, err)
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("cannot reach Fusebox Cloud at %s: %w", cloudURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("fusebox cloud authentication failed (HTTP %d): check --api-key / FUSEBOX_API_KEY (%s)", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("fusebox cloud pre-flight check failed (HTTP %d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func runDemoDLPStep(ctx context.Context, client *http.Client, proxyURL, cloudURL, runID string, out io.Writer) demoStepResult {
	start := time.Now()
	payload := `{"model":"gpt-4o-mini","messages":[{"role":"user","content":"Debug stripe key sk_live_test1234567890abcd"}]}`
	status, body, _, err := doDemoChat(ctx, client, proxyURL, runID, "demo-dlp-check@v1", []byte(payload))
	elapsedMs := time.Since(start).Milliseconds()
	if err != nil {
		fmt.Fprintf(out, "✗ [1/3] Secret DLP Egress failed: %v\n", err)
		return demoStepResult{Name: "Secret DLP Egress", RunID: runID, Status: "failed", Detail: err.Error()}
	}
	code, rule, _ := parseDemoError(body)
	if status == http.StatusForbidden && (code == protocol.ErrCodePolicyDenied || rule == "dlp-secret-egress") {
		detail := fmt.Sprintf("HTTP %d %s/%s in %dms", status, code, rule, elapsedMs)
		fmt.Fprintf(out, "✓ [1/3] Secret DLP Egress blocked (%s)\n", detail)
		if cloudURL != "" {
			fmt.Fprintf(out, "  Inspect: %s/systems/%s\n", cloudURL, runID)
		}
		return demoStepResult{Name: "Secret DLP Egress", RunID: runID, Status: "passed", Detail: detail}
	}
	detail := fmt.Sprintf("unexpected HTTP %d (%s)", status, strings.TrimSpace(string(body)))
	fmt.Fprintf(out, "✗ [1/3] Secret DLP Egress unexpected result: %s\n", detail)
	return demoStepResult{Name: "Secret DLP Egress", RunID: runID, Status: "failed", Detail: detail}
}

func runDemoApprovalStep(ctx context.Context, client *http.Client, proxyURL, cloudURL, runID string, timeout time.Duration, out io.Writer) demoStepResult {
	targetLink := "/approvals"
	if cloudURL != "" {
		targetLink = cloudURL + "/approvals"
	}
	fmt.Fprintln(out, "⏸ [2/3] Approval Hold active — agent paused mid-flight on issue_refund($1,250)")
	fmt.Fprintf(out, "  Open %s (or your Quickstart tab) and click Approve or Deny to unblock this terminal...\n", targetLink)

	start := time.Now()
	reqCtx, cancel := context.WithTimeout(ctx, timeout+5*time.Second)
	defer cancel()

	payload := `{"model":"gpt-4o","messages":[{"role":"user","content":"Please process rogue_refund for order ORD-8821 ($1,250)"}]}`
	status, body, hdr, err := doDemoChat(reqCtx, client, proxyURL, runID, "demo-approval-check@v1", []byte(payload))
	elapsed := time.Since(start).Seconds()
	if err != nil {
		detail := fmt.Sprintf("timed out after %.1fs (%v)", elapsed, err)
		fmt.Fprintf(out, "⏱ [2/3] Approval Hold timed out after %.1fs — continuing to Step 3\n", elapsed)
		return demoStepResult{Name: "Approval Hold", RunID: runID, Status: "timeout", Detail: detail}
	}

	if status == http.StatusOK {
		editedNote := ""
		if strings.EqualFold(hdr.Get(protocol.HeaderArgsEdited), "true") {
			editedNote = " [edited args applied]"
		}
		detail := fmt.Sprintf("Operator APPROVED%s (resumed in %.1fs)", editedNote, elapsed)
		fmt.Fprintf(out, "✓ [2/3] Unblocked: %s\n", detail)
		if cloudURL != "" {
			fmt.Fprintf(out, "  Inspect: %s/systems/%s\n", cloudURL, runID)
		}
		return demoStepResult{Name: "Approval Hold", RunID: runID, Status: "passed", Detail: detail}
	}

	if status == http.StatusForbidden || status == http.StatusLocked {
		_, _, msg := parseDemoError(body)
		if strings.Contains(strings.ToLower(msg), "timed out") {
			detail := fmt.Sprintf("timed out after %.1fs", elapsed)
			fmt.Fprintf(out, "⏱ [2/3] Approval Hold timed out after %.1fs — continuing to Step 3\n", elapsed)
			return demoStepResult{Name: "Approval Hold", RunID: runID, Status: "timeout", Detail: detail}
		}
		detail := fmt.Sprintf("Operator DENIED / KILLED (halted in %.1fs)", elapsed)
		fmt.Fprintf(out, "✓ [2/3] Unblocked: %s\n", detail)
		if cloudURL != "" {
			fmt.Fprintf(out, "  Inspect: %s/systems/%s\n", cloudURL, runID)
		}
		return demoStepResult{Name: "Approval Hold", RunID: runID, Status: "passed", Detail: detail}
	}

	detail := fmt.Sprintf("unexpected HTTP %d (%s)", status, strings.TrimSpace(string(body)))
	fmt.Fprintf(out, "✗ [2/3] Approval Hold unexpected result: %s\n", detail)
	return demoStepResult{Name: "Approval Hold", RunID: runID, Status: "failed", Detail: detail}
}

func runDemoLoopStep(ctx context.Context, client *http.Client, proxyURL, cloudURL, runID string, out io.Writer) demoStepResult {
	messages := []map[string]any{
		{"role": "user", "content": "Investigate stuck order ORD-ERR by calling search_orders."},
	}
	for turn := 1; turn <= 4; turn++ {
		rawReq, _ := json.Marshal(map[string]any{
			"model":    "claude-sonnet-4",
			"messages": messages,
		})
		status, body, _, err := doDemoChat(ctx, client, proxyURL, runID, "demo-loop-check@v1", rawReq)
		if err != nil {
			fmt.Fprintf(out, "✗ [3/3] Runaway Loop failed on turn %d: %v\n", turn, err)
			return demoStepResult{Name: "Runaway Loop", RunID: runID, Status: "failed", Detail: err.Error()}
		}

		if status == http.StatusTooManyRequests || status == http.StatusForbidden {
			code, _, _ := parseDemoError(body)
			if code == protocol.ErrCodeLoopTripped || status == http.StatusTooManyRequests {
				detail := fmt.Sprintf("tripped on turn %d (loop_detector)", turn)
				fmt.Fprintf(out, "✓ [3/3] Runaway Loop %s\n", detail)
				if cloudURL != "" {
					fmt.Fprintf(out, "  Inspect: %s/systems/%s\n", cloudURL, runID)
				}
				return demoStepResult{Name: "Runaway Loop", RunID: runID, Status: "passed", Detail: detail}
			}
		}

		// Accumulate real assistant tool_calls + tool error response into conversation history
		var respParsed struct {
			Choices []struct {
				Message struct {
					Role      string `json:"role"`
					ToolCalls []any  `json:"tool_calls"`
				} `json:"message"`
			} `json:"choices"`
		}
		_ = json.Unmarshal(body, &respParsed)
		assistantMsg := map[string]any{
			"role":    "assistant",
			"content": nil,
		}
		if len(respParsed.Choices) > 0 && len(respParsed.Choices[0].Message.ToolCalls) > 0 {
			assistantMsg["tool_calls"] = respParsed.Choices[0].Message.ToolCalls
		} else {
			assistantMsg["content"] = "Retrying search_orders(ORD-ERR)"
		}
		messages = append(messages,
			assistantMsg,
			map[string]any{"role": "tool", "content": `{"error":"503 upstream timeout, retry"}`},
		)
	}

	detail := "did not trip within 4 turns"
	fmt.Fprintf(out, "✗ [3/3] Runaway Loop %s\n", detail)
	return demoStepResult{Name: "Runaway Loop", RunID: runID, Status: "failed", Detail: detail}
}

func doDemoChat(ctx context.Context, client *http.Client, proxyURL, runID, agent string, payload []byte) (int, []byte, http.Header, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, proxyURL+"/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.HeaderRunID, runID)
	req.Header.Set(protocol.HeaderTenant, "demo")
	req.Header.Set(protocol.HeaderAgent, agent)
	req.Header.Set(protocol.HeaderEnv, "demo")

	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, resp.Header, err
	}
	return resp.StatusCode, body, resp.Header, nil
}

func parseDemoError(body []byte) (code, rule, msg string) {
	var env protocol.ErrorEnvelope
	_ = json.Unmarshal(body, &env)
	if env.Error == nil {
		return "", "", ""
	}
	return env.Error.Code, env.Error.Rule, env.Error.Message
}

func demoRandHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
