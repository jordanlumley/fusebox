package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jordanlumley/fusebox/pkg/audit"
	"github.com/jordanlumley/fusebox/pkg/fuses"
	"github.com/jordanlumley/fusebox/pkg/obs"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/pricing"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

// Config configures the Fusebox Data Plane proxy.
type Config struct {
	UpstreamURL     string
	CloudURL        string
	APIKey          string // Optional Bearer key (proxy:ingest) sent to fusebox-cloud
	Policy          policy.Policy
	AuditFile       string
	ApprovalTimeout time.Duration
	HTTPClient      *http.Client
	Logger          *slog.Logger
	Metrics         *obs.Registry
	SyncEvents      bool // If true, sends cloud event updates synchronously (useful in deterministic tests)
}

// ApprovalRequest is registered with the Control Plane (or local broker) when a tool requires approval.
type ApprovalRequest struct {
	ID           string `json:"id"`
	RunID        string `json:"run_id"`
	Tenant       string `json:"tenant"`
	Agent        string `json:"agent"`
	RuleName     string `json:"rule_name"`
	ToolName     string `json:"tool_name"`
	OriginalArgs string `json:"original_args"`
	Reason       string `json:"reason"`
}

// ApprovalDecision is returned once an operator resolves a pending approval.
type ApprovalDecision struct {
	Decision   string `json:"decision"` // "approve" | "approve_edited" | "deny" | "kill_run" | "expired"
	EditedArgs string `json:"edited_args,omitempty"`
	DecidedBy  string `json:"decided_by,omitempty"`
	Note       string `json:"note,omitempty"`
}

// CloudEventPayload is posted by the proxy to Control Plane /api/v1/internal/events.
type CloudEventPayload struct {
	Run   fuses.RunSummary `json:"run"`
	Event *fuses.TraceEvent `json:"event,omitempty"`
}

// PolicySyncPayload mirrors GET /api/v1/internal/policy and policy-stream SSE updates.
type PolicySyncPayload struct {
	Type         string         `json:"type,omitempty"` // "policy" | "kill_switch" | "kill_run" | "reset_run"
	Version      int            `json:"version,omitempty"`
	Policy       *policy.Policy `json:"policy,omitempty"`
	GlobalKilled *bool          `json:"global_killed,omitempty"`
	RunID        string         `json:"run_id,omitempty"`
	Reason       string         `json:"reason,omitempty"`
}

type localApprovalEntry struct {
	req ApprovalRequest
	ch  chan ApprovalDecision
}

// Proxy is the zero-dependency Fusebox Data Plane HTTP server.
type Proxy struct {
	cfg         Config
	engine      *fuses.Engine
	logger      *slog.Logger
	metrics     *obs.Registry
	client      *http.Client
	cloudClient *http.Client
	mux         *http.ServeMux

	eventCh chan CloudEventPayload
	stopCh  chan struct{}
	once    sync.Once

	localMu        sync.Mutex
	localApprovals map[string]*localApprovalEntry
}

// New creates a new Fusebox Proxy instance.
func New(cfg Config) (*Proxy, error) {
	if cfg.UpstreamURL == "" {
		cfg.UpstreamURL = "http://127.0.0.1:4300"
	}
	cfg.UpstreamURL = strings.TrimRight(cfg.UpstreamURL, "/")
	cfg.CloudURL = strings.TrimRight(cfg.CloudURL, "/")
	if cfg.ApprovalTimeout <= 0 {
		cfg.ApprovalTimeout = 120 * time.Second
	}

	ledger, err := audit.NewLedger(cfg.AuditFile)
	if err != nil {
		return nil, err
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		tr := &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 128,
			IdleConnTimeout:     90 * time.Second,
		}
		httpClient = &http.Client{
			Transport: tr,
			Timeout:   90 * time.Second,
		}
	}

	cloudClient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 32,
			IdleConnTimeout:     90 * time.Second,
		},
		Timeout: cfg.ApprovalTimeout + 10*time.Second,
	}

	logger := cfg.Logger
	if logger == nil {
		logger = obs.NewLogger("fusebox-proxy", slog.LevelInfo)
	}
	metrics := cfg.Metrics
	if metrics == nil {
		metrics = obs.NewRegistry()
	}

	p := &Proxy{
		cfg:            cfg,
		engine:         fuses.NewEngine(cfg.Policy, ledger),
		logger:         logger,
		metrics:        metrics,
		client:         httpClient,
		cloudClient:    cloudClient,
		mux:            http.NewServeMux(),
		eventCh:        make(chan CloudEventPayload, 256),
		stopCh:         make(chan struct{}),
		localApprovals: make(map[string]*localApprovalEntry),
	}
	p.registerRoutes()

	if cfg.CloudURL != "" && !cfg.SyncEvents {
		go p.eventWorker()
	}

	return p, nil
}

// Engine exposes the underlying 3-fuse circuit-breaker engine.
func (p *Proxy) Engine() *fuses.Engine {
	return p.engine
}

// Close shuts down background workers.
func (p *Proxy) Close() {
	p.once.Do(func() {
		close(p.stopCh)
	})
}

// StartSync launches background policy & kill-switch SSE synchronization with fusebox-cloud.
func (p *Proxy) StartSync(ctx context.Context) {
	if p.cfg.CloudURL == "" {
		return
	}
	// Perform an initial synchronous pull so policy is immediately up to date.
	p.pullPolicyOnce(ctx)
	go p.policyStreamLoop(ctx)
}

// Metrics exposes the Prometheus registry for this proxy instance.
func (p *Proxy) Metrics() *obs.Registry {
	return p.metrics
}

func (p *Proxy) attachCloudAuth(req *http.Request) {
	if key := strings.TrimSpace(p.cfg.APIKey); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
}

func (p *Proxy) pullPolicyOnce(ctx context.Context) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.cfg.CloudURL+"/api/v1/internal/policy", nil)
	if err != nil {
		return
	}
	p.attachCloudAuth(req)
	resp, err := p.cloudClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var payload PolicySyncPayload
	if err := json.NewDecoder(resp.Body).Decode(&payload); err == nil {
		p.applySyncPayload(payload)
	}
}

func (p *Proxy) policyStreamLoop(ctx context.Context) {
	streamClient := &http.Client{Timeout: 0} // no timeout for long-lived SSE
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		default:
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.cfg.CloudURL+"/api/v1/internal/policy-stream", nil)
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		req.Header.Set("Accept", "text/event-stream")
		p.attachCloudAuth(req)
		resp, err := streamClient.Do(req)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-p.stopCh:
				return
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}

		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data:") {
				raw := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if raw == "" {
					continue
				}
				var payload PolicySyncPayload
				if err := json.Unmarshal([]byte(raw), &payload); err == nil {
					p.applySyncPayload(payload)
				}
			}
		}
		resp.Body.Close()

		select {
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func (p *Proxy) applySyncPayload(payload PolicySyncPayload) {
	switch payload.Type {
	case "kill_run":
		if payload.RunID != "" {
			p.engine.KillRun(payload.RunID, payload.Reason)
		}
	case "reset_run":
		if payload.RunID != "" {
			p.engine.ResetRun(payload.RunID)
		}
	case "kill_switch":
		if payload.GlobalKilled != nil {
			p.engine.SetGlobalKilled(*payload.GlobalKilled)
		}
	default:
		if payload.Policy != nil {
			p.engine.UpdatePolicy(*payload.Policy, payload.Version)
		}
		if payload.GlobalKilled != nil {
			p.engine.SetGlobalKilled(*payload.GlobalKilled)
		}
	}
}

func (p *Proxy) eventWorker() {
	for {
		select {
		case <-p.stopCh:
			return
		case ev := <-p.eventCh:
			p.postEventToCloud(ev)
		}
	}
}

func (p *Proxy) emitRunToCloud(runID string, ev *fuses.TraceEvent) {
	if p.cfg.CloudURL == "" {
		return
	}
	snap, ok := p.engine.GetRun(runID)
	if !ok {
		return
	}
	payload := CloudEventPayload{Run: snap, Event: ev}
	if p.cfg.SyncEvents {
		p.postEventToCloud(payload)
		return
	}
	select {
	case p.eventCh <- payload:
	default:
		// Non-blocking on hot path if channel is temporarily saturated.
	}
}

func (p *Proxy) postEventToCloud(payload CloudEventPayload) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.CloudURL+"/api/v1/internal/events", bytes.NewReader(raw))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	p.attachCloudAuth(req)
	resp, err := p.cloudClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

// ServeHTTP implements http.Handler.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, x-api-key, X-Fusebox-Run-Id, X-Fusebox-Tenant, X-Fusebox-Agent, X-Fusebox-Env")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	p.mux.ServeHTTP(w, r)
}

func (p *Proxy) registerRoutes() {
	p.mux.HandleFunc("GET /healthz", p.handleHealthz)
	p.mux.HandleFunc("GET /readyz", p.handleReadyz)
	p.mux.Handle("GET /metrics", p.metrics.Handler())
	p.mux.HandleFunc("POST /v1/chat/completions", p.handleOpenAIChat)
	p.mux.HandleFunc("POST /v1/messages", p.handleAnthropicMessages)
	p.mux.HandleFunc("POST /mcp", p.handleMCP)
}

func (p *Proxy) handleReadyz(w http.ResponseWriter, r *http.Request) {
	_, ver := p.engine.Policy()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ready",
		"service":        "fusebox-proxy",
		"policy_version": ver,
		"global_killed":  p.engine.IsGlobalKilled(),
	})
}

func (p *Proxy) handleHealthz(w http.ResponseWriter, r *http.Request) {
	_, ver := p.engine.Policy()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"service":        "fusebox-proxy",
		"policy_version": ver,
		"global_killed":  p.engine.IsGlobalKilled(),
		"upstream_url":   p.cfg.UpstreamURL,
	})
}

func extractHeaders(r *http.Request) (runID, tenant, agent, env string) {
	runID = strings.TrimSpace(r.Header.Get(protocol.HeaderRunID))
	if runID == "" {
		runID = "run-" + randomHex(6)
	}
	tenant = strings.TrimSpace(r.Header.Get(protocol.HeaderTenant))
	if tenant == "" {
		tenant = "default"
	}
	agent = strings.TrimSpace(r.Header.Get(protocol.HeaderAgent))
	if agent == "" {
		agent = "unnamed-agent"
	}
	env = strings.TrimSpace(r.Header.Get(protocol.HeaderEnv))
	return runID, tenant, agent, env
}

// -----------------------------------------------------------------------------
// OpenAI /v1/chat/completions
// -----------------------------------------------------------------------------

type openAIRequest struct {
	Model    string          `json:"model"`
	Stream   bool            `json:"stream"`
	Messages []openAIMessage `json:"messages"`
}

type openAIMessage struct {
	Role      string           `json:"role"`
	Content   any              `json:"content"`
	ToolCalls []openAIToolCall `json:"tool_calls"`
}

type openAIToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type openAIUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type openAIResponse struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index   int           `json:"index"`
		Message openAIMessage `json:"message"`
	} `json:"choices"`
	Usage *openAIUsage `json:"usage"`
}

func (p *Proxy) handleOpenAIChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, tenant, agent, env := extractHeaders(r)
	w.Header().Set("X-Fusebox-Run-Id", runID)

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "failed to read request body"}})
		return
	}

	var parsed openAIRequest
	_ = json.Unmarshal(rawBody, &parsed)

	// Extract conversation history tool calls so loop detector catches repeats across history too.
	var historyCalls []fuses.ToolCallInput
	for _, msg := range parsed.Messages {
		for _, tc := range msg.ToolCalls {
			if tc.Function.Name != "" {
				historyCalls = append(historyCalls, fuses.ToolCallInput{
					ID:       tc.ID,
					Name:     tc.Function.Name,
					ArgsJSON: tc.Function.Arguments,
				})
			}
		}
	}

	preDec, trip := p.engine.CheckPreRequest(fuses.PreRequestInput{
		RunID:            runID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            parsed.Model,
		RawBody:          string(rawBody),
		HistoryToolCalls: historyCalls,
	})
	if trip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, trip)
		return
	}

	forwardBody := rawBody
	effectiveModel := preDec.EffectiveModel
	if effectiveModel == "" {
		effectiveModel = parsed.Model
	}
	if preDec.Downgraded {
		if rewritten, ok := rewriteTopLevelModel(rawBody, effectiveModel); ok {
			forwardBody = rewritten
		}
		w.Header().Set("X-Fusebox-Downgraded-Model", effectiveModel)
	}

	upstreamResp, err := p.forwardUpstream(r.Context(), r, "/v1/chat/completions", forwardBody)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": map[string]any{
				"code":    "fusebox_upstream_error",
				"message": fmt.Sprintf("upstream request failed: %v", err),
			},
		})
		return
	}
	defer upstreamResp.Body.Close()

	// SSE Streaming Pass-Through Accounting
	if strings.Contains(strings.ToLower(upstreamResp.Header.Get("Content-Type")), "text/event-stream") {
		p.streamProviderPassthrough(w, upstreamResp, "openai", runID, tenant, agent, env, effectiveModel, len(forwardBody), start)
		return
	}

	respBytes, err := io.ReadAll(io.LimitReader(upstreamResp.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": map[string]any{"message": "failed to read upstream response"}})
		return
	}

	latencyMs := time.Since(start).Milliseconds()

	var respParsed openAIResponse
	_ = json.Unmarshal(respBytes, &respParsed)

	modelUsed := respParsed.Model
	if modelUsed == "" {
		modelUsed = effectiveModel
	}

	var promptTok, compTok int
	var costUSD float64
	if respParsed.Usage != nil && (respParsed.Usage.PromptTokens > 0 || respParsed.Usage.CompletionTokens > 0) {
		promptTok = respParsed.Usage.PromptTokens
		compTok = respParsed.Usage.CompletionTokens
		costUSD = pricing.EstimateCostUSD(modelUsed, promptTok, compTok)
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		promptTok, compTok, costUSD = pricing.EstimateFallback(modelUsed, len(forwardBody), len(respBytes))
	}

	// Collect tool calls from upstream response
	var firstToolName, firstToolArgs string
	for _, ch := range respParsed.Choices {
		if len(ch.Message.ToolCalls) > 0 {
			firstToolName = ch.Message.ToolCalls[0].Function.Name
			firstToolArgs = policy.CanonicalizeJSON(ch.Message.ToolCalls[0].Function.Arguments)
			break
		}
	}

	turnStatus := "ok"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:            runID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            modelUsed,
		PromptTokens:     promptTok,
		CompletionTokens: compTok,
		CostUSD:          costUSD,
		LatencyMs:        latencyMs,
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		Kind:             "llm_response",
		Status:           turnStatus,
		Message:          turnMsg,
	})

	// Pre-Execution Tool Call Interception (Loop + Blast Radius + Human Approval / Edit-and-Approve)
	editedBody := respBytes
	bodyModified := false

	for ci, choice := range respParsed.Choices {
		for ti, tc := range choice.Message.ToolCalls {
			if tc.Function.Name == "" {
				continue
			}
			tDec, tTrip := p.engine.CheckToolCall(runID, tenant, agent, tc.ID, tc.Function.Name, tc.Function.Arguments)
			if tTrip != nil {
				p.emitRunToCloud(runID, nil)
				writeTripError(w, tTrip)
				return
			}
			if tDec.Action == "require_approval" {
				// Push the hold state immediately so the Control Plane UI shows the run in HOLD.
				p.emitRunToCloud(runID, nil)

				ruleName := ""
				reason := "Requires operator approval"
				if tDec.Rule != nil {
					ruleName = tDec.Rule.Name
					reason = tDec.Rule.Reason
				}

				approvalDec, err := p.requestAndWaitApproval(r.Context(), ApprovalRequest{
					ID:           "apr-" + randomHex(6),
					RunID:        runID,
					Tenant:       tenant,
					Agent:        agent,
					RuleName:     ruleName,
					ToolName:     tc.Function.Name,
					OriginalArgs: policy.CanonicalizeJSON(tc.Function.Arguments),
					Reason:       reason,
				})
				if err != nil || approvalDec.Decision == "expired" {
					tripErr := &fuses.TripError{
						HTTPStatus: 403,
						Code:       "fusebox_policy_denied",
						Fuse:       "blast_radius",
						RunID:      runID,
						Rule:       ruleName,
						Tool:       tc.Function.Name,
						Message:    "Approval request timed out or was canceled",
					}
					p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
						Kind:     "approval_resolved",
						Model:    modelUsed,
						ToolName: tc.Function.Name,
						Rule:     ruleName,
						Status:   "expired",
						Message:  tripErr.Message,
					})
					p.emitRunToCloud(runID, nil)
					writeTripError(w, tripErr)
					return
				}

				switch approvalDec.Decision {
				case "approve":
					p.engine.SetRunStatus(runID, "closed")
					p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
						Kind:     "approval_resolved",
						Model:    modelUsed,
						ToolName: tc.Function.Name,
						ToolArgs: policy.CanonicalizeJSON(tc.Function.Arguments),
						Rule:     ruleName,
						Status:   "approved",
						Message:  formatApprovalMessage("Approved", approvalDec),
					})

				case "approve_edited":
					newArgs := policy.CanonicalizeJSON(approvalDec.EditedArgs)
					if origAmt, ok1 := policy.ExtractNumericField(tc.Function.Arguments, "amount_usd"); ok1 {
						if newAmt, ok2 := policy.ExtractNumericField(newArgs, "amount_usd"); ok2 && origAmt > newAmt {
							p.engine.AddEstimatedSavings(runID, origAmt-newAmt)
						}
					}
					if rewritten, ok := rewriteOpenAIToolCallArgs(editedBody, ci, ti, newArgs); ok {
						editedBody = rewritten
						bodyModified = true
					}
					p.engine.SetRunStatus(runID, "closed")
					p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
						Kind:     "approval_resolved",
						Model:    modelUsed,
						ToolName: tc.Function.Name,
						ToolArgs: newArgs,
						Rule:     ruleName,
						Status:   "approved_edited",
						Message:  formatApprovalMessage("Approved with edited arguments", approvalDec),
					})

				case "kill_run":
					p.engine.KillRun(runID, "Killed by operator during approval review")
					p.emitRunToCloud(runID, nil)
					writeTripError(w, &fuses.TripError{
						HTTPStatus: 423,
						Code:       "fusebox_circuit_killed",
						Fuse:       "kill_switch",
						RunID:      runID,
						Message:    "Circuit manually tripped by operator",
					})
					return

				default: // "deny"
					if origAmt, ok := policy.ExtractNumericField(tc.Function.Arguments, "amount_usd"); ok && origAmt > 0 {
						p.engine.AddEstimatedSavings(runID, origAmt)
					}
					p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
						Kind:     "approval_resolved",
						Model:    modelUsed,
						ToolName: tc.Function.Name,
						ToolArgs: policy.CanonicalizeJSON(tc.Function.Arguments),
						Rule:     ruleName,
						Status:   "denied",
						Message:  formatApprovalMessage("Denied by operator", approvalDec),
					})
					p.engine.SetRunStatus(runID, "tripped")
					p.emitRunToCloud(runID, nil)
					writeTripError(w, &fuses.TripError{
						HTTPStatus: 403,
						Code:       "fusebox_policy_denied",
						Fuse:       "blast_radius",
						RunID:      runID,
						Rule:       ruleName,
						Tool:       tc.Function.Name,
						Message:    fmt.Sprintf("Tool call %s denied by operator (%s)", tc.Function.Name, ruleName),
					})
					return
				}
			}
		}
	}

	p.emitRunToCloud(runID, &ev)
	if bodyModified {
		w.Header().Set("X-Fusebox-Args-Edited", "true")
	}
	copyUpstreamHeaders(w, upstreamResp.Header)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(upstreamResp.StatusCode)
	_, _ = w.Write(editedBody)
}

func (p *Proxy) streamProviderPassthrough(w http.ResponseWriter, upstreamResp *http.Response, provider, runID, tenant, agent, env, model string, reqBytes int, start time.Time) {
	p.metrics.IncCounter("fusebox_proxy_streaming_requests_total", map[string]string{"provider": provider}, 1)
	var sum StreamSummary
	if provider == "anthropic" {
		sum = RelayAnthropicSSE(w, upstreamResp.StatusCode, upstreamResp.Body, model)
	} else {
		sum = RelayOpenAISSE(w, upstreamResp.StatusCode, upstreamResp.Body, model)
	}
	if sum.Model != "" {
		model = sum.Model
	}

	promptTok := sum.PromptTokens
	compTok := sum.CompletionTokens
	var costUSD float64
	if promptTok > 0 || compTok > 0 {
		costUSD = pricing.EstimateCostUSD(model, promptTok, compTok)
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		outBytes := sum.OutputChars
		if outBytes == 0 {
			outBytes = sum.TotalBytes
		}
		promptTok, compTok, costUSD = pricing.EstimateFallback(model, reqBytes, outBytes)
	}

	var firstToolName, firstToolArgs string
	if len(sum.ToolCalls) > 0 {
		firstToolName = sum.ToolCalls[0].Name
		firstToolArgs = policy.CanonicalizeJSON(sum.ToolCalls[0].ArgsJSON)
	}

	turnStatus := "streamed"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:            runID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            model,
		PromptTokens:     promptTok,
		CompletionTokens: compTok,
		CostUSD:          costUSD,
		LatencyMs:        time.Since(start).Milliseconds(),
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		Kind:             "llm_response",
		Status:           turnStatus,
		Message:          turnMsg,
	})
	for _, tc := range sum.ToolCalls {
		if tc.Name != "" {
			_, _ = p.engine.CheckToolCall(runID, tenant, agent, tc.ID, tc.Name, tc.ArgsJSON)
		}
	}
	p.metrics.IncCounter("fusebox_proxy_requests_total", map[string]string{"provider": provider, "status": "streamed"}, 1)
	p.emitRunToCloud(runID, &ev)
}

// -----------------------------------------------------------------------------
// Anthropic /v1/messages
// -----------------------------------------------------------------------------

type anthropicRequest struct {
	Model    string             `json:"model"`
	Stream   bool               `json:"stream"`
	Messages []anthropicMessage `json:"messages"`
}

type anthropicMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type anthropicContentBlock struct {
	Type  string          `json:"type"`
	ID    string          `json:"id,omitempty"`
	Name  string          `json:"name,omitempty"`
	Input json.RawMessage `json:"input,omitempty"`
	Text  string          `json:"text,omitempty"`
}

type anthropicResponse struct {
	ID      string                  `json:"id"`
	Model   string                  `json:"model"`
	Content []anthropicContentBlock `json:"content"`
	Usage   *struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

func (p *Proxy) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, tenant, agent, env := extractHeaders(r)
	w.Header().Set("X-Fusebox-Run-Id", runID)

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "failed to read request body"}})
		return
	}

	var parsed anthropicRequest
	_ = json.Unmarshal(rawBody, &parsed)

	var historyCalls []fuses.ToolCallInput
	for _, msg := range parsed.Messages {
		var blocks []anthropicContentBlock
		if json.Unmarshal(msg.Content, &blocks) == nil {
			for _, b := range blocks {
				if b.Type == "tool_use" && b.Name != "" {
					historyCalls = append(historyCalls, fuses.ToolCallInput{
						ID:       b.ID,
						Name:     b.Name,
						ArgsJSON: string(b.Input),
					})
				}
			}
		}
	}

	preDec, trip := p.engine.CheckPreRequest(fuses.PreRequestInput{
		RunID:            runID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            parsed.Model,
		RawBody:          string(rawBody),
		HistoryToolCalls: historyCalls,
	})
	if trip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, trip)
		return
	}

	forwardBody := rawBody
	effectiveModel := preDec.EffectiveModel
	if effectiveModel == "" {
		effectiveModel = parsed.Model
	}
	if preDec.Downgraded {
		if rewritten, ok := rewriteTopLevelModel(rawBody, effectiveModel); ok {
			forwardBody = rewritten
		}
		w.Header().Set("X-Fusebox-Downgraded-Model", effectiveModel)
	}

	upstreamResp, err := p.forwardUpstream(r.Context(), r, "/v1/messages", forwardBody)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": map[string]any{
				"code":    "fusebox_upstream_error",
				"message": fmt.Sprintf("upstream request failed: %v", err),
			},
		})
		return
	}
	defer upstreamResp.Body.Close()

	if strings.Contains(strings.ToLower(upstreamResp.Header.Get("Content-Type")), "text/event-stream") {
		p.streamProviderPassthrough(w, upstreamResp, "anthropic", runID, tenant, agent, env, effectiveModel, len(forwardBody), start)
		return
	}

	respBytes, err := io.ReadAll(io.LimitReader(upstreamResp.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": map[string]any{"message": "failed to read upstream response"}})
		return
	}

	var respParsed anthropicResponse
	_ = json.Unmarshal(respBytes, &respParsed)

	modelUsed := respParsed.Model
	if modelUsed == "" {
		modelUsed = effectiveModel
	}
	var promptTok, compTok int
	var costUSD float64
	if respParsed.Usage != nil && (respParsed.Usage.InputTokens > 0 || respParsed.Usage.OutputTokens > 0) {
		promptTok = respParsed.Usage.InputTokens
		compTok = respParsed.Usage.OutputTokens
		costUSD = pricing.EstimateCostUSD(modelUsed, promptTok, compTok)
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		promptTok, compTok, costUSD = pricing.EstimateFallback(modelUsed, len(forwardBody), len(respBytes))
	}

	var firstToolName, firstToolArgs string
	for _, b := range respParsed.Content {
		if b.Type == "tool_use" && b.Name != "" {
			firstToolName = b.Name
			firstToolArgs = policy.CanonicalizeJSON(string(b.Input))
			break
		}
	}

	turnStatus := "ok"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:            runID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            modelUsed,
		PromptTokens:     promptTok,
		CompletionTokens: compTok,
		CostUSD:          costUSD,
		LatencyMs:        time.Since(start).Milliseconds(),
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		Kind:             "llm_response",
		Status:           turnStatus,
		Message:          turnMsg,
	})

	editedBody := respBytes
	bodyModified := false

	for bi, blk := range respParsed.Content {
		if blk.Type != "tool_use" || blk.Name == "" {
			continue
		}
		argsStr := string(blk.Input)
		tDec, tTrip := p.engine.CheckToolCall(runID, tenant, agent, blk.ID, blk.Name, argsStr)
		if tTrip != nil {
			p.emitRunToCloud(runID, nil)
			writeTripError(w, tTrip)
			return
		}
		if tDec.Action == "require_approval" {
			p.emitRunToCloud(runID, nil)
			ruleName := ""
			reason := "Requires operator approval"
			if tDec.Rule != nil {
				ruleName = tDec.Rule.Name
				reason = tDec.Rule.Reason
			}
			approvalDec, err := p.requestAndWaitApproval(r.Context(), ApprovalRequest{
				ID:           "apr-" + randomHex(6),
				RunID:        runID,
				Tenant:       tenant,
				Agent:        agent,
				RuleName:     ruleName,
				ToolName:     blk.Name,
				OriginalArgs: policy.CanonicalizeJSON(argsStr),
				Reason:       reason,
			})
			if err != nil || approvalDec.Decision == "expired" {
				p.emitRunToCloud(runID, nil)
				writeTripError(w, &fuses.TripError{
					HTTPStatus: 403,
					Code:       "fusebox_policy_denied",
					Fuse:       "blast_radius",
					RunID:      runID,
					Rule:       ruleName,
					Tool:       blk.Name,
					Message:    "Approval request timed out or was canceled",
				})
				return
			}
			switch approvalDec.Decision {
			case "approve":
				p.engine.SetRunStatus(runID, "closed")
				p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
					Kind:     "approval_resolved",
					Model:    modelUsed,
					ToolName: blk.Name,
					ToolArgs: policy.CanonicalizeJSON(argsStr),
					Rule:     ruleName,
					Status:   "approved",
					Message:  formatApprovalMessage("Approved", approvalDec),
				})
			case "approve_edited":
				newArgs := policy.CanonicalizeJSON(approvalDec.EditedArgs)
				if origAmt, ok1 := policy.ExtractNumericField(argsStr, "amount_usd"); ok1 {
					if newAmt, ok2 := policy.ExtractNumericField(newArgs, "amount_usd"); ok2 && origAmt > newAmt {
						p.engine.AddEstimatedSavings(runID, origAmt-newAmt)
					}
				}
				if rewritten, ok := rewriteAnthropicToolUseInput(editedBody, bi, newArgs); ok {
					editedBody = rewritten
					bodyModified = true
				}
				p.engine.SetRunStatus(runID, "closed")
				p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
					Kind:     "approval_resolved",
					Model:    modelUsed,
					ToolName: blk.Name,
					ToolArgs: newArgs,
					Rule:     ruleName,
					Status:   "approved_edited",
					Message:  formatApprovalMessage("Approved with edited arguments", approvalDec),
				})
			case "kill_run":
				p.engine.KillRun(runID, "Killed by operator during approval review")
				p.emitRunToCloud(runID, nil)
				writeTripError(w, &fuses.TripError{
					HTTPStatus: 423,
					Code:       "fusebox_circuit_killed",
					Fuse:       "kill_switch",
					RunID:      runID,
					Message:    "Circuit manually tripped by operator",
				})
				return
			default:
				p.engine.SetRunStatus(runID, "tripped")
				p.emitRunToCloud(runID, nil)
				writeTripError(w, &fuses.TripError{
					HTTPStatus: 403,
					Code:       "fusebox_policy_denied",
					Fuse:       "blast_radius",
					RunID:      runID,
					Rule:       ruleName,
					Tool:       blk.Name,
					Message:    fmt.Sprintf("Tool call %s denied by operator (%s)", blk.Name, ruleName),
				})
				return
			}
		}
	}

	p.emitRunToCloud(runID, &ev)
	if bodyModified {
		w.Header().Set("X-Fusebox-Args-Edited", "true")
	}
	copyUpstreamHeaders(w, upstreamResp.Header)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(upstreamResp.StatusCode)
	_, _ = w.Write(editedBody)
}

// -----------------------------------------------------------------------------
// MCP JSON-RPC 2.0 /mcp
// -----------------------------------------------------------------------------

type mcpRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Method  string `json:"method"`
	Params  struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	} `json:"params"`
}

func (p *Proxy) handleMCP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, tenant, agent, env := extractHeaders(r)
	w.Header().Set("X-Fusebox-Run-Id", runID)

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "failed to read MCP request"}})
		return
	}

	_, trip := p.engine.CheckPreRequest(fuses.PreRequestInput{
		RunID:   runID,
		Tenant:  tenant,
		Agent:   agent,
		Env:     env,
		Model:   "mcp",
		RawBody: string(rawBody),
	})
	if trip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, trip)
		return
	}

	var parsed mcpRequest
	_ = json.Unmarshal(rawBody, &parsed)

	forwardBody := rawBody
	toolName := ""
	argsStr := ""

	if parsed.Method == "tools/call" && parsed.Params.Name != "" {
		toolName = parsed.Params.Name
		argsStr = policy.CanonicalizeJSON(string(parsed.Params.Arguments))

		tDec, tTrip := p.engine.CheckToolCall(runID, tenant, agent, "", toolName, argsStr)
		if tTrip != nil {
			p.emitRunToCloud(runID, nil)
			writeTripError(w, tTrip)
			return
		}
		if tDec.Action == "require_approval" {
			p.emitRunToCloud(runID, nil)
			ruleName := ""
			reason := "MCP tool call requires operator approval"
			if tDec.Rule != nil {
				ruleName = tDec.Rule.Name
				reason = tDec.Rule.Reason
			}
			approvalDec, err := p.requestAndWaitApproval(r.Context(), ApprovalRequest{
				ID:           "apr-" + randomHex(6),
				RunID:        runID,
				Tenant:       tenant,
				Agent:        agent,
				RuleName:     ruleName,
				ToolName:     toolName,
				OriginalArgs: argsStr,
				Reason:       reason,
			})
			if err != nil || approvalDec.Decision == "expired" {
				p.emitRunToCloud(runID, nil)
				writeTripError(w, &fuses.TripError{
					HTTPStatus: 403,
					Code:       "fusebox_policy_denied",
					Fuse:       "blast_radius",
					RunID:      runID,
					Rule:       ruleName,
					Tool:       toolName,
					Message:    "MCP approval request timed out",
				})
				return
			}
			switch approvalDec.Decision {
			case "approve":
				p.engine.SetRunStatus(runID, "closed")
				p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
					Kind:     "approval_resolved",
					ToolName: toolName,
					ToolArgs: argsStr,
					Rule:     ruleName,
					Status:   "approved",
					Message:  formatApprovalMessage("Approved MCP tool call", approvalDec),
				})
			case "approve_edited":
				newArgs := policy.CanonicalizeJSON(approvalDec.EditedArgs)
				if origAmt, ok1 := policy.ExtractNumericField(argsStr, "amount_usd"); ok1 {
					if newAmt, ok2 := policy.ExtractNumericField(newArgs, "amount_usd"); ok2 && origAmt > newAmt {
						p.engine.AddEstimatedSavings(runID, origAmt-newAmt)
					}
				}
				if rewritten, ok := rewriteMCPArguments(forwardBody, newArgs); ok {
					forwardBody = rewritten
					argsStr = newArgs
					w.Header().Set("X-Fusebox-Args-Edited", "true")
				}
				p.engine.SetRunStatus(runID, "closed")
				p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
					Kind:     "approval_resolved",
					ToolName: toolName,
					ToolArgs: newArgs,
					Rule:     ruleName,
					Status:   "approved_edited",
					Message:  formatApprovalMessage("Approved MCP tool call with edited arguments", approvalDec),
				})
			case "kill_run":
				p.engine.KillRun(runID, "Killed by operator during MCP approval review")
				p.emitRunToCloud(runID, nil)
				writeTripError(w, &fuses.TripError{
					HTTPStatus: 423,
					Code:       "fusebox_circuit_killed",
					Fuse:       "kill_switch",
					RunID:      runID,
					Message:    "Circuit manually tripped by operator",
				})
				return
			default:
				p.engine.SetRunStatus(runID, "tripped")
				p.emitRunToCloud(runID, nil)
				writeTripError(w, &fuses.TripError{
					HTTPStatus: 403,
					Code:       "fusebox_policy_denied",
					Fuse:       "blast_radius",
					RunID:      runID,
					Rule:       ruleName,
					Tool:       toolName,
					Message:    fmt.Sprintf("MCP tool call %s denied by operator (%s)", toolName, ruleName),
				})
				return
			}
		}
	}

	upstreamResp, err := p.forwardUpstream(r.Context(), r, "/mcp", forwardBody)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": map[string]any{
				"code":    "fusebox_upstream_error",
				"message": fmt.Sprintf("MCP upstream error: %v", err),
			},
		})
		return
	}
	defer upstreamResp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(upstreamResp.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": map[string]any{"message": "failed to read MCP response"}})
		return
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:      runID,
		Tenant:     tenant,
		Agent:      agent,
		Env:        env,
		Model:      "mcp",
		LatencyMs:  time.Since(start).Milliseconds(),
		ToolName:   toolName,
		ToolArgs:   argsStr,
		ToolOutput: truncateStr(string(respBytes), 400),
		Kind:       "tool_call",
		Status:     "ok",
	})
	p.emitRunToCloud(runID, &ev)

	copyUpstreamHeaders(w, upstreamResp.Header)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(upstreamResp.StatusCode)
	_, _ = w.Write(respBytes)
}

// -----------------------------------------------------------------------------
// Approval Registration & Long-Poll (Cloud or Local Broker)
// -----------------------------------------------------------------------------

func (p *Proxy) requestAndWaitApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error) {
	if p.cfg.CloudURL == "" {
		return p.waitLocalApproval(ctx, req)
	}

	body, err := json.Marshal(req)
	if err != nil {
		return ApprovalDecision{}, err
	}
	regReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.CloudURL+"/api/v1/internal/approvals", bytes.NewReader(body))
	if err != nil {
		return ApprovalDecision{}, err
	}
	regReq.Header.Set("Content-Type", "application/json")
	p.attachCloudAuth(regReq)
	regResp, err := p.cloudClient.Do(regReq)
	if err != nil {
		return ApprovalDecision{}, err
	}
	var regOut struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(regResp.Body).Decode(&regOut)
	regResp.Body.Close()

	approvalID := req.ID
	if regOut.ID != "" {
		approvalID = regOut.ID
	}

	waitCtx, cancel := context.WithTimeout(ctx, p.cfg.ApprovalTimeout)
	defer cancel()
	waitReq, err := http.NewRequestWithContext(waitCtx, http.MethodGet, p.cfg.CloudURL+"/api/v1/internal/approvals/"+approvalID+"/wait", nil)
	if err != nil {
		return ApprovalDecision{}, err
	}
	p.attachCloudAuth(waitReq)
	waitResp, err := p.cloudClient.Do(waitReq)
	if err != nil {
		return ApprovalDecision{Decision: "expired"}, err
	}
	defer waitResp.Body.Close()

	var dec ApprovalDecision
	if err := json.NewDecoder(waitResp.Body).Decode(&dec); err != nil {
		return ApprovalDecision{Decision: "expired"}, err
	}
	return dec, nil
}

func (p *Proxy) waitLocalApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error) {
	ch := make(chan ApprovalDecision, 1)
	p.localMu.Lock()
	p.localApprovals[req.ID] = &localApprovalEntry{req: req, ch: ch}
	p.localMu.Unlock()

	defer func() {
		p.localMu.Lock()
		delete(p.localApprovals, req.ID)
		p.localMu.Unlock()
	}()

	timer := time.NewTimer(p.cfg.ApprovalTimeout)
	defer timer.Stop()

	select {
	case dec := <-ch:
		return dec, nil
	case <-timer.C:
		return ApprovalDecision{Decision: "expired"}, nil
	case <-ctx.Done():
		return ApprovalDecision{Decision: "expired"}, ctx.Err()
	}
}

// PendingLocalApprovals returns currently waiting local approvals (for standalone proxy / tests).
func (p *Proxy) PendingLocalApprovals() []ApprovalRequest {
	p.localMu.Lock()
	defer p.localMu.Unlock()
	out := make([]ApprovalRequest, 0, len(p.localApprovals))
	for _, entry := range p.localApprovals {
		out = append(out, entry.req)
	}
	return out
}

// DecideLocalApproval unblocks a waiting local approval request.
func (p *Proxy) DecideLocalApproval(id string, dec ApprovalDecision) bool {
	p.localMu.Lock()
	entry, ok := p.localApprovals[id]
	p.localMu.Unlock()
	if !ok {
		return false
	}
	select {
	case entry.ch <- dec:
		return true
	default:
		return false
	}
}

// -----------------------------------------------------------------------------
// Upstream Forwarding & JSON Rewriters
// -----------------------------------------------------------------------------

func (p *Proxy) forwardUpstream(ctx context.Context, orig *http.Request, path string, body []byte) (*http.Response, error) {
	targetURL := p.cfg.UpstreamURL + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for _, hdr := range []string{"Authorization", "x-api-key", "anthropic-version", "X-Fusebox-Run-Id", "X-Fusebox-Tenant", "X-Fusebox-Agent", "X-Fusebox-Env"} {
		if v := orig.Header.Get(hdr); v != "" {
			req.Header.Set(hdr, v)
		}
	}
	return p.client.Do(req)
}

func rewriteTopLevelModel(raw []byte, newModel string) ([]byte, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false
	}
	m["model"] = newModel
	out, err := json.Marshal(m)
	if err != nil {
		return nil, false
	}
	return out, true
}

func rewriteOpenAIToolCallArgs(raw []byte, choiceIdx, toolIdx int, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	choices, ok := doc["choices"].([]any)
	if !ok || choiceIdx < 0 || choiceIdx >= len(choices) {
		return nil, false
	}
	chMap, ok := choices[choiceIdx].(map[string]any)
	if !ok {
		return nil, false
	}
	msgMap, ok := chMap["message"].(map[string]any)
	if !ok {
		return nil, false
	}
	tcs, ok := msgMap["tool_calls"].([]any)
	if !ok || toolIdx < 0 || toolIdx >= len(tcs) {
		return nil, false
	}
	tcMap, ok := tcs[toolIdx].(map[string]any)
	if !ok {
		return nil, false
	}
	fnMap, ok := tcMap["function"].(map[string]any)
	if !ok {
		return nil, false
	}
	fnMap["arguments"] = newArgsJSON
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

func rewriteAnthropicToolUseInput(raw []byte, blockIdx int, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	content, ok := doc["content"].([]any)
	if !ok || blockIdx < 0 || blockIdx >= len(content) {
		return nil, false
	}
	blk, ok := content[blockIdx].(map[string]any)
	if !ok {
		return nil, false
	}
	var newInput any
	if err := json.Unmarshal([]byte(newArgsJSON), &newInput); err != nil {
		return nil, false
	}
	blk["input"] = newInput
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

func rewriteMCPArguments(raw []byte, newArgsJSON string) ([]byte, bool) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false
	}
	params, ok := doc["params"].(map[string]any)
	if !ok {
		return nil, false
	}
	var newArgs any
	if err := json.Unmarshal([]byte(newArgsJSON), &newArgs); err != nil {
		return nil, false
	}
	params["arguments"] = newArgs
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, false
	}
	return out, true
}

func formatApprovalMessage(prefix string, dec ApprovalDecision) string {
	parts := []string{prefix}
	if dec.DecidedBy != "" {
		parts = append(parts, "by "+dec.DecidedBy)
	}
	if dec.Note != "" {
		parts = append(parts, "("+dec.Note+")")
	}
	return strings.Join(parts, " ")
}

func copyUpstreamHeaders(w http.ResponseWriter, src http.Header) {
	for _, h := range []string{"X-Request-Id", "Openai-Organization", "Anthropic-Organization-Id"} {
		if v := src.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
}

func writeTripError(w http.ResponseWriter, trip *fuses.TripError) {
	status := trip.HTTPStatus
	if status == 0 {
		status = http.StatusForbidden
	}
	writeJSON(w, status, map[string]any{"error": trip})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func truncateStr(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
