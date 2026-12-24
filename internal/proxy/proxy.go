package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/jordanlumley/fusebox/pkg/audit"
	"github.com/jordanlumley/fusebox/pkg/fuses"
	"github.com/jordanlumley/fusebox/pkg/llmwire"
	"github.com/jordanlumley/fusebox/pkg/mcpguard"
	"github.com/jordanlumley/fusebox/pkg/obs"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/pricing"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

// Config configures the Fusebox Data Plane proxy.
type Config struct {
	UpstreamURL          string
	OpenAIUpstreamURL    string // Optional provider-specific upstream for /v1/chat/completions & /v1/responses
	AnthropicUpstreamURL string // Optional provider-specific upstream for /v1/messages
	GeminiUpstreamURL    string // Optional provider-specific upstream for /v1beta/models/... & /v1/models/...
	MCPUpstreamURL       string // Optional dedicated upstream for /mcp JSON-RPC requests
	CloudURL             string
	APIKey               string // Optional Bearer key (proxy:ingest) sent to fusebox-cloud
	ProxyID              string // Optional stable proxy identifier (defaults to per-process ID)
	Policy               policy.Policy
	AuditFile            string
	ApprovalTimeout      time.Duration
	PolicyBackoffBase    time.Duration // Optional initial backoff for policy-stream retries (defaults to 1s)
	PolicyBackoffMax     time.Duration // Optional max backoff for policy-stream retries (defaults to 30s)
	RehearsalMode        bool          // If true, withholds external MCP tools/call writes and returns structured rehearsal replies
	RehearsalAllowTools  []string      // Optional glob allowlist of read-only MCP tools still dispatched during RehearsalMode
	MCPAllowTools        []string      // Optional glob allowlist for MCP tools/list dieting (context token savings)
	MCPLockFile          string        // Optional path to fusebox.lock SHA-256 MCP tool schema lockfile
	MCPLockUpdate        bool          // When true with MCPLockFile, writes/updates the lockfile from live tools/list
	HTTPClient           *http.Client
	Logger               *slog.Logger
	Metrics              *obs.Registry
	SyncEvents           bool // If true, sends cloud event updates synchronously (useful in deterministic tests)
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
	Run   fuses.RunSummary  `json:"run"`
	Event *fuses.TraceEvent `json:"event,omitempty"`
}

// PolicySyncPayload mirrors GET /api/v1/internal/policy and policy-stream SSE updates.
type PolicySyncPayload = protocol.PolicySyncPayload

var (
	processProxyID   = "proxy-" + randomHex(6)
	errCloudApproval = errors.New("cloud approval error")
)

type localApprovalEntry struct {
	req ApprovalRequest
	ch  chan ApprovalDecision
}

// Proxy is the zero-dependency Fusebox Data Plane HTTP server.
type Proxy struct {
	cfg               Config
	proxyID           string
	policyBackoffBase time.Duration
	policyBackoffMax  time.Duration
	engine            *fuses.Engine
	logger            *slog.Logger
	metrics           *obs.Registry
	client            *http.Client
	cloudClient       *http.Client
	mux               *http.ServeMux

	eventCh chan CloudEventPayload
	stopCh  chan struct{}
	once    sync.Once

	localMu        sync.Mutex
	localApprovals map[string]*localApprovalEntry

	mcpGuardMu        sync.Mutex
	lastMCPDiet       *mcpguard.DietStats
	lastMCPLockStatus string
}

// MCPGuardSnapshot returns the most recent MCP tools/list diet stats and lockfile status.
func (p *Proxy) MCPGuardSnapshot() (*mcpguard.DietStats, string) {
	p.mcpGuardMu.Lock()
	defer p.mcpGuardMu.Unlock()
	var dietCopy *mcpguard.DietStats
	if p.lastMCPDiet != nil {
		cp := *p.lastMCPDiet
		dietCopy = &cp
	}
	return dietCopy, p.lastMCPLockStatus
}

// New creates a new Fusebox Proxy instance.
func New(cfg Config) (*Proxy, error) {
	if cfg.UpstreamURL == "" {
		cfg.UpstreamURL = "http://127.0.0.1:4300"
	}
	cfg.UpstreamURL = strings.TrimRight(cfg.UpstreamURL, "/")
	cfg.OpenAIUpstreamURL = strings.TrimRight(strings.TrimSpace(cfg.OpenAIUpstreamURL), "/")
	cfg.AnthropicUpstreamURL = strings.TrimRight(strings.TrimSpace(cfg.AnthropicUpstreamURL), "/")
	cfg.GeminiUpstreamURL = strings.TrimRight(strings.TrimSpace(cfg.GeminiUpstreamURL), "/")
	cfg.MCPUpstreamURL = strings.TrimRight(strings.TrimSpace(cfg.MCPUpstreamURL), "/")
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
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 60 * time.Second,
		}
		httpClient = &http.Client{
			Transport: tr,
			Timeout:   0, // Do not abort long-running SSE streams or reasoning models mid-body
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

	proxyID := strings.TrimSpace(cfg.ProxyID)
	if proxyID == "" {
		proxyID = processProxyID
	}
	backoffBase := cfg.PolicyBackoffBase
	if backoffBase <= 0 {
		backoffBase = 1 * time.Second
	}
	backoffMax := cfg.PolicyBackoffMax
	if backoffMax <= 0 {
		backoffMax = 30 * time.Second
	}
	if backoffMax < backoffBase {
		backoffMax = backoffBase
	}

	p := &Proxy{
		cfg:               cfg,
		proxyID:           proxyID,
		policyBackoffBase: backoffBase,
		policyBackoffMax:  backoffMax,
		engine:            fuses.NewEngine(cfg.Policy, ledger),
		logger:            logger,
		metrics:           metrics,
		client:            httpClient,
		cloudClient:       cloudClient,
		mux:               http.NewServeMux(),
		eventCh:           make(chan CloudEventPayload, 256),
		stopCh:            make(chan struct{}),
		localApprovals:    make(map[string]*localApprovalEntry),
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

// ProxyID returns the stable per-process identifier sent to Fusebox Cloud.
func (p *Proxy) ProxyID() string {
	return p.proxyID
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
	req.Header.Set(protocol.HeaderProxyID, p.proxyID)
	p.attachCloudAuth(req)
	resp, err := p.cloudClient.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		p.logger.Error("policy pull authentication failed; check --api-key / FUSEBOX_API_KEY", "status", resp.StatusCode, "cloud_url", p.cfg.CloudURL)
		return
	}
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
	backoff := p.policyBackoffBase
	if backoff <= 0 {
		backoff = 1 * time.Second
	}
	maxBackoff := p.policyBackoffMax
	if maxBackoff <= 0 {
		maxBackoff = 30 * time.Second
	}

	sleepBackoff := func(d time.Duration) bool {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-p.stopCh:
			return false
		case <-timer.C:
			return true
		}
	}

	nextBackoff := func(cur time.Duration) time.Duration {
		next := cur * 2
		if next > maxBackoff {
			return maxBackoff
		}
		return next
	}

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
			if !sleepBackoff(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set(protocol.HeaderProxyID, p.proxyID)
		p.attachCloudAuth(req)
		resp, err := streamClient.Do(req)
		if err != nil {
			p.logger.Warn("policy stream connection failed", "cloud_url", p.cfg.CloudURL, "error", err.Error(), "retry_in", backoff.String())
			if !sleepBackoff(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			p.logger.Error("policy stream authentication failed; check --api-key / FUSEBOX_API_KEY", "status", resp.StatusCode, "cloud_url", p.cfg.CloudURL, "retry_in", backoff.String())
			if !sleepBackoff(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			p.logger.Warn("policy stream returned non-200 status", "status", resp.StatusCode, "cloud_url", p.cfg.CloudURL, "retry_in", backoff.String())
			if !sleepBackoff(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}

		sawData := false
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data:") {
				raw := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if raw == "" {
					continue
				}
				sawData = true
				backoff = p.policyBackoffBase
				var payload PolicySyncPayload
				if err := json.Unmarshal([]byte(raw), &payload); err == nil {
					p.applySyncPayload(payload)
				}
			}
		}
		resp.Body.Close()

		wait := 300 * time.Millisecond
		if !sawData {
			wait = backoff
			backoff = nextBackoff(backoff)
		}
		if !sleepBackoff(wait) {
			return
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
	case "capabilities":
		p.engine.SetCapabilities(payload.Capabilities)
	default:
		if payload.Policy != nil {
			p.engine.UpdatePolicy(*payload.Policy, payload.Version)
		}
		if payload.GlobalKilled != nil {
			p.engine.SetGlobalKilled(*payload.GlobalKilled)
		}
		if len(payload.Capabilities) > 0 {
			p.engine.SetCapabilities(payload.Capabilities)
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

const maxProxyBodyBytes = 16 * 1024 * 1024

var errBodyTooLarge = errors.New("request body exceeded 16 MiB limit")

func readBoundedBody(body io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, errBodyTooLarge
	}
	return b, nil
}

func isAllowedLocalOrigin(origin string) bool {
	if origin == "" {
		return false
	}
	low := strings.ToLower(strings.TrimSpace(origin))
	return strings.HasPrefix(low, "http://localhost") ||
		strings.HasPrefix(low, "http://127.0.0.1") ||
		strings.HasPrefix(low, "https://app.usefusebox.dev")
}

// ServeHTTP implements http.Handler.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); isAllowedLocalOrigin(origin) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Vary", "Origin")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, x-api-key, x-goog-api-key, anthropic-version, anthropic-beta, Mcp-Session-Id, Mcp-Protocol-Version, X-Claude-Code-Session-Id, X-Claude-Code-Parent-Session-Id, X-Fusebox-Run-Id, X-Fusebox-Parent-Run-Id, X-Fusebox-Tenant, X-Fusebox-Agent, X-Fusebox-Env")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	}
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
	p.mux.HandleFunc("POST /v1/responses", p.handleOpenAIResponses)
	p.mux.HandleFunc("POST /v1/messages", p.handleAnthropicMessages)
	p.mux.HandleFunc("POST /v1beta/models/", p.handleGeminiGenerate)
	p.mux.HandleFunc("POST /v1/models/", p.handleGeminiGenerate)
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

func extractHeadersWithParent(r *http.Request) (runID, parentRunID, tenant, agent, env string) {
	runID = strings.TrimSpace(r.Header.Get(protocol.HeaderRunID))
	if runID == "" {
		if sid := strings.TrimSpace(r.Header.Get("X-Claude-Code-Session-Id")); sid != "" {
			runID = "cc-" + sid
		} else if mcpSid := strings.TrimSpace(r.Header.Get("Mcp-Session-Id")); mcpSid != "" {
			runID = "mcp-" + mcpSid
		} else {
			runID = "run-" + randomHex(6)
		}
	}
	parentRunID = strings.TrimSpace(r.Header.Get(protocol.HeaderParentRunID))
	if parentRunID == "" {
		if psid := strings.TrimSpace(r.Header.Get("X-Claude-Code-Parent-Session-Id")); psid != "" {
			parentRunID = "cc-" + psid
		}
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
	return runID, parentRunID, tenant, agent, env
}

func estimatePreCallReserveUSD(model string, reqBytes int) float64 {
	if _, known := pricing.LookupKnown(model); !known {
		return 0
	}
	return pricing.EstimateCostUSD(model, pricing.EstimateTokensFromBytes(reqBytes), 256)
}

// -----------------------------------------------------------------------------
// OpenAI /v1/chat/completions
// -----------------------------------------------------------------------------

type (
	openAIRequest  = llmwire.OpenAIRequest
	openAIResponse = llmwire.OpenAIResponse
)

func (p *Proxy) handleOpenAIChat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, parentRunID, tenant, agent, env := extractHeadersWithParent(r)
	w.Header().Set("X-Fusebox-Run-Id", runID)

	rawBody, err := readBoundedBody(r.Body, maxProxyBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": map[string]any{"code": "payload_too_large", "message": "request body exceeds 16 MiB limit"}})
			return
		}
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
		ParentRunID:      parentRunID,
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

	resID, resTrip := p.engine.ReserveBudget(runID, parentRunID, tenant, agent, env, effectiveModel, estimatePreCallReserveUSD(effectiveModel, len(forwardBody)))
	if resTrip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, resTrip)
		return
	}
	defer p.engine.ReleaseReservation(runID, parentRunID, resID)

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

	// SSE Streaming Pass-Through Accounting & Tool-Call Enforcement
	if strings.Contains(strings.ToLower(upstreamResp.Header.Get("Content-Type")), "text/event-stream") {
		p.streamProviderPassthrough(r.Context(), w, upstreamResp, "openai", runID, parentRunID, tenant, agent, env, effectiveModel, len(forwardBody), llmwire.ExtractPromptPreview(forwardBody, "openai", llmwire.DefaultPayloadPreviewLimit), start)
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

	var promptTok, cacheCreateTok, cacheReadTok, compTok int
	var costUSD float64
	if respParsed.Usage != nil && (respParsed.Usage.PromptTokens > 0 || respParsed.Usage.CompletionTokens > 0) {
		if respParsed.Usage.PromptTokensDetails != nil && respParsed.Usage.PromptTokensDetails.CachedTokens > 0 {
			cacheReadTok = respParsed.Usage.PromptTokensDetails.CachedTokens
		}
		promptTok = respParsed.Usage.PromptTokens - cacheReadTok
		if promptTok < 0 {
			promptTok = 0
		}
		compTok = respParsed.Usage.CompletionTokens
		costUSD = pricing.EstimateDetailedCostUSD(modelUsed, pricing.TokenUsage{
			UncachedInputTokens: promptTok,
			CacheReadTokens:     cacheReadTok,
			OutputTokens:        compTok,
		})
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		promptTok, compTok, costUSD = pricing.EstimateFallback(modelUsed, len(forwardBody), len(respBytes))
	}

	// Collect all tool calls (including parallel calls) from upstream response
	var firstToolName, firstToolArgs string
	var allRecordedCalls []protocol.RecordedToolCall
	for _, ch := range respParsed.Choices {
		for _, tc := range ch.Message.ToolCalls {
			if tc.Function.Name == "" {
				continue
			}
			canon := policy.CanonicalizeJSON(tc.Function.Arguments)
			if firstToolName == "" {
				firstToolName = tc.Function.Name
				firstToolArgs = canon
			}
			allRecordedCalls = append(allRecordedCalls, protocol.RecordedToolCall{
				ID:   tc.ID,
				Name: tc.Function.Name,
				Args: canon,
			})
		}
	}

	turnStatus := "ok"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:               runID,
		ParentRunID:         parentRunID,
		Tenant:              tenant,
		Agent:               agent,
		Env:                 env,
		Model:               modelUsed,
		PromptTokens:        promptTok,
		CacheCreationTokens: cacheCreateTok,
		CacheReadTokens:     cacheReadTok,
		CompletionTokens:    compTok,
		CostUSD:             costUSD,
		LatencyMs:           latencyMs,
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		ToolCalls:        allRecordedCalls,
		PromptPreview:    llmwire.ExtractPromptPreview(forwardBody, "openai", llmwire.DefaultPayloadPreviewLimit),
		ResponsePreview:  llmwire.ExtractResponsePreview(respBytes, upstreamResp.StatusCode, "openai", llmwire.DefaultPayloadPreviewLimit),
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
				out := p.resolveToolApproval(r.Context(), runID, tenant, agent, modelUsed, tc.Function.Name, tc.Function.Arguments, tDec.Rule, false)
				if !out.allowed {
					writeTripError(w, out.trip)
					return
				}
				if out.editedArgs != "" {
					rewritten, ok := rewriteOpenAIToolCallArgs(editedBody, ci, ti, out.editedArgs)
					if !ok {
						writeTripError(w, editApplyFailedError(runID, tc.Function.Name))
						return
					}
					editedBody = rewritten
					bodyModified = true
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

func (p *Proxy) streamProviderPassthrough(ctx context.Context, w http.ResponseWriter, upstreamResp *http.Response, provider, runID, parentRunID, tenant, agent, env, model string, reqBytes int, promptPreview string, start time.Time) {
	p.metrics.IncCounter("fusebox_proxy_streaming_requests_total", map[string]string{"provider": provider}, 1)

	gate := func(tc StreamToolCall) StreamToolCallDecision {
		if tc.Name == "" {
			return StreamToolCallDecision{Allow: true}
		}
		tDec, tTrip := p.engine.CheckToolCall(runID, tenant, agent, tc.ID, tc.Name, tc.ArgsJSON)
		if tTrip != nil {
			p.emitRunToCloud(runID, nil)
			return StreamToolCallDecision{Allow: false, TripError: tTrip}
		}
		if tDec.Action == "require_approval" {
			out := p.resolveToolApproval(ctx, runID, tenant, agent, model, tc.Name, tc.ArgsJSON, tDec.Rule, false)
			return StreamToolCallDecision{
				Allow:      out.allowed,
				EditedArgs: out.editedArgs,
				TripError:  out.trip,
			}
		}
		return StreamToolCallDecision{Allow: true}
	}

	var sum StreamSummary
	switch provider {
	case "anthropic":
		sum = relayAnthropicSSE(w, upstreamResp.StatusCode, upstreamResp.Body, model, gate)
	case "openai_responses":
		sum = llmwire.RelayOpenAIResponsesSSE(w, upstreamResp.StatusCode, upstreamResp.Body, model, gate)
	case "gemini":
		sum = llmwire.RelayGeminiSSE(w, upstreamResp.StatusCode, upstreamResp.Body, model, gate)
	default:
		sum = relayOpenAISSE(w, upstreamResp.StatusCode, upstreamResp.Body, model, gate)
	}
	if sum.Model != "" {
		model = sum.Model
	}

	promptTok := sum.PromptTokens
	cacheCreateTok := sum.CacheCreationTokens
	cacheReadTok := sum.CacheReadTokens
	compTok := sum.CompletionTokens
	var costUSD float64
	if promptTok > 0 || cacheCreateTok > 0 || cacheReadTok > 0 || compTok > 0 {
		costUSD = pricing.EstimateDetailedCostUSD(model, pricing.TokenUsage{
			UncachedInputTokens: promptTok,
			CacheCreationTokens: cacheCreateTok,
			CacheReadTokens:     cacheReadTok,
			OutputTokens:        compTok,
		})
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		outBytes := sum.OutputChars
		if outBytes == 0 {
			outBytes = sum.TotalBytes
		}
		promptTok, compTok, costUSD = pricing.EstimateFallback(model, reqBytes, outBytes)
	}

	var firstToolName, firstToolArgs string
	recordedCalls := make([]protocol.RecordedToolCall, 0, len(sum.ToolCalls))
	for _, tc := range sum.ToolCalls {
		canon := policy.CanonicalizeJSON(tc.ArgsJSON)
		if firstToolName == "" {
			firstToolName = tc.Name
			firstToolArgs = canon
		}
		recordedCalls = append(recordedCalls, protocol.RecordedToolCall{ID: tc.ID, Name: tc.Name, Args: canon})
	}

	turnStatus := "streamed"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	} else if sum.Blocked {
		turnStatus = "blocked"
		if sum.TripError != nil {
			turnMsg = sum.TripError.Message
		}
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:               runID,
		ParentRunID:         parentRunID,
		Tenant:              tenant,
		Agent:            agent,
		Env:              env,
		Model:            model,
		PromptTokens:        promptTok,
		CacheCreationTokens: cacheCreateTok,
		CacheReadTokens:     cacheReadTok,
		CompletionTokens:    compTok,
		CostUSD:             costUSD,
		LatencyMs:        time.Since(start).Milliseconds(),
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		ToolCalls:        recordedCalls,
		PromptPreview:    promptPreview,
		ResponsePreview:  sum.ResponsePreview,
		Kind:             "llm_response",
		Status:           turnStatus,
		Message:          turnMsg,
	})
	p.metrics.IncCounter("fusebox_proxy_requests_total", map[string]string{"provider": provider, "status": turnStatus}, 1)
	p.emitRunToCloud(runID, &ev)
}

// -----------------------------------------------------------------------------
// Anthropic /v1/messages
// -----------------------------------------------------------------------------

type (
	anthropicRequest      = llmwire.AnthropicRequest
	anthropicContentBlock = llmwire.AnthropicContentBlock
	anthropicResponse     = llmwire.AnthropicResponse
)

func (p *Proxy) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, parentRunID, tenant, agent, env := extractHeadersWithParent(r)
	w.Header().Set("X-Fusebox-Run-Id", runID)

	rawBody, err := readBoundedBody(r.Body, maxProxyBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": map[string]any{"code": "payload_too_large", "message": "request body exceeds 16 MiB limit"}})
			return
		}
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
		ParentRunID:      parentRunID,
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

	resID, resTrip := p.engine.ReserveBudget(runID, parentRunID, tenant, agent, env, effectiveModel, estimatePreCallReserveUSD(effectiveModel, len(forwardBody)))
	if resTrip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, resTrip)
		return
	}
	defer p.engine.ReleaseReservation(runID, parentRunID, resID)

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
		p.streamProviderPassthrough(r.Context(), w, upstreamResp, "anthropic", runID, parentRunID, tenant, agent, env, effectiveModel, len(forwardBody), llmwire.ExtractPromptPreview(forwardBody, "anthropic", llmwire.DefaultPayloadPreviewLimit), start)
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
	var promptTok, cacheCreateTok, cacheReadTok, compTok int
	var costUSD float64
	if respParsed.Usage != nil {
		promptTok = respParsed.Usage.InputTokens
		cacheCreateTok = respParsed.Usage.CacheCreationInputTokens
		cacheReadTok = respParsed.Usage.CacheReadInputTokens
		compTok = respParsed.Usage.OutputTokens
		if promptTok > 0 || cacheCreateTok > 0 || cacheReadTok > 0 || compTok > 0 {
			costUSD = pricing.EstimateDetailedCostUSD(modelUsed, pricing.TokenUsage{
				UncachedInputTokens: promptTok,
				CacheCreationTokens: cacheCreateTok,
				CacheReadTokens:     cacheReadTok,
				OutputTokens:        compTok,
			})
		}
	}
	if promptTok == 0 && cacheCreateTok == 0 && cacheReadTok == 0 && compTok == 0 && upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		promptTok, compTok, costUSD = pricing.EstimateFallback(modelUsed, len(forwardBody), len(respBytes))
	}

	var firstToolName, firstToolArgs string
	var allRecordedCalls []protocol.RecordedToolCall
	for _, b := range respParsed.Content {
		if b.Type == "tool_use" && b.Name != "" {
			canon := policy.CanonicalizeJSON(string(b.Input))
			if firstToolName == "" {
				firstToolName = b.Name
				firstToolArgs = canon
			}
			allRecordedCalls = append(allRecordedCalls, protocol.RecordedToolCall{
				ID:   b.ID,
				Name: b.Name,
				Args: canon,
			})
		}
	}

	turnStatus := "ok"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:               runID,
		ParentRunID:         parentRunID,
		Tenant:              tenant,
		Agent:               agent,
		Env:                 env,
		Model:               modelUsed,
		PromptTokens:        promptTok,
		CacheCreationTokens: cacheCreateTok,
		CacheReadTokens:     cacheReadTok,
		CompletionTokens:    compTok,
		CostUSD:             costUSD,
		LatencyMs:           time.Since(start).Milliseconds(),
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		ToolCalls:        allRecordedCalls,
		PromptPreview:    llmwire.ExtractPromptPreview(forwardBody, "anthropic", llmwire.DefaultPayloadPreviewLimit),
		ResponsePreview:  llmwire.ExtractResponsePreview(respBytes, upstreamResp.StatusCode, "anthropic", llmwire.DefaultPayloadPreviewLimit),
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
			out := p.resolveToolApproval(r.Context(), runID, tenant, agent, modelUsed, blk.Name, argsStr, tDec.Rule, false)
			if !out.allowed {
				writeTripError(w, out.trip)
				return
			}
			if out.editedArgs != "" {
				rewritten, ok := rewriteAnthropicToolUseInput(editedBody, bi, out.editedArgs)
				if !ok {
					writeTripError(w, editApplyFailedError(runID, blk.Name))
					return
				}
				editedBody = rewritten
				bodyModified = true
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

type mcpRequest = llmwire.MCPRequest

func (p *Proxy) handleMCP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, parentRunID, tenant, agent, env := extractHeadersWithParent(r)
	w.Header().Set("X-Fusebox-Run-Id", runID)

	rawBody, err := readBoundedBody(r.Body, maxProxyBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": map[string]any{"code": "payload_too_large", "message": "MCP request body exceeds 16 MiB limit"}})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "failed to read MCP request"}})
		return
	}

	_, trip := p.engine.CheckPreRequest(fuses.PreRequestInput{
		RunID:       runID,
		ParentRunID: parentRunID,
		Tenant:      tenant,
		Agent:       agent,
		Env:         env,
		Model:       "mcp",
		RawBody:     string(rawBody),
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

		// Local no-write rehearsal mode: evaluate active policy, withhold external write dispatch,
		// and return a structured JSON-RPC 2.0 rehearsal reply unless tool is explicitly allowlisted.
		if p.cfg.RehearsalMode && !mcpguard.MatchesAny(toolName, p.cfg.RehearsalAllowTools) {
			pol, _ := p.engine.Policy()
			effPol := policy.ResolveForContext(pol, agent, tenant, env)
			wouldAction, matchedRule := policy.EvaluateToolCall(effPol, toolName, argsStr)
			ruleNote := ""
			if matchedRule != nil && matchedRule.Name != "" {
				ruleNote = " (" + matchedRule.Name + ")"
			}
			msg := fmt.Sprintf("Rehearsed MCP %s without dispatch (active policy: %s%s)", toolName, wouldAction, ruleNote)
			ev := p.engine.RecordTurn(fuses.TurnRecordInput{
				RunID:       runID,
				ParentRunID: parentRunID,
				Tenant:      tenant,
				Agent:       agent,
				Env:         env,
				Model:       "mcp",
				LatencyMs:   time.Since(start).Milliseconds(),
				ToolName:    toolName,
				ToolArgs:    argsStr,
				Kind:        "tool_call",
				Status:      "rehearsed",
				Message:     msg,
			})
			p.emitRunToCloud(runID, &ev)
			w.Header().Set("X-Fusebox-Decision", "REHEARSED")
			writeJSON(w, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      parsed.ID,
				"result": map[string]any{
					"content": []map[string]any{
						{
							"type": "text",
							"text": fmt.Sprintf("[FUSEBOX REHEARSAL — NOT EXECUTED] Would call %s with %s (active policy: %s%s)", toolName, argsStr, wouldAction, ruleNote),
						},
					},
					"_fusebox_rehearsal": true,
					"would_policy":       wouldAction,
				},
			})
			return
		}

		tDec, tTrip := p.engine.CheckToolCall(runID, tenant, agent, "", toolName, argsStr)
		if tTrip != nil {
			p.emitRunToCloud(runID, nil)
			writeTripError(w, tTrip)
			return
		}
		if tDec.Action == "require_approval" {
			out := p.resolveToolApproval(r.Context(), runID, tenant, agent, "mcp", toolName, argsStr, tDec.Rule, true)
			if !out.allowed {
				writeTripError(w, out.trip)
				return
			}
			if out.editedArgs != "" {
				rewritten, ok := rewriteMCPArguments(forwardBody, out.editedArgs)
				if !ok {
					writeTripError(w, editApplyFailedError(runID, toolName))
					return
				}
				forwardBody = rewritten
				argsStr = out.editedArgs
				w.Header().Set("X-Fusebox-Args-Edited", "true")
			}
		}
	}

	upstreamResp, err := p.forwardProviderUpstream(r.Context(), r, "mcp", "/mcp", forwardBody)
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

	// MCP tools/list SHA-256 schema drift pinning (fusebox.lock) and context-saving allowlist dieting.
	if parsed.Method == "tools/list" && upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		if strings.TrimSpace(p.cfg.MCPLockFile) != "" {
			drift, lockErr := mcpguard.VerifyOrUpdateLock(respBytes, p.cfg.MCPLockFile, p.cfg.MCPLockUpdate)
			if lockErr != nil {
				p.mcpGuardMu.Lock()
				p.lastMCPLockStatus = "error: " + lockErr.Error()
				p.mcpGuardMu.Unlock()
				writeTripError(w, &fuses.TripError{
					HTTPStatus: http.StatusConflict,
					Code:       protocol.ErrCodeMCPSchemaDrift,
					Fuse:       "blast_radius",
					RunID:      runID,
					Rule:       "mcp-lockfile",
					Message:    fmt.Sprintf("MCP lockfile verification failed: %v", lockErr),
				})
				return
			}
			if drift.HasDrift() {
				p.mcpGuardMu.Lock()
				p.lastMCPLockStatus = "DRIFT BLOCKED (" + drift.Summary() + ")"
				p.mcpGuardMu.Unlock()
				writeTripError(w, &fuses.TripError{
					HTTPStatus: http.StatusConflict,
					Code:       protocol.ErrCodeMCPSchemaDrift,
					Fuse:       "blast_radius",
					RunID:      runID,
					Rule:       "mcp-lockfile",
					Message:    fmt.Sprintf("Blocked MCP tools/list schema drift against %s (%s)", p.cfg.MCPLockFile, drift.Summary()),
				})
				return
			}
			p.mcpGuardMu.Lock()
			if drift.Updated {
				p.lastMCPLockStatus = fmt.Sprintf("updated (%d tools pinned)", drift.ToolCount)
			} else {
				p.lastMCPLockStatus = fmt.Sprintf("verified (%d tools)", drift.ToolCount)
			}
			p.mcpGuardMu.Unlock()
		}
		if len(p.cfg.MCPAllowTools) > 0 {
			if slimmed, diet, dietErr := mcpguard.FilterToolsList(respBytes, p.cfg.MCPAllowTools); dietErr == nil && diet.OriginalTools > 0 {
				respBytes = slimmed
				p.mcpGuardMu.Lock()
				cp := diet
				p.lastMCPDiet = &cp
				p.mcpGuardMu.Unlock()
				w.Header().Set("X-Fusebox-MCP-Tools-Filtered", fmt.Sprintf("%d/%d", diet.AllowedTools, diet.OriginalTools))
			}
		}
	}

	mcpStatus := "ok"
	if upstreamResp.StatusCode >= 400 {
		mcpStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
	} else if llmwire.IsMCPErrorResponse(respBytes) {
		mcpStatus = "mcp_error"
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:       runID,
		ParentRunID: parentRunID,
		Tenant:      tenant,
		Agent:       agent,
		Env:         env,
		Model:       "mcp",
		LatencyMs:   time.Since(start).Milliseconds(),
		ToolName:    toolName,
		ToolArgs:    argsStr,
		ToolOutput:  truncateStr(string(respBytes), 400),
		Kind:        "tool_call",
		Status:      mcpStatus,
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

type approvalOutcome struct {
	allowed    bool
	editedArgs string
	trip       *fuses.TripError
}

func (p *Proxy) resolveToolApproval(ctx context.Context, runID, tenant, agent, model, toolName, argsJSON string, rule *policy.ToolRule, isMCP bool) approvalOutcome {
	// Push the hold state immediately so the Control Plane UI shows the run in HOLD.
	p.emitRunToCloud(runID, nil)

	ruleName := ""
	reason := "Requires operator approval"
	if isMCP {
		reason = "MCP tool call requires operator approval"
	}
	if rule != nil {
		ruleName = rule.Name
		if rule.Reason != "" {
			reason = rule.Reason
		}
	}
	canonicalArgs := policy.CanonicalizeJSON(argsJSON)

	approvalDec, err := p.requestAndWaitApproval(ctx, ApprovalRequest{
		ID:           "apr-" + randomHex(6),
		RunID:        runID,
		Tenant:       tenant,
		Agent:        agent,
		RuleName:     ruleName,
		ToolName:     toolName,
		OriginalArgs: canonicalArgs,
		Reason:       reason,
	})
	if err != nil || approvalDec.Decision == "expired" {
		if errors.Is(err, errCloudApproval) {
			tripErr := &fuses.TripError{
				HTTPStatus: http.StatusBadGateway,
				Code:       protocol.ErrCodeUpstreamError,
				Fuse:       "blast_radius",
				RunID:      runID,
				Rule:       ruleName,
				Tool:       toolName,
				Message:    err.Error(),
			}
			p.engine.SetRunStatus(runID, "tripped")
			p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
				Kind:     "approval_resolved",
				Model:    model,
				ToolName: toolName,
				ToolArgs: canonicalArgs,
				Rule:     ruleName,
				Status:   "error",
				Message:  tripErr.Message,
			})
			p.emitRunToCloud(runID, nil)
			return approvalOutcome{allowed: false, trip: tripErr}
		}

		msg := "Approval request timed out or was canceled"
		if isMCP {
			msg = "MCP approval request timed out or was canceled"
		}
		tripErr := &fuses.TripError{
			HTTPStatus: http.StatusForbidden,
			Code:       protocol.ErrCodePolicyDenied,
			Fuse:       "blast_radius",
			RunID:      runID,
			Rule:       ruleName,
			Tool:       toolName,
			Message:    msg,
		}
		p.engine.SetRunStatus(runID, "tripped")
		p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
			Kind:     "approval_resolved",
			Model:    model,
			ToolName: toolName,
			ToolArgs: canonicalArgs,
			Rule:     ruleName,
			Status:   "expired",
			Message:  tripErr.Message,
		})
		p.emitRunToCloud(runID, nil)
		return approvalOutcome{allowed: false, trip: tripErr}
	}

	switch approvalDec.Decision {
	case "approve":
		p.engine.SetRunStatus(runID, "closed")
		prefix := "Approved"
		if isMCP {
			prefix = "Approved MCP tool call"
		}
		p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
			Kind:     "approval_resolved",
			Model:    model,
			ToolName: toolName,
			ToolArgs: canonicalArgs,
			Rule:     ruleName,
			Status:   "approved",
			Message:  formatApprovalMessage(prefix, approvalDec),
		})
		return approvalOutcome{allowed: true}

	case "approve_edited":
		newArgs, err := policy.ValidateJSONObject(approvalDec.EditedArgs)
		if err != nil {
			p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
				Kind:     "approval_resolved",
				Model:    model,
				ToolName: toolName,
				ToolArgs: canonicalArgs,
				Rule:     ruleName,
				Status:   "edit_invalid",
				Message:  fmt.Sprintf("Rejected malformed edited_args (failed closed): %v", err),
			})
			return approvalOutcome{
				allowed: false,
				trip:    editApplyFailedError(runID, toolName),
			}
		}
		if origAmt, ok1 := policy.ExtractNumericField(argsJSON, "amount_usd"); ok1 {
			if newAmt, ok2 := policy.ExtractNumericField(newArgs, "amount_usd"); ok2 && origAmt > newAmt {
				p.engine.AddEstimatedSavings(runID, origAmt-newAmt)
			}
		}
		p.engine.SetRunStatus(runID, "closed")
		prefix := "Approved with edited arguments"
		if isMCP {
			prefix = "Approved MCP tool call with edited arguments"
		}
		p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
			Kind:     "approval_resolved",
			Model:    model,
			ToolName: toolName,
			ToolArgs: newArgs,
			Rule:     ruleName,
			Status:   "approved_edited",
			Message:  formatApprovalMessage(prefix, approvalDec),
		})
		return approvalOutcome{allowed: true, editedArgs: newArgs}

	case "kill_run":
		killReason := "Killed by operator during approval review"
		if isMCP {
			killReason = "Killed by operator during MCP approval review"
		}
		p.engine.KillRun(runID, killReason)
		p.emitRunToCloud(runID, nil)
		return approvalOutcome{
			allowed: false,
			trip: &fuses.TripError{
				HTTPStatus: 423,
				Code:       protocol.ErrCodeCircuitKilled,
				Fuse:       "kill_switch",
				RunID:      runID,
				Message:    "Circuit manually tripped by operator",
			},
		}

	default: // "deny"
		if origAmt, ok := policy.ExtractNumericField(argsJSON, "amount_usd"); ok && origAmt > 0 {
			p.engine.AddEstimatedSavings(runID, origAmt)
		}
		p.engine.SetRunStatus(runID, "tripped")
		p.engine.RecordEvent(runID, tenant, agent, fuses.TraceEvent{
			Kind:     "approval_resolved",
			Model:    model,
			ToolName: toolName,
			ToolArgs: canonicalArgs,
			Rule:     ruleName,
			Status:   "denied",
			Message:  formatApprovalMessage("Denied by operator", approvalDec),
		})
		p.emitRunToCloud(runID, nil)
		denyMsg := fmt.Sprintf("Tool call %s denied by operator (%s)", toolName, ruleName)
		if isMCP {
			denyMsg = fmt.Sprintf("MCP tool call %s denied by operator (%s)", toolName, ruleName)
		}
		return approvalOutcome{
			allowed: false,
			trip: &fuses.TripError{
				HTTPStatus: http.StatusForbidden,
				Code:       protocol.ErrCodePolicyDenied,
				Fuse:       "blast_radius",
				RunID:      runID,
				Rule:       ruleName,
				Tool:       toolName,
				Message:    denyMsg,
			},
		}
	}
}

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
	regReq.Header.Set(protocol.HeaderProxyID, p.proxyID)
	p.attachCloudAuth(regReq)
	regResp, err := p.cloudClient.Do(regReq)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return ApprovalDecision{Decision: "expired"}, err
		}
		return ApprovalDecision{}, fmt.Errorf("%w: cloud approval registration failed: %v", errCloudApproval, err)
	}
	if regResp.StatusCode < 200 || regResp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(regResp.Body, 4096))
		regResp.Body.Close()
		if regResp.StatusCode == http.StatusUnauthorized || regResp.StatusCode == http.StatusForbidden {
			return ApprovalDecision{}, fmt.Errorf("%w: cloud authentication failed (HTTP %d): check --api-key / FUSEBOX_API_KEY: %s", errCloudApproval, regResp.StatusCode, strings.TrimSpace(string(errBody)))
		}
		return ApprovalDecision{}, fmt.Errorf("%w: cloud approval registration failed (HTTP %d): %s", errCloudApproval, regResp.StatusCode, strings.TrimSpace(string(errBody)))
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
	waitReq.Header.Set(protocol.HeaderProxyID, p.proxyID)
	p.attachCloudAuth(waitReq)
	waitResp, err := p.cloudClient.Do(waitReq)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return ApprovalDecision{Decision: "expired"}, err
		}
		return ApprovalDecision{}, fmt.Errorf("%w: cloud approval wait failed: %v", errCloudApproval, err)
	}
	defer waitResp.Body.Close()

	if waitResp.StatusCode < 200 || waitResp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(waitResp.Body, 4096))
		if waitResp.StatusCode == http.StatusUnauthorized || waitResp.StatusCode == http.StatusForbidden {
			return ApprovalDecision{}, fmt.Errorf("%w: cloud authentication failed (HTTP %d): check --api-key / FUSEBOX_API_KEY: %s", errCloudApproval, waitResp.StatusCode, strings.TrimSpace(string(errBody)))
		}
		return ApprovalDecision{}, fmt.Errorf("%w: cloud approval wait failed (HTTP %d): %s", errCloudApproval, waitResp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var dec ApprovalDecision
	if err := json.NewDecoder(waitResp.Body).Decode(&dec); err != nil {
		return ApprovalDecision{}, fmt.Errorf("%w: failed to decode cloud approval response: %v", errCloudApproval, err)
	}
	if strings.TrimSpace(dec.Decision) == "" {
		return ApprovalDecision{}, fmt.Errorf("%w: cloud approval returned empty decision", errCloudApproval)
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

func (p *Proxy) upstreamURLFor(provider string) string {
	switch provider {
	case "anthropic":
		if p.cfg.AnthropicUpstreamURL != "" {
			return p.cfg.AnthropicUpstreamURL
		}
	case "gemini", "google":
		if p.cfg.GeminiUpstreamURL != "" {
			return p.cfg.GeminiUpstreamURL
		}
	case "openai":
		if p.cfg.OpenAIUpstreamURL != "" {
			return p.cfg.OpenAIUpstreamURL
		}
	case "mcp":
		if p.cfg.MCPUpstreamURL != "" {
			return p.cfg.MCPUpstreamURL
		}
	}
	return p.cfg.UpstreamURL
}

func (p *Proxy) forwardUpstream(ctx context.Context, orig *http.Request, path string, body []byte) (*http.Response, error) {
	provider := "openai"
	if strings.HasPrefix(path, "/v1/messages") {
		provider = "anthropic"
	} else if strings.Contains(path, "/models/") {
		provider = "gemini"
	}
	return p.forwardProviderUpstream(ctx, orig, provider, path, body)
}

func editApplyFailedError(runID, toolName string) *fuses.TripError {
	return &fuses.TripError{
		HTTPStatus: http.StatusUnprocessableEntity,
		Code:       "fusebox_edit_apply_failed",
		Fuse:       "blast_radius",
		RunID:      runID,
		Tool:       toolName,
		Message:    fmt.Sprintf("Approved edited arguments for %s could not be applied; request failed closed and original payload was not forwarded", toolName),
	}
}

var proxyHopByHopHeaders = map[string]struct{}{
	"connection":          {},
	"keep-alive":          {},
	"proxy-authenticate":  {},
	"proxy-authorization": {},
	"te":                  {},
	"trailers":            {},
	"transfer-encoding":   {},
	"upgrade":             {},
}

func (p *Proxy) forwardProviderUpstream(ctx context.Context, orig *http.Request, provider, path string, body []byte) (*http.Response, error) {
	base := p.upstreamURLFor(provider)
	targetURL := base + path
	if provider == "mcp" {
		if u, err := url.Parse(base); err == nil && u.Path != "" && u.Path != "/" {
			targetURL = base
		}
	}
	if orig != nil && orig.URL != nil && orig.URL.RawQuery != "" {
		targetURL += "?" + orig.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if orig != nil {
		connTokens := make(map[string]struct{})
		for _, connVal := range orig.Header.Values("Connection") {
			for _, field := range strings.Split(connVal, ",") {
				if f := strings.ToLower(strings.TrimSpace(field)); f != "" {
					connTokens[f] = struct{}{}
				}
			}
		}
		for k, vals := range orig.Header {
			lk := strings.ToLower(k)
			if strings.HasPrefix(lk, "x-fusebox-") || lk == "host" || lk == "content-length" || lk == "cookie" || lk == "accept-encoding" {
				continue
			}
			if _, hop := proxyHopByHopHeaders[lk]; hop {
				continue
			}
			if _, connHdr := connTokens[lk]; connHdr {
				continue
			}
			for _, v := range vals {
				if v != "" {
					req.Header.Add(k, v)
				}
			}
		}
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return p.client.Do(req)
}

func rewriteTopLevelModel(raw []byte, newModel string) ([]byte, bool) {
	return llmwire.RewriteTopLevelModel(raw, newModel)
}

func rewriteOpenAIToolCallArgs(raw []byte, choiceIdx, toolIdx int, newArgsJSON string) ([]byte, bool) {
	return llmwire.RewriteOpenAIToolCallArgs(raw, choiceIdx, toolIdx, newArgsJSON)
}

func rewriteAnthropicToolUseInput(raw []byte, blockIdx int, newArgsJSON string) ([]byte, bool) {
	return llmwire.RewriteAnthropicToolUseInput(raw, blockIdx, newArgsJSON)
}

func rewriteMCPArguments(raw []byte, newArgsJSON string) ([]byte, bool) {
	return llmwire.RewriteMCPArguments(raw, newArgsJSON)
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
	llmwire.CopyUpstreamHeaders(w, src)
}

func writeTripError(w http.ResponseWriter, trip *fuses.TripError) {
	llmwire.WriteTripError(w, trip)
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
