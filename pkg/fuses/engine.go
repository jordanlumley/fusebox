package fuses

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jordanlumley/fusebox/pkg/audit"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/pricing"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

// Type aliases onto pkg/protocol so OSS and Cloud share identical wire types.
type (
	TraceEvent     = protocol.TraceEvent
	RunSummary     = protocol.RunSummary
	TripError      = protocol.ErrorBody
	TenantFinOps   = protocol.TenantFinOps
	FinOpsResponse = protocol.FinOpsResponse
)

// Sentinel errors re-exported from pkg/protocol for errors.Is checks.
var (
	ErrBudgetTripped = protocol.ErrBudgetTripped
	ErrLoopDetected  = protocol.ErrLoopDetected
	ErrPolicyDenied  = protocol.ErrPolicyDenied
	ErrCircuitKilled = protocol.ErrCircuitKilled
)

// ToolCallInput describes a tool invocation extracted from history, LLM response, or MCP.
type ToolCallInput struct {
	ID       string
	Name     string
	ArgsJSON string
}

// PreRequestInput carries metadata for pre-dispatch fuse evaluation.
type PreRequestInput struct {
	RunID            string
	ParentRunID      string
	Tenant           string
	Agent            string
	Env              string
	Model            string
	RawBody          string
	HistoryToolCalls []ToolCallInput
}

// PreRequestDecision summarizes pre-dispatch evaluation results.
type PreRequestDecision struct {
	EffectiveModel string
	Downgraded     bool
	DowngradeFrom  string
}

// ToolDecision indicates how the proxy should handle an intercepted tool call.
type ToolDecision struct {
	Action string // "allow" | "deny" | "require_approval"
	Rule   *policy.ToolRule
}

// TurnRecordInput captures completed turn accounting metrics.
type TurnRecordInput struct {
	RunID               string
	ParentRunID         string
	Tenant              string
	Agent               string
	Env                 string
	Model               string
	PromptTokens        int
	CacheCreationTokens int
	CacheReadTokens     int
	CompletionTokens    int
	CostUSD             float64
	LatencyMs           int64
	ToolName            string
	ToolArgs            string
	ToolOutput          string
	ToolCalls           []protocol.RecordedToolCall
	PromptPreview       string
	ResponsePreview     string
	Kind                string
	Status              string
	Message             string
}

type spendSample struct {
	at  time.Time
	usd float64
}

type toolCallRecord struct {
	toolName      string
	argsHash      string
	canonicalArgs string
	tokens        map[string]struct{}
}

type runState struct {
	summary           RunSummary
	spentWindow       []spendSample
	toolRing          []toolCallRecord
	seenToolCallIDs   map[string]struct{}
	seenHistoryCounts int
	hardTripped       bool
	trippedHTTPStatus int
	trippedCode       string
	reservations      map[string]float64
	reservedUSD       float64
	resSeq            int64
	lastActive        time.Time
}

type tenantState struct {
	spentUSD         float64
	monthlySpentUSD  float64
	monthlyResetYM   string
	models           map[string]float64
	agentSpend       map[string]float64
}

// Engine implements the thread-safe in-memory 3-Fuse Circuit-Breaker Engine.
type Engine struct {
	mu            sync.RWMutex
	policy        policy.Policy
	policyVersion int
	globalKilled  bool
	capabilities  []string
	runs          map[string]*runState
	tenants       map[string]*tenantState
	ledger        *audit.Ledger
	nowFn         func() time.Time
}

const toolRingCapacity = 32

var (
	reAnthropicKey = regexp.MustCompile(`\bsk-ant-(?:api\d{2}|admin\d{2})-[A-Za-z0-9_-]{20,}\b`)
	reOpenAIKey    = regexp.MustCompile(`\bsk-(?:(?:proj|svcacct|admin)-[A-Za-z0-9_-]{20,}|[A-Za-z0-9]{20,})\b`)
	reStripeKey    = regexp.MustCompile(`\b(?:sk|rk)[_-](?:live|test)[_-][A-Za-z0-9]{12,}\b`)
	reAWSKey       = regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`)
	reGitHubKey    = regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{12,}\b`)
	rePEMKey       = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)
	reSSN          = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	reCreditCard   = regexp.MustCompile(`\b(?:\d[ -]*?){13,19}\b`)
	reTokenSplit   = regexp.MustCompile(`[a-z0-9_]+`)
	customDLPCache sync.Map // map[string]*regexp.Regexp
)

// DefaultTenantPlans provides plan MRR benchmarks for FinOps margin views.
var DefaultTenantPlans = map[string]float64{
	"acme-corp": 499.00,
	"globex":    299.00,
	"initech":   199.00,
	"soylent":   399.00,
	"default":   99.00,
}

// NewEngine creates a new 3-Fuse engine with the given policy and optional audit ledger.
func NewEngine(p policy.Policy, ledger *audit.Ledger) *Engine {
	if ledger == nil {
		ledger, _ = audit.NewLedger("")
	}
	return &Engine{
		policy:        p,
		policyVersion: 1,
		runs:          make(map[string]*runState),
		tenants:       make(map[string]*tenantState),
		ledger:        ledger,
		nowFn:         time.Now,
	}
}

// SetClock overrides the internal clock (useful for deterministic velocity window tests).
func (e *Engine) SetClock(fn func() time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if fn != nil {
		e.nowFn = fn
	}
}

// Ledger returns the attached audit ledger.
func (e *Engine) Ledger() *audit.Ledger {
	return e.ledger
}

// Policy returns the active policy and version.
func (e *Engine) Policy() (policy.Policy, int) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.policy, e.policyVersion
}

// UpdatePolicy hot-swaps the active policy and bumps version (or sets an explicit version if > 0).
func (e *Engine) UpdatePolicy(p policy.Policy, version int) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.policy = p
	if version > 0 {
		e.policyVersion = version
	} else {
		e.policyVersion++
	}
	return e.policyVersion
}

// SetCapabilities records the active capability flags synced from fusebox-cloud.
func (e *Engine) SetCapabilities(caps []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := make([]string, len(caps))
	copy(cp, caps)
	e.capabilities = cp
}

// Capabilities returns a copy of the synced capability flags.
func (e *Engine) Capabilities() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	cp := make([]string, len(e.capabilities))
	copy(cp, e.capabilities)
	return cp
}

// SetGlobalKilled sets the Global Master Breaker state.
func (e *Engine) SetGlobalKilled(killed bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.globalKilled = killed
}

// IsGlobalKilled returns true when the Global Master Breaker is engaged.
func (e *Engine) IsGlobalKilled() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.globalKilled
}

func looksLikeOpenAIKey(token string) bool {
	if strings.HasPrefix(token, "sk-proj-") || strings.HasPrefix(token, "sk-svcacct-") || strings.HasPrefix(token, "sk-admin-") {
		return true
	}
	body := strings.TrimPrefix(token, "sk-")
	hasLetter := false
	hasUpperOrDigit := false
	for i := 0; i < len(body); i++ {
		c := body[i]
		if c >= 'a' && c <= 'z' {
			hasLetter = true
		} else if c >= 'A' && c <= 'Z' {
			hasLetter = true
			hasUpperOrDigit = true
		} else if c >= '0' && c <= '9' {
			hasUpperOrDigit = true
		}
	}
	return hasLetter && hasUpperOrDigit
}

func passesLuhn(candidate string) bool {
	var digits []int
	for i := 0; i < len(candidate); i++ {
		c := candidate[i]
		if c >= '0' && c <= '9' {
			digits = append(digits, int(c-'0'))
		}
	}
	if len(digits) < 13 || len(digits) > 19 {
		return false
	}
	// Avoid false positives on all-zero or monotonic sequences.
	allSame := true
	for i := 1; i < len(digits); i++ {
		if digits[i] != digits[0] {
			allSame = false
			break
		}
	}
	if allSame {
		return false
	}
	sum := 0
	double := false
	for i := len(digits) - 1; i >= 0; i-- {
		d := digits[i]
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

func compileCustomDLP(pattern string) (*regexp.Regexp, error) {
	if cached, ok := customDLPCache.Load(pattern); ok {
		return cached.(*regexp.Regexp), nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	customDLPCache.Store(pattern, re)
	return re, nil
}

// ScanSecrets inspects outbound text for credential and private key leaks.
func ScanSecrets(text string) (bool, string) {
	return ScanSecretsWithPatterns(text, nil)
}

// ScanSecretsWithPatterns inspects outbound text for built-in credentials, Luhn-valid
// credit cards, and any custom block-action DLP regex patterns.
func ScanSecretsWithPatterns(text string, custom []policy.DLPPattern) (bool, string) {
	if text == "" {
		return false, ""
	}
	if rePEMKey.MatchString(text) {
		return true, "pem_private_key"
	}
	if reAnthropicKey.MatchString(text) {
		return true, "anthropic_api_key"
	}
	if reAWSKey.MatchString(text) {
		return true, "aws_access_key"
	}
	if reStripeKey.MatchString(text) {
		return true, "stripe_secret_key"
	}
	if reGitHubKey.MatchString(text) {
		return true, "github_token"
	}
	for _, m := range reOpenAIKey.FindAllString(text, -1) {
		if looksLikeOpenAIKey(m) {
			return true, "openai_api_key"
		}
	}
	for _, m := range reCreditCard.FindAllString(text, -1) {
		if passesLuhn(m) {
			return true, "credit_card"
		}
	}
	for _, pat := range custom {
		if strings.TrimSpace(pat.Pattern) == "" {
			continue
		}
		action := strings.ToLower(strings.TrimSpace(pat.Action))
		if action != "" && action != "block" {
			continue
		}
		re, err := compileCustomDLP(pat.Pattern)
		if err != nil {
			continue
		}
		if re.MatchString(text) {
			name := strings.TrimSpace(pat.Name)
			if name == "" {
				name = "custom_dlp"
			}
			return true, name
		}
	}
	return false, ""
}

// RedactSensitive strips secrets and SSNs from text before storing in logs/traces.
func RedactSensitive(text string) string {
	return RedactSensitiveWithPatterns(text, nil)
}

// RedactSensitiveWithPatterns strips built-in secrets, SSNs, Luhn-valid credit cards,
// and custom DLP patterns before storing text in traces/logs.
func RedactSensitiveWithPatterns(text string, custom []policy.DLPPattern) string {
	if text == "" {
		return text
	}
	out := rePEMKey.ReplaceAllString(text, "[REDACTED:PEM_KEY]")
	out = reAnthropicKey.ReplaceAllString(out, "[REDACTED:ANTHROPIC_KEY]")
	out = reAWSKey.ReplaceAllString(out, "[REDACTED:AWS_KEY]")
	out = reStripeKey.ReplaceAllString(out, "[REDACTED:STRIPE_KEY]")
	out = reGitHubKey.ReplaceAllString(out, "[REDACTED:GITHUB_TOKEN]")
	out = reOpenAIKey.ReplaceAllStringFunc(out, func(m string) string {
		if looksLikeOpenAIKey(m) {
			return "[REDACTED:OPENAI_KEY]"
		}
		return m
	})
	out = reCreditCard.ReplaceAllStringFunc(out, func(m string) string {
		if passesLuhn(m) {
			return "[REDACTED:CARD]"
		}
		return m
	})
	out = reSSN.ReplaceAllString(out, "[REDACTED:SSN]")
	for _, pat := range custom {
		if strings.TrimSpace(pat.Pattern) == "" {
			continue
		}
		re, err := compileCustomDLP(pat.Pattern)
		if err != nil {
			continue
		}
		label := strings.ToUpper(strings.TrimSpace(pat.Name))
		if label == "" {
			label = "CUSTOM"
		}
		out = re.ReplaceAllLiteralString(out, "[REDACTED:"+label+"]")
	}
	return out
}

func inferModelProvider(model string) string {
	m := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.HasPrefix(m, "claude"):
		return "anthropic"
	case strings.HasPrefix(m, "gemini"):
		return "google"
	default:
		return "openai"
	}
}

func resolveProviderFallback(currentModel string, cfg policy.TenantDowngradeConfig) string {
	provider := inferModelProvider(currentModel)
	if len(cfg.ProviderFallbacks) > 0 {
		fb := strings.TrimSpace(cfg.ProviderFallbacks[provider])
		if fb == "" && provider == "google" {
			fb = strings.TrimSpace(cfg.ProviderFallbacks["gemini"])
		}
		if fb != "" && inferModelProvider(fb) == provider {
			return fb
		}
		return ""
	}
	// Legacy single FallbackModel: only apply if same provider to avoid sending
	// e.g. gpt-4o-mini to api.anthropic.com.
	fb := strings.TrimSpace(cfg.FallbackModel)
	if fb != "" && inferModelProvider(fb) == provider {
		return fb
	}
	return ""
}

func (e *Engine) getOrCreateRunLocked(runID, tenant, agent, model string) *runState {
	if tenant == "" {
		tenant = "default"
	}
	if agent == "" {
		agent = "unnamed-agent"
	}
	now := e.nowFn().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	rs, ok := e.runs[runID]
	if !ok {
		rs = &runState{
			summary: RunSummary{
				RunID:     runID,
				Tenant:    tenant,
				Agent:     agent,
				Model:     model,
				Status:    "closed",
				StartedAt: nowStr,
				UpdatedAt: nowStr,
				Events:    []TraceEvent{},
			},
			seenToolCallIDs: make(map[string]struct{}),
			lastActive:      now,
		}
		e.runs[runID] = rs
	} else {
		if model != "" {
			rs.summary.Model = model
		}
		if tenant != "" && rs.summary.Tenant == "default" {
			rs.summary.Tenant = tenant
		}
		if agent != "" && rs.summary.Agent == "unnamed-agent" {
			rs.summary.Agent = agent
		}
		rs.summary.UpdatedAt = nowStr
		rs.lastActive = now
	}
	if _, ok := e.tenants[rs.summary.Tenant]; !ok {
		e.tenants[rs.summary.Tenant] = &tenantState{
			models:     make(map[string]float64),
			agentSpend: make(map[string]float64),
		}
	}
	return rs
}

func (e *Engine) appendEventLocked(rs *runState, ev TraceEvent, auditKind, auditAction string) TraceEvent {
	if ev.Timestamp == "" {
		ev.Timestamp = e.nowFn().UTC().Format(time.RFC3339Nano)
	}
	if ev.Turn == 0 {
		ev.Turn = rs.summary.Turns
		if ev.Turn == 0 {
			ev.Turn = 1
		}
	}
	effPolicy := policy.ResolveForContext(e.policy, rs.summary.Agent, rs.summary.Tenant, rs.summary.Env)
	if effPolicy.DLP.RedactPIIInLogs {
		custom := effPolicy.DLP.CustomPatterns
		ev.Message = RedactSensitiveWithPatterns(ev.Message, custom)
		ev.ToolArgs = RedactSensitiveWithPatterns(ev.ToolArgs, custom)
		ev.ToolOutput = RedactSensitiveWithPatterns(ev.ToolOutput, custom)
		ev.PromptPreview = RedactSensitiveWithPatterns(ev.PromptPreview, custom)
		ev.ResponsePreview = RedactSensitiveWithPatterns(ev.ResponsePreview, custom)
		for i := range ev.ToolCalls {
			ev.ToolCalls[i].Args = RedactSensitiveWithPatterns(ev.ToolCalls[i].Args, custom)
		}
	}

	if e.ledger != nil {
		entry, err := e.ledger.Append(audit.Entry{
			Timestamp: ev.Timestamp,
			RunID:     rs.summary.RunID,
			Tenant:    rs.summary.Tenant,
			Agent:     rs.summary.Agent,
			Kind:      auditKind,
			Action:    auditAction,
			Fuse:      ev.Fuse,
			Rule:      ev.Rule,
			ToolName:  ev.ToolName,
			Model:     ev.Model,
			CostUSD:   ev.CostUSD,
			Detail:    ev.Message,
		})
		if err == nil {
			ev.PrevHash = entry.PrevHash
			ev.EntryHash = entry.EntryHash
		}
	}

	rs.summary.Events = append(rs.summary.Events, ev)
	rs.summary.UpdatedAt = ev.Timestamp
	return ev
}

func (e *Engine) computeVelocityLocked(rs *runState, now time.Time) float64 {
	cutoff := now.Add(-60 * time.Second)
	pruned := rs.spentWindow[:0]
	var total float64
	for _, s := range rs.spentWindow {
		if !s.at.Before(cutoff) {
			pruned = append(pruned, s)
			total += s.usd
		}
	}
	rs.spentWindow = pruned
	total = roundUSD(total)
	rs.summary.VelocityUSDPerMin = total
	return total
}

// CheckPreRequest synchronously runs all pre-dispatch fuse checks (<0.2ms).
func (e *Engine) CheckPreRequest(in PreRequestInput) (PreRequestDecision, *TripError) {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := e.nowFn().UTC()
	rs := e.getOrCreateRunLocked(in.RunID, in.Tenant, in.Agent, in.Model)
	if in.Env != "" {
		rs.summary.Env = in.Env
	}
	if in.ParentRunID != "" && in.ParentRunID != in.RunID {
		rs.summary.ParentRunID = in.ParentRunID
	}
	dec := PreRequestDecision{EffectiveModel: in.Model}

	if e.globalKilled {
		trip := &TripError{
			HTTPStatus: 423,
			Code:       protocol.ErrCodeCircuitKilled,
			Fuse:       "kill_switch",
			RunID:      rs.summary.RunID,
			Message:    "Global master circuit breaker is engaged by operator",
		}
		e.appendEventLocked(rs, TraceEvent{
			Turn:    rs.summary.Turns + 1,
			Kind:    "fuse_trip",
			Model:   in.Model,
			Fuse:    trip.Fuse,
			Status:  "blocked",
			Message: trip.Message,
		}, "fuse_trip", "kill_switch")
		return dec, trip
	}

	if rs.summary.ParentRunID != "" {
		if parentRS, ok := e.runs[rs.summary.ParentRunID]; ok && parentRS.hardTripped {
			status := parentRS.trippedHTTPStatus
			code := parentRS.trippedCode
			if status == 0 {
				status = 402
				code = protocol.ErrCodeBudgetTripped
			}
			return dec, &TripError{
				HTTPStatus: status,
				Code:       code,
				Fuse:       parentRS.summary.TrippedFuse,
				RunID:      rs.summary.RunID,
				Tenant:     rs.summary.Tenant,
				SpentUSD:   roundUSD(parentRS.summary.SpentUSD),
				LimitUSD:   e.policy.Limits.MaxUSDPerRun,
				Message:    fmt.Sprintf("Parent run %s halted: %s", rs.summary.ParentRunID, parentRS.summary.TrippedReason),
			}
		}
	}

	if rs.hardTripped {
		status := rs.trippedHTTPStatus
		code := rs.trippedCode
		if status == 0 {
			status = 423
			code = protocol.ErrCodeCircuitKilled
		}
		return dec, &TripError{
			HTTPStatus: status,
			Code:       code,
			Fuse:       rs.summary.TrippedFuse,
			RunID:      rs.summary.RunID,
			Tenant:     rs.summary.Tenant,
			SpentUSD:   roundUSD(rs.summary.SpentUSD),
			LimitUSD:   e.policy.Limits.MaxUSDPerRun,
			Message:    rs.summary.TrippedReason,
		}
	}

	effPolicy := policy.ResolveForContext(e.policy, rs.summary.Agent, rs.summary.Tenant, rs.summary.Env)

	if effPolicy.DLP.BlockSecretsEgress {
		if matched, secretType := ScanSecretsWithPatterns(in.RawBody, effPolicy.DLP.CustomPatterns); matched {
			msg := fmt.Sprintf("Blocked outbound secret egress (%s) matching policy rule dlp-secret-egress", secretType)
			trip := &TripError{
				HTTPStatus: 403,
				Code:       protocol.ErrCodePolicyDenied,
				Fuse:       "blast_radius",
				RunID:      rs.summary.RunID,
				Rule:       "dlp-secret-egress",
				Tool:       "egress_dlp",
				Message:    msg,
			}
			// Recoverable refusal: reject this outbound secret without permanently bricking subsequent clean turns.
			e.recordRecoverableRefusalLocked(rs, trip, 0)
			e.appendEventLocked(rs, TraceEvent{
				Turn:    rs.summary.Turns + 1,
				Kind:    "dlp_redacted",
				Model:   in.Model,
				Fuse:    "blast_radius",
				Rule:    "dlp-secret-egress",
				Status:  "blocked",
				Message: msg,
			}, "dlp_blocked", "deny")
			return dec, trip
		}
	}

	lim := effPolicy.Limits
	velocity := e.computeVelocityLocked(rs, now)

	if lim.MaxTurnsPerRun > 0 && rs.summary.Turns >= lim.MaxTurnsPerRun {
		msg := fmt.Sprintf("Run %s exceeded max_turns_per_run (%d)", rs.summary.RunID, lim.MaxTurnsPerRun)
		trip := &TripError{
			HTTPStatus: 402,
			Code:       protocol.ErrCodeBudgetTripped,
			Fuse:       "spend_cap",
			RunID:      rs.summary.RunID,
			Tenant:     rs.summary.Tenant,
			SpentUSD:   roundUSD(rs.summary.SpentUSD),
			LimitUSD:   lim.MaxUSDPerRun,
			Message:    msg,
		}
		e.tripRunLocked(rs, trip, math.Max(lim.MaxUSDPerRun*3, 15.0))
		e.appendEventLocked(rs, TraceEvent{
			Turn:    rs.summary.Turns + 1,
			Kind:    "fuse_trip",
			Model:   in.Model,
			Fuse:    trip.Fuse,
			Status:  "tripped",
			Message: msg,
		}, "fuse_trip", "spend_cap")
		return dec, trip
	}

	if lim.MaxTokensPerRun > 0 && rs.summary.TotalTokens >= lim.MaxTokensPerRun {
		msg := fmt.Sprintf("Run %s exceeded max_tokens_per_run (%d)", rs.summary.RunID, lim.MaxTokensPerRun)
		trip := &TripError{
			HTTPStatus: 402,
			Code:       protocol.ErrCodeBudgetTripped,
			Fuse:       "spend_cap",
			RunID:      rs.summary.RunID,
			Tenant:     rs.summary.Tenant,
			SpentUSD:   roundUSD(rs.summary.SpentUSD),
			LimitUSD:   lim.MaxUSDPerRun,
			Message:    msg,
		}
		e.tripRunLocked(rs, trip, math.Max(lim.MaxUSDPerRun*3, 15.0))
		e.appendEventLocked(rs, TraceEvent{
			Turn:    rs.summary.Turns + 1,
			Kind:    "fuse_trip",
			Model:   in.Model,
			Fuse:    trip.Fuse,
			Status:  "tripped",
			Message: msg,
		}, "fuse_trip", "spend_cap")
		return dec, trip
	}

	estPromptTokens := pricing.EstimateTokensFromBytes(len(in.RawBody))
	estPromptCost := pricing.EstimateCostUSD(in.Model, estPromptTokens, 0)

	if lim.MaxUSDPerRun > 0 {
		budgetTarget := rs
		if rs.summary.ParentRunID != "" {
			if parentRS, ok := e.runs[rs.summary.ParentRunID]; ok {
				budgetTarget = parentRS
			}
		}
		if budgetTarget.summary.SpentUSD >= lim.MaxUSDPerRun || budgetTarget.summary.SpentUSD+estPromptCost > lim.MaxUSDPerRun {
			msg := fmt.Sprintf("Run %s exceeded max_usd_per_run ($%.2f)", budgetTarget.summary.RunID, lim.MaxUSDPerRun)
			trip := &TripError{
				HTTPStatus: 402,
				Code:       protocol.ErrCodeBudgetTripped,
				Fuse:       "spend_cap",
				RunID:      rs.summary.RunID,
				Tenant:     rs.summary.Tenant,
				SpentUSD:   roundUSD(budgetTarget.summary.SpentUSD),
				LimitUSD:   lim.MaxUSDPerRun,
				Message:    msg,
			}
			e.tripRunLocked(rs, trip, math.Max(lim.MaxUSDPerRun*4, 25.0))
			if budgetTarget != rs {
				e.tripRunLocked(budgetTarget, trip, 0)
			}
			e.appendEventLocked(rs, TraceEvent{
				Turn:    rs.summary.Turns + 1,
				Kind:    "fuse_trip",
				Model:   in.Model,
				Fuse:    trip.Fuse,
				Status:  "tripped",
				Message: msg,
			}, "fuse_trip", "spend_cap")
			return dec, trip
		}
	}

	if lim.MaxUSDPerMinute > 0 && velocity >= lim.MaxUSDPerMinute {
		msg := fmt.Sprintf("Run %s exceeded max_usd_per_minute ($%.2f/min, current $%.2f/min)", rs.summary.RunID, lim.MaxUSDPerMinute, velocity)
		trip := &TripError{
			HTTPStatus: 402,
			Code:       protocol.ErrCodeBudgetTripped,
			Fuse:       "spend_cap",
			RunID:      rs.summary.RunID,
			Tenant:     rs.summary.Tenant,
			SpentUSD:   roundUSD(velocity),
			LimitUSD:   lim.MaxUSDPerMinute,
			Message:    msg,
		}
		e.tripRunLocked(rs, trip, math.Max(lim.MaxUSDPerMinute*20, 25.0))
		e.appendEventLocked(rs, TraceEvent{
			Turn:    rs.summary.Turns + 1,
			Kind:    "fuse_trip",
			Model:   in.Model,
			Fuse:    trip.Fuse,
			Status:  "tripped",
			Message: msg,
		}, "fuse_trip", "velocity_cap")
		return dec, trip
	}

	if effPolicy.TenantDowngrade.Enabled && in.Model != "" {
		fallbackModel := resolveProviderFallback(in.Model, effPolicy.TenantDowngrade)
		ts := e.tenants[rs.summary.Tenant]
		curMonth := now.UTC().Format("2006-01")
		if ts != nil && ts.monthlyResetYM != curMonth {
			ts.monthlySpentUSD = 0
			ts.monthlyResetYM = curMonth
		}
		if fallbackModel != "" && ts != nil && effPolicy.TenantDowngrade.MonthlySpendThresholdUSD > 0 &&
			ts.monthlySpentUSD >= effPolicy.TenantDowngrade.MonthlySpendThresholdUSD &&
			in.Model != fallbackModel {
			dec.EffectiveModel = fallbackModel
			dec.Downgraded = true
			dec.DowngradeFrom = in.Model
			rs.summary.Model = dec.EffectiveModel
			e.appendEventLocked(rs, TraceEvent{
				Turn:    rs.summary.Turns + 1,
				Kind:    "llm_request",
				Model:   dec.EffectiveModel,
				Status:  "downgraded",
				Message: fmt.Sprintf("Tenant %s exceeded $%.2f monthly threshold; auto-downgraded %s -> %s", rs.summary.Tenant, effPolicy.TenantDowngrade.MonthlySpendThresholdUSD, in.Model, dec.EffectiveModel),
			}, "tenant_downgrade", "rewrite_model")
		}
	}

	if len(in.HistoryToolCalls) > rs.seenHistoryCounts {
		newCalls := in.HistoryToolCalls[rs.seenHistoryCounts:]
		rs.seenHistoryCounts = len(in.HistoryToolCalls)
		for _, tc := range newCalls {
			if tc.ID != "" {
				if _, seen := rs.seenToolCallIDs[tc.ID]; seen {
					continue
				}
				rs.seenToolCallIDs[tc.ID] = struct{}{}
			}
			if trip := e.recordAndCheckLoopLocked(rs, tc.Name, tc.ArgsJSON); trip != nil {
				return dec, trip
			}
		}
	}

	return dec, nil
}

// CheckToolCall runs Loop/Thrash detection AND Blast-Radius Policy evaluation on an intercepted tool call.
func (e *Engine) CheckToolCall(runID, tenant, agent, callID, toolName, argsJSON string) (ToolDecision, *TripError) {
	e.mu.Lock()
	defer e.mu.Unlock()

	rs := e.getOrCreateRunLocked(runID, tenant, agent, "")
	if callID != "" {
		rs.seenToolCallIDs[callID] = struct{}{}
	}

	if trip := e.recordAndCheckLoopLocked(rs, toolName, argsJSON); trip != nil {
		return ToolDecision{Action: "deny"}, trip
	}

	effPolicy := policy.ResolveForContext(e.policy, rs.summary.Agent, rs.summary.Tenant, rs.summary.Env)
	action, rule := policy.EvaluateToolCall(effPolicy, toolName, argsJSON)
	switch action {
	case "deny":
		ruleName := ""
		reason := fmt.Sprintf("Blocked tool %s by policy", toolName)
		if rule != nil {
			ruleName = rule.Name
			if rule.Reason != "" {
				reason = fmt.Sprintf("%s (rule %s)", rule.Reason, rule.Name)
			}
		}
		trip := &TripError{
			HTTPStatus: 403,
			Code:       protocol.ErrCodePolicyDenied,
			Fuse:       "blast_radius",
			RunID:      rs.summary.RunID,
			Rule:       ruleName,
			Tool:       toolName,
			Message:    reason,
		}
		saved := 0.0
		if amt, ok := policy.ExtractNumericField(argsJSON, "amount_usd"); ok && amt > 0 {
			saved = amt
		}
		// Recoverable refusal: block this tool call without permanently bricking clean follow-up turns.
		e.recordRecoverableRefusalLocked(rs, trip, saved)
		e.appendEventLocked(rs, TraceEvent{
			Turn:     rs.summary.Turns,
			Kind:     "fuse_trip",
			Model:    rs.summary.Model,
			ToolName: toolName,
			ToolArgs: policy.CanonicalizeJSON(argsJSON),
			Fuse:     "blast_radius",
			Rule:     ruleName,
			Status:   "denied",
			Message:  reason,
		}, "fuse_trip", "policy_deny")
		return ToolDecision{Action: "deny", Rule: rule}, trip

	case "require_approval":
		rs.summary.Status = "hold"
		ruleName := ""
		reason := "Tool call requires human approval"
		if rule != nil {
			ruleName = rule.Name
			if rule.Reason != "" {
				reason = rule.Reason
			}
		}
		e.appendEventLocked(rs, TraceEvent{
			Turn:     rs.summary.Turns,
			Kind:     "approval_requested",
			Model:    rs.summary.Model,
			ToolName: toolName,
			ToolArgs: policy.CanonicalizeJSON(argsJSON),
			Fuse:     "blast_radius",
			Rule:     ruleName,
			Status:   "pending",
			Message:  reason,
		}, "approval_requested", "hold")
		return ToolDecision{Action: "require_approval", Rule: rule}, nil

	default:
		return ToolDecision{Action: "allow", Rule: rule}, nil
	}
}

func (e *Engine) recordAndCheckLoopLocked(rs *runState, toolName, argsJSON string) *TripError {
	canonical := policy.CanonicalizeJSON(argsJSON)
	sum := sha256.Sum256([]byte(toolName + "|" + canonical))
	rec := toolCallRecord{
		toolName:      toolName,
		argsHash:      hex.EncodeToString(sum[:]),
		canonicalArgs: canonical,
		tokens:        tokenize(toolName + " " + canonical),
	}

	rs.toolRing = append(rs.toolRing, rec)
	if len(rs.toolRing) > toolRingCapacity {
		rs.toolRing = rs.toolRing[len(rs.toolRing)-toolRingCapacity:]
	}

	effPolicy := policy.ResolveForContext(e.policy, rs.summary.Agent, rs.summary.Tenant, rs.summary.Env)
	cfg := effPolicy.LoopDetection
	maxRepeats := cfg.MaxIdenticalToolCalls
	if maxRepeats <= 0 {
		maxRepeats = 3
	}

	windowStart := 0
	if len(rs.toolRing) > 12 {
		windowStart = len(rs.toolRing) - 12
	}
	recent := rs.toolRing[windowStart:]
	exactCount := 0
	for _, prev := range recent {
		if prev.toolName == rec.toolName && prev.argsHash == rec.argsHash {
			exactCount++
		}
	}
	if exactCount >= maxRepeats {
		msg := fmt.Sprintf("Detected %d identical calls to %s — circuit tripped", exactCount, toolName)
		trip := &TripError{
			HTTPStatus: 429,
			Code:       protocol.ErrCodeLoopTripped,
			Fuse:       "loop_detector",
			RunID:      rs.summary.RunID,
			Pattern:    "identical_tool_call",
			Tool:       toolName,
			Repeats:    exactCount,
			Message:    msg,
		}
		e.tripRunLocked(rs, trip, estimateLoopSavings(rs))
		e.appendEventLocked(rs, TraceEvent{
			Turn:     rs.summary.Turns,
			Kind:     "fuse_trip",
			Model:    rs.summary.Model,
			ToolName: toolName,
			ToolArgs: canonical,
			Fuse:     "loop_detector",
			Rule:     "identical_tool_call",
			Status:   "tripped",
			Message:  msg,
		}, "fuse_trip", "loop_identical")
		return trip
	}

	if cfg.DetectOscillation && len(rs.toolRing) >= 4 {
		n := len(rs.toolRing)
		e0, e1, e2, e3 := rs.toolRing[n-4], rs.toolRing[n-3], rs.toolRing[n-2], rs.toolRing[n-1]
		simThreshold := cfg.SimilarityThreshold
		if simThreshold <= 0 {
			simThreshold = 0.85
		}
		pair02Similar := e0.argsHash == e2.argsHash || jaccardSimilarity(e0.tokens, e2.tokens) >= simThreshold
		pair13Similar := e1.argsHash == e3.argsHash || jaccardSimilarity(e1.tokens, e3.tokens) >= simThreshold
		if e0.toolName == e2.toolName && e1.toolName == e3.toolName && e0.toolName != e1.toolName && pair02Similar && pair13Similar {
			pair := e2.toolName + " <-> " + e3.toolName
			msg := fmt.Sprintf("Detected oscillation cycle (%s) across 4 turns — circuit tripped", pair)
			trip := &TripError{
				HTTPStatus: 429,
				Code:       protocol.ErrCodeLoopTripped,
				Fuse:       "loop_detector",
				RunID:      rs.summary.RunID,
				Pattern:    "oscillation_cycle",
				Tool:       pair,
				Repeats:    2,
				Message:    msg,
			}
			e.tripRunLocked(rs, trip, estimateLoopSavings(rs))
			e.appendEventLocked(rs, TraceEvent{
				Turn:     rs.summary.Turns,
				Kind:     "fuse_trip",
				Model:    rs.summary.Model,
				ToolName: toolName,
				ToolArgs: canonical,
				Fuse:     "loop_detector",
				Rule:     "oscillation_cycle",
				Status:   "tripped",
				Message:  msg,
			}, "fuse_trip", "loop_oscillation")
			return trip
		}
	}

	if cfg.SimilarityThreshold > 0 && len(recent) >= maxRepeats {
		simCount := 0
		for _, prev := range recent {
			if prev.toolName != rec.toolName {
				continue
			}
			if jaccardSimilarity(prev.tokens, rec.tokens) >= cfg.SimilarityThreshold {
				simCount++
			}
		}
		if simCount >= maxRepeats {
			msg := fmt.Sprintf("Detected %d near-duplicate calls to %s (similarity >= %.2f) — circuit tripped", simCount, toolName, cfg.SimilarityThreshold)
			trip := &TripError{
				HTTPStatus: 429,
				Code:       protocol.ErrCodeLoopTripped,
				Fuse:       "loop_detector",
				RunID:      rs.summary.RunID,
				Pattern:    "near_duplicate_thrash",
				Tool:       toolName,
				Repeats:    simCount,
				Message:    msg,
			}
			e.tripRunLocked(rs, trip, estimateLoopSavings(rs))
			e.appendEventLocked(rs, TraceEvent{
				Turn:     rs.summary.Turns,
				Kind:     "fuse_trip",
				Model:    rs.summary.Model,
				ToolName: toolName,
				ToolArgs: canonical,
				Fuse:     "loop_detector",
				Rule:     "near_duplicate_thrash",
				Status:   "tripped",
				Message:  msg,
			}, "fuse_trip", "loop_similarity")
			return trip
		}
	}

	return nil
}

func estimateLoopSavings(_ *runState) float64 {
	// Never fabricate speculative loop savings without real billing evidence.
	return 0
}

func (e *Engine) recordRecoverableRefusalLocked(rs *runState, trip *TripError, measuredSaved float64) {
	rs.summary.Status = "tripped"
	rs.summary.TrippedFuse = trip.Fuse
	rs.summary.TrippedReason = trip.Message
	rs.trippedHTTPStatus = trip.HTTPStatus
	rs.trippedCode = trip.Code
	if measuredSaved > 0 {
		rs.summary.EstimatedSavedUSD = roundUSD(rs.summary.EstimatedSavedUSD + measuredSaved)
	}
}

func (e *Engine) tripRunLocked(rs *runState, trip *TripError, measuredSaved float64) {
	rs.hardTripped = true
	rs.summary.Status = "tripped"
	rs.summary.TrippedFuse = trip.Fuse
	rs.summary.TrippedReason = trip.Message
	rs.trippedHTTPStatus = trip.HTTPStatus
	rs.trippedCode = trip.Code
	if measuredSaved > 0 {
		rs.summary.EstimatedSavedUSD = roundUSD(rs.summary.EstimatedSavedUSD + measuredSaved)
	}
}

// ReserveBudget atomically reserves estimatedUSD against the run's (and optional parent run's)
// MaxUSDPerRun ceiling before an upstream call is dispatched, preventing parallel subagents from
// overspending a shared budget under concurrency.
func (e *Engine) ReserveBudget(runID, parentRunID, tenant, agent, env, model string, estimatedUSD float64) (string, *TripError) {
	if estimatedUSD < 0 {
		estimatedUSD = 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	rs := e.getOrCreateRunLocked(runID, tenant, agent, model)
	if env != "" {
		rs.summary.Env = env
	}
	if parentRunID != "" && parentRunID != runID {
		rs.summary.ParentRunID = parentRunID
	}
	effPolicy := policy.ResolveForContext(e.policy, rs.summary.Agent, rs.summary.Tenant, rs.summary.Env)
	limit := effPolicy.Limits.MaxUSDPerRun
	if limit <= 0 {
		return "", nil
	}

	target := rs
	if rs.summary.ParentRunID != "" {
		target = e.getOrCreateRunLocked(rs.summary.ParentRunID, rs.summary.Tenant, rs.summary.Agent, "")
	}

	projected := roundUSD(target.summary.SpentUSD + target.reservedUSD + estimatedUSD)
	if target.summary.SpentUSD >= limit || (estimatedUSD > 0 && projected > limit) {
		msg := fmt.Sprintf("Run %s would exceed shared max_usd_per_run ($%.4f spent + $%.4f reserved + $%.4f est > $%.2f limit)",
			target.summary.RunID, target.summary.SpentUSD, target.reservedUSD, estimatedUSD, limit)
		trip := &TripError{
			HTTPStatus: 402,
			Code:       protocol.ErrCodeBudgetTripped,
			Fuse:       "spend_cap",
			RunID:      rs.summary.RunID,
			Tenant:     rs.summary.Tenant,
			SpentUSD:   roundUSD(target.summary.SpentUSD),
			LimitUSD:   limit,
			Message:    msg,
		}
		e.appendEventLocked(rs, TraceEvent{
			Turn:    rs.summary.Turns + 1,
			Kind:    "fuse_trip",
			Model:   model,
			Fuse:    "spend_cap",
			Rule:    "max_usd_per_run",
			Status:  "blocked",
			Message: msg,
		}, "fuse_trip", "budget_reservation")
		return "", trip
	}
	if estimatedUSD == 0 {
		return "", nil
	}

	if target.reservations == nil {
		target.reservations = make(map[string]float64)
	}
	target.resSeq++
	resID := fmt.Sprintf("res-%d", target.resSeq)
	target.reservations[resID] = estimatedUSD
	target.reservedUSD = roundUSD(target.reservedUSD + estimatedUSD)
	return resID, nil
}

// ReleaseReservation releases a previously acquired pre-call budget reservation.
func (e *Engine) ReleaseReservation(runID, parentRunID, resID string) {
	if resID == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	targetID := runID
	if parentRunID != "" && parentRunID != runID {
		targetID = parentRunID
	} else if rs, ok := e.runs[runID]; ok && rs.summary.ParentRunID != "" {
		targetID = rs.summary.ParentRunID
	}
	target, ok := e.runs[targetID]
	if !ok || target.reservations == nil {
		return
	}
	if amt, exists := target.reservations[resID]; exists {
		delete(target.reservations, resID)
		target.reservedUSD = roundUSD(target.reservedUSD - amt)
		if target.reservedUSD < 0 {
			target.reservedUSD = 0
		}
	}
}

// RecordTurn records a completed LLM or MCP turn and updates run + tenant accounting.
func (e *Engine) RecordTurn(in TurnRecordInput) TraceEvent {
	e.mu.Lock()
	defer e.mu.Unlock()

	now := e.nowFn().UTC()
	rs := e.getOrCreateRunLocked(in.RunID, in.Tenant, in.Agent, in.Model)
	if in.Env != "" {
		rs.summary.Env = in.Env
	}
	if in.ParentRunID != "" && in.ParentRunID != in.RunID {
		rs.summary.ParentRunID = in.ParentRunID
	}
	// If a prior turn had a recoverable refusal (not hard-tripped), a clean turn returns the run to closed.
	if !rs.hardTripped && rs.summary.Status == "tripped" && in.Status != "blocked" && in.Status != "tripped" && in.Status != "denied" {
		rs.summary.Status = "closed"
	}

	rs.summary.Turns++
	// Count non-cached-read billable tokens so prompt-cache hits don't exhaust max_tokens_per_run.
	rs.summary.TotalTokens += in.PromptTokens + in.CacheCreationTokens + in.CompletionTokens
	rs.summary.UncachedInputTokens += in.PromptTokens
	rs.summary.CacheCreationTokens += in.CacheCreationTokens
	rs.summary.CacheReadTokens += in.CacheReadTokens
	rs.summary.OutputTokens += in.CompletionTokens
	rs.summary.SpentUSD = roundUSD(rs.summary.SpentUSD + in.CostUSD)
	if in.CostUSD > 0 {
		rs.spentWindow = append(rs.spentWindow, spendSample{at: now, usd: in.CostUSD})
	}
	e.computeVelocityLocked(rs, now)

	// Roll child subagent spend up into the parent run so shared budget caps & receipts reflect the whole tree.
	if rs.summary.ParentRunID != "" && rs.summary.ParentRunID != rs.summary.RunID && in.CostUSD > 0 {
		parentRS := e.getOrCreateRunLocked(rs.summary.ParentRunID, rs.summary.Tenant, rs.summary.Agent, "")
		parentRS.summary.SpentUSD = roundUSD(parentRS.summary.SpentUSD + in.CostUSD)
		parentRS.spentWindow = append(parentRS.spentWindow, spendSample{at: now, usd: in.CostUSD})
		e.computeVelocityLocked(parentRS, now)
		if parentRS.summary.SubagentSpendUSD == nil {
			parentRS.summary.SubagentSpendUSD = make(map[string]float64)
		}
		childLabel := rs.summary.Agent
		if childLabel == "" || childLabel == "unnamed-agent" {
			childLabel = rs.summary.RunID
		}
		parentRS.summary.SubagentSpendUSD[childLabel] = roundUSD(parentRS.summary.SubagentSpendUSD[childLabel] + in.CostUSD)
	}

	ts := e.tenants[rs.summary.Tenant]
	if ts != nil {
		curMonth := now.UTC().Format("2006-01")
		if ts.monthlyResetYM != curMonth {
			ts.monthlySpentUSD = 0
			ts.monthlyResetYM = curMonth
		}
		ts.spentUSD = roundUSD(ts.spentUSD + in.CostUSD)
		ts.monthlySpentUSD = roundUSD(ts.monthlySpentUSD + in.CostUSD)
		if in.Model != "" {
			ts.models[in.Model] = roundUSD(ts.models[in.Model] + in.CostUSD)
		}
		if rs.summary.Agent != "" {
			ts.agentSpend[rs.summary.Agent] = roundUSD(ts.agentSpend[rs.summary.Agent] + in.CostUSD)
		}
	}

	kind := in.Kind
	if kind == "" {
		kind = "llm_response"
	}
	status := in.Status
	if status == "" {
		status = "ok"
	}

	effPolicy := policy.ResolveForContext(e.policy, rs.summary.Agent, rs.summary.Tenant, rs.summary.Env)
	promptPrev := in.PromptPreview
	respPrev := in.ResponsePreview
	toolArgs := in.ToolArgs
	toolOut := in.ToolOutput
	var recordedCalls []protocol.RecordedToolCall
	if len(in.ToolCalls) > 0 {
		recordedCalls = make([]protocol.RecordedToolCall, len(in.ToolCalls))
		copy(recordedCalls, in.ToolCalls)
	}
	if effPolicy.DLP.DisablePayloadCapture {
		promptPrev = ""
		respPrev = ""
	}
	if effPolicy.DLP.RedactPIIInLogs {
		promptPrev = RedactSensitiveWithPatterns(promptPrev, effPolicy.DLP.CustomPatterns)
		respPrev = RedactSensitiveWithPatterns(respPrev, effPolicy.DLP.CustomPatterns)
		toolArgs = RedactSensitiveWithPatterns(toolArgs, effPolicy.DLP.CustomPatterns)
		toolOut = RedactSensitiveWithPatterns(toolOut, effPolicy.DLP.CustomPatterns)
		for i := range recordedCalls {
			recordedCalls[i].Args = RedactSensitiveWithPatterns(recordedCalls[i].Args, effPolicy.DLP.CustomPatterns)
		}
	}

	return e.appendEventLocked(rs, TraceEvent{
		Turn:             rs.summary.Turns,
		Kind:             kind,
		Model:            in.Model,
		ToolName:         in.ToolName,
		ToolArgs:         toolArgs,
		ToolOutput:       toolOut,
		ToolCalls:        recordedCalls,
		PromptPreview:    promptPrev,
		ResponsePreview:  respPrev,
		PromptTokens:        in.PromptTokens,
		CacheCreationTokens: in.CacheCreationTokens,
		CacheReadTokens:     in.CacheReadTokens,
		CompletionTokens:    in.CompletionTokens,
		ParentRunID:         rs.summary.ParentRunID,
		CostUSD:             roundUSD(in.CostUSD),
		LatencyMs:        in.LatencyMs,
		Status:           status,
		Message:          in.Message,
	}, kind, status)
}

// RecordEvent appends an arbitrary trace event (such as approval_resolved) to a run.
func (e *Engine) RecordEvent(runID, tenant, agent string, ev TraceEvent) TraceEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	rs := e.getOrCreateRunLocked(runID, tenant, agent, ev.Model)
	return e.appendEventLocked(rs, ev, ev.Kind, ev.Status)
}

// SetRunStatus updates a run's status (e.g. "closed", "hold", "completed").
func (e *Engine) SetRunStatus(runID, status string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if rs, ok := e.runs[runID]; ok {
		rs.summary.Status = status
		rs.summary.UpdatedAt = e.nowFn().UTC().Format(time.RFC3339Nano)
	}
}

// AddEstimatedSavings increments a run's estimated saved USD.
func (e *Engine) AddEstimatedSavings(runID string, usd float64) {
	if usd <= 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if rs, ok := e.runs[runID]; ok {
		rs.summary.EstimatedSavedUSD = roundUSD(rs.summary.EstimatedSavedUSD + usd)
		rs.summary.UpdatedAt = e.nowFn().UTC().Format(time.RFC3339Nano)
	}
}

// KillRun manually trips the circuit for a run.
func (e *Engine) KillRun(runID, reason string) RunSummary {
	e.mu.Lock()
	defer e.mu.Unlock()

	if reason == "" {
		reason = "Circuit manually tripped by operator"
	}
	rs := e.getOrCreateRunLocked(runID, "default", "unnamed-agent", "")
	trip := &TripError{
		HTTPStatus: 423,
		Code:       protocol.ErrCodeCircuitKilled,
		Fuse:       "kill_switch",
		RunID:      runID,
		Message:    reason,
	}
	e.tripRunLocked(rs, trip, 0)
	e.appendEventLocked(rs, TraceEvent{
		Turn:    rs.summary.Turns,
		Kind:    "fuse_trip",
		Model:   rs.summary.Model,
		Fuse:    "kill_switch",
		Status:  "killed",
		Message: reason,
	}, "kill_run", "kill_switch")
	return cloneRunSummary(rs.summary)
}

// ResetRun re-closes a tripped circuit so new turns can proceed.
func (e *Engine) ResetRun(runID string) (RunSummary, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rs, ok := e.runs[runID]
	if !ok {
		return RunSummary{}, false
	}
	rs.hardTripped = false
	rs.summary.Status = "closed"
	rs.summary.TrippedFuse = ""
	rs.summary.TrippedReason = ""
	rs.trippedHTTPStatus = 0
	rs.trippedCode = ""
	rs.toolRing = nil
	rs.spentWindow = nil
	rs.summary.VelocityUSDPerMin = 0
	e.appendEventLocked(rs, TraceEvent{
		Turn:    rs.summary.Turns,
		Kind:    "approval_resolved",
		Model:   rs.summary.Model,
		Status:  "reset",
		Message: "Circuit reset to closed by operator",
	}, "reset_run", "reset")
	return cloneRunSummary(rs.summary), true
}

// UpsertRunSnapshot merges a full RunSummary reported by a remote proxy into the engine store.
func (e *Engine) UpsertRunSnapshot(snap RunSummary) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if snap.Tenant == "" {
		snap.Tenant = "default"
	}
	if snap.Agent == "" {
		snap.Agent = "unnamed-agent"
	}
	rs, exists := e.runs[snap.RunID]
	prevSpent := 0.0
	if !exists {
		rs = &runState{
			summary:         cloneRunSummary(snap),
			seenToolCallIDs: make(map[string]struct{}),
			lastActive:      e.nowFn().UTC(),
		}
		e.runs[snap.RunID] = rs
	} else {
		prevSpent = rs.summary.SpentUSD
		prevEnv := rs.summary.Env
		rs.summary = cloneRunSummary(snap)
		if rs.summary.Env == "" && prevEnv != "" {
			rs.summary.Env = prevEnv
		}
		rs.lastActive = e.nowFn().UTC()
	}

	ts, ok := e.tenants[snap.Tenant]
	if !ok {
		ts = &tenantState{
			models:     make(map[string]float64),
			agentSpend: make(map[string]float64),
		}
		e.tenants[snap.Tenant] = ts
	}
	delta := roundUSD(snap.SpentUSD - prevSpent)
	if delta > 0 {
		ts.spentUSD = roundUSD(ts.spentUSD + delta)
		nowYM := e.nowFn().UTC().Format("2006-01")
		if ts.monthlyResetYM != nowYM {
			ts.monthlyResetYM = nowYM
			ts.monthlySpentUSD = 0
		}
		if snap.StartedAt == "" || strings.HasPrefix(snap.StartedAt, nowYM) || strings.HasPrefix(snap.UpdatedAt, nowYM) {
			ts.monthlySpentUSD = roundUSD(ts.monthlySpentUSD + delta)
		}
		if snap.Model != "" {
			ts.models[snap.Model] = roundUSD(ts.models[snap.Model] + delta)
		}
		if snap.Agent != "" {
			ts.agentSpend[snap.Agent] = roundUSD(ts.agentSpend[snap.Agent] + delta)
		}
	}
}

// DeleteRunsMatching deletes every run matching match, rebuilds per-tenant spend
// aggregates from remaining runs so FinOpsSummary stays exact, and returns deleted run IDs.
func (e *Engine) DeleteRunsMatching(match func(RunSummary) bool) []string {
	if match == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	var deleted []string
	for id, rs := range e.runs {
		if match(cloneRunSummary(rs.summary)) {
			deleted = append(deleted, id)
		}
	}
	if len(deleted) == 0 {
		return nil
	}
	for _, id := range deleted {
		delete(e.runs, id)
	}
	sort.Strings(deleted)

	rebuilt := make(map[string]*tenantState)
	nowYM := e.nowFn().UTC().Format("2006-01")
	for _, rs := range e.runs {
		tenant := rs.summary.Tenant
		if tenant == "" {
			tenant = "default"
		}
		ts, ok := rebuilt[tenant]
		if !ok {
			ts = &tenantState{
				models:         make(map[string]float64),
				agentSpend:     make(map[string]float64),
				monthlyResetYM: nowYM,
			}
			rebuilt[tenant] = ts
		}
		// Skip child runs whose spend is already rolled up into their parent run.
		isRolledUpChild := rs.summary.ParentRunID != "" && e.runs[rs.summary.ParentRunID] != nil
		if !isRolledUpChild {
			ts.spentUSD = roundUSD(ts.spentUSD + rs.summary.SpentUSD)
			if rs.summary.StartedAt == "" || strings.HasPrefix(rs.summary.StartedAt, nowYM) || strings.HasPrefix(rs.summary.UpdatedAt, nowYM) {
				ts.monthlySpentUSD = roundUSD(ts.monthlySpentUSD + rs.summary.SpentUSD)
			}
			if rs.summary.Agent != "" {
				ts.agentSpend[rs.summary.Agent] = roundUSD(ts.agentSpend[rs.summary.Agent] + rs.summary.SpentUSD)
			}
		}
		eventSpendSum := 0.0
		for _, ev := range rs.summary.Events {
			if ev.CostUSD > 0 && ev.Model != "" {
				ts.models[ev.Model] = roundUSD(ts.models[ev.Model] + ev.CostUSD)
				eventSpendSum += ev.CostUSD
			}
		}
		if eventSpendSum == 0 && rs.summary.SpentUSD > 0 && rs.summary.Model != "" {
			ts.models[rs.summary.Model] = roundUSD(ts.models[rs.summary.Model] + rs.summary.SpentUSD)
		}
	}
	e.tenants = rebuilt
	return deleted
}

// GetRun returns a deep copy of a single run's state.
func (e *Engine) GetRun(runID string) (RunSummary, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rs, ok := e.runs[runID]
	if !ok {
		return RunSummary{}, false
	}
	return cloneRunSummary(rs.summary), true
}

// SnapshotRuns returns all runs sorted by UpdatedAt descending.
func (e *Engine) SnapshotRuns() []RunSummary {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]RunSummary, 0, len(e.runs))
	for _, rs := range e.runs {
		out = append(out, cloneRunSummary(rs.summary))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UpdatedAt > out[j].UpdatedAt
	})
	return out
}

// FinOpsSummary aggregates per-tenant spend, savings, model breakdown, and downgrade status.
func (e *Engine) FinOpsSummary() FinOpsResponse {
	e.mu.RLock()
	defer e.mu.RUnlock()

	type agg struct {
		spent       float64
		saved       float64
		runs        int
		trippedRuns int
		models      map[string]float64
		agents      map[string]float64
		agentCounts map[string]int
	}
	byTenant := make(map[string]*agg)

	getAgg := func(t string) *agg {
		if t == "" {
			t = "default"
		}
		a, ok := byTenant[t]
		if !ok {
			a = &agg{
				models:      make(map[string]float64),
				agents:      make(map[string]float64),
				agentCounts: make(map[string]int),
			}
			byTenant[t] = a
		}
		return a
	}

	var totalSpent, totalSaved float64
	for _, rs := range e.runs {
		a := getAgg(rs.summary.Tenant)
		a.runs++
		if rs.summary.Status == "tripped" {
			a.trippedRuns++
		}
		isRolledUpChild := rs.summary.ParentRunID != "" && e.runs[rs.summary.ParentRunID] != nil
		if !isRolledUpChild {
			a.spent = roundUSD(a.spent + rs.summary.SpentUSD)
			totalSpent = roundUSD(totalSpent + rs.summary.SpentUSD)
		}
		a.saved = roundUSD(a.saved + rs.summary.EstimatedSavedUSD)
		totalSaved = roundUSD(totalSaved + rs.summary.EstimatedSavedUSD)

		if rs.summary.Agent != "" {
			a.agents[rs.summary.Agent] = roundUSD(a.agents[rs.summary.Agent] + rs.summary.SpentUSD)
			a.agentCounts[rs.summary.Agent]++
		}

		eventSpendSum := 0.0
		for _, ev := range rs.summary.Events {
			if ev.CostUSD > 0 && ev.Model != "" {
				a.models[ev.Model] = roundUSD(a.models[ev.Model] + ev.CostUSD)
				eventSpendSum += ev.CostUSD
			}
		}
		if eventSpendSum == 0 && rs.summary.SpentUSD > 0 && rs.summary.Model != "" {
			a.models[rs.summary.Model] = roundUSD(a.models[rs.summary.Model] + rs.summary.SpentUSD)
		}
	}

	tenants := make([]TenantFinOps, 0, len(byTenant))
	for name, a := range byTenant {
		mrr, ok := DefaultTenantPlans[name]
		if !ok {
			mrr = DefaultTenantPlans["default"]
		}
		topAgent := ""
		topSpend := -1.0
		topCount := -1
		for ag, sp := range a.agents {
			c := a.agentCounts[ag]
			if sp > topSpend || (sp == topSpend && c > topCount) {
				topSpend = sp
				topCount = c
				topAgent = ag
			}
		}
		downgradeActive := e.policy.TenantDowngrade.Enabled && a.spent >= e.policy.TenantDowngrade.MonthlySpendThresholdUSD
		tenants = append(tenants, TenantFinOps{
			Tenant:              name,
			PlanMRRUSD:          mrr,
			SpentUSD:            roundUSD(a.spent),
			EstimatedSavedUSD:   roundUSD(a.saved),
			Runs:                a.runs,
			TrippedRuns:         a.trippedRuns,
			AutoDowngradeActive: downgradeActive,
			TopAgent:            topAgent,
			Models:              a.models,
		})
	}
	sort.Slice(tenants, func(i, j int) bool {
		if tenants[i].SpentUSD == tenants[j].SpentUSD {
			return tenants[i].Tenant < tenants[j].Tenant
		}
		return tenants[i].SpentUSD > tenants[j].SpentUSD
	})

	return FinOpsResponse{
		Tenants:       tenants,
		TotalSpentUSD: roundUSD(totalSpent),
		TotalSavedUSD: roundUSD(totalSaved),
	}
}

func cloneRunSummary(s RunSummary) RunSummary {
	cp := s
	cp.Events = make([]TraceEvent, len(s.Events))
	copy(cp.Events, s.Events)
	if len(s.SubagentSpendUSD) > 0 {
		cp.SubagentSpendUSD = make(map[string]float64, len(s.SubagentSpendUSD))
		for k, v := range s.SubagentSpendUSD {
			cp.SubagentSpendUSD[k] = v
		}
	}
	return cp
}

func tokenize(s string) map[string]struct{} {
	matches := reTokenSplit.FindAllString(strings.ToLower(s), -1)
	set := make(map[string]struct{}, len(matches))
	for _, m := range matches {
		set[m] = struct{}{}
	}
	return set
}

func jaccardSimilarity(a, b map[string]struct{}) float64 {
	if len(a) == 0 && len(b) == 0 {
		return 1.0
	}
	if len(a) == 0 || len(b) == 0 {
		return 0.0
	}
	inter := 0
	for k := range a {
		if _, ok := b[k]; ok {
			inter++
		}
	}
	union := len(a) + len(b) - inter
	if union == 0 {
		return 0.0
	}
	return float64(inter) / float64(union)
}

func roundUSD(v float64) float64 {
	return math.Round(v*1_000_000) / 1_000_000
}
