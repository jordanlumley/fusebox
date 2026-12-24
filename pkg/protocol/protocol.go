package protocol

import "errors"

// Canonical X-Fusebox-* HTTP headers exchanged across callers, fusebox-proxy, and fusebox-cloud.
const (
	HeaderRunID           = "X-Fusebox-Run-Id"
	HeaderParentRunID     = "X-Fusebox-Parent-Run-Id"
	HeaderTenant          = "X-Fusebox-Tenant"
	HeaderAgent           = "X-Fusebox-Agent"
	HeaderEnv             = "X-Fusebox-Env"
	HeaderCapabilities    = "X-Fusebox-Capabilities"
	HeaderDowngradedModel = "X-Fusebox-Downgraded-Model"
	HeaderArgsEdited      = "X-Fusebox-Args-Edited"
)

// Canonical capability tokens enforced by fusebox-cloud and synced to fusebox-proxy.
const (
	CapCoreProxy       = "core_proxy"
	CapMCPGate         = "mcp_gate"
	CapLivePolicyPush  = "live_policy_push"
	CapCloudReplay     = "cloud_replay"
	CapEditApprove     = "edit_approve"
	CapSlackApprovals  = "slack_approvals"
	CapFinOpsDowngrade = "finops_downgrade"
	CapSOC2Audit       = "soc2_audit"
	CapHostedEdge      = "hosted_edge"
)

// Canonical machine-readable error codes returned inside ErrorEnvelope.
const (
	ErrCodeBudgetTripped      = "fusebox_budget_tripped"
	ErrCodeLoopTripped        = "fusebox_loop_tripped"
	ErrCodePolicyDenied       = "fusebox_policy_denied"
	ErrCodeCircuitKilled      = "fusebox_circuit_killed"
	ErrCodeCapabilityRequired = "fusebox_capability_required"
	ErrCodeUpstreamError      = "fusebox_upstream_error"
	ErrCodeMCPSchemaDrift     = "fusebox_mcp_schema_drift"
)

// Sentinel errors for errors.Is matching across Data Plane and Control Plane.
var (
	ErrBudgetTripped      = errors.New(ErrCodeBudgetTripped)
	ErrLoopDetected       = errors.New(ErrCodeLoopTripped)
	ErrPolicyDenied       = errors.New(ErrCodePolicyDenied)
	ErrCircuitKilled      = errors.New(ErrCodeCircuitKilled)
	ErrCapabilityRequired = errors.New(ErrCodeCapabilityRequired)
)

// ErrorBody models the structured error payload inside ErrorEnvelope.
type ErrorBody struct {
	HTTPStatus   int     `json:"-"`
	Code         string  `json:"code"`
	Fuse         string  `json:"fuse,omitempty"`
	RunID        string  `json:"run_id,omitempty"`
	Tenant       string  `json:"tenant,omitempty"`
	SpentUSD     float64 `json:"spent_usd,omitempty"`
	LimitUSD     float64 `json:"limit_usd,omitempty"`
	Pattern      string  `json:"pattern,omitempty"`
	Tool         string  `json:"tool,omitempty"`
	Repeats      int     `json:"repeats,omitempty"`
	Rule         string  `json:"rule,omitempty"`
	Capability   string  `json:"capability,omitempty"`
	RequiredPlan string  `json:"required_plan,omitempty"`
	Message      string  `json:"message"`
}

func (e *ErrorBody) Error() string {
	return e.Message
}

// Unwrap maps structured Fusebox errors to sentinel errors for errors.Is.
func (e *ErrorBody) Unwrap() error {
	switch e.Code {
	case ErrCodeBudgetTripped:
		return ErrBudgetTripped
	case ErrCodeLoopTripped:
		return ErrLoopDetected
	case ErrCodePolicyDenied:
		return ErrPolicyDenied
	case ErrCodeCircuitKilled:
		return ErrCircuitKilled
	case ErrCodeCapabilityRequired:
		return ErrCapabilityRequired
	default:
		return nil
	}
}

// ErrorEnvelope is the canonical non-2xx JSON response wrapper across proxy and cloud APIs.
type ErrorEnvelope struct {
	Error *ErrorBody `json:"error"`
}

// Policy defines the full declarative Fusebox circuit-breaker policy.
type Policy struct {
	Limits          LimitsConfig          `json:"limits"`
	LoopDetection   LoopDetectionConfig   `json:"loop_detection"`
	TenantDowngrade TenantDowngradeConfig `json:"tenant_downgrade"`
	DLP             DLPConfig             `json:"dlp"`
	Tools           []ToolRule            `json:"tools"`
	Scopes          []PolicyScope         `json:"scopes,omitempty"`
}

// PolicyScope overrides global limits, loop guard, DLP patterns, or tool rules
// for runs matching a specific agent, tenant, and/or environment pattern.
type PolicyScope struct {
	Name          string               `json:"name"`
	Agent         string               `json:"agent,omitempty"`
	Tenant        string               `json:"tenant,omitempty"`
	Env           string               `json:"env,omitempty"`
	Limits        *LimitsConfig        `json:"limits,omitempty"`
	LoopDetection *LoopDetectionConfig `json:"loop_detection,omitempty"`
	DLP           *DLPConfig           `json:"dlp,omitempty"`
	Tools         []ToolRule           `json:"tools,omitempty"`
}

// LimitsConfig defines hard financial, velocity, turn, and token ceilings per run.
type LimitsConfig struct {
	MaxUSDPerRun    float64 `json:"max_usd_per_run"`
	MaxUSDPerMinute float64 `json:"max_usd_per_minute"`
	MaxTurnsPerRun  int     `json:"max_turns_per_run"`
	MaxTokensPerRun int     `json:"max_tokens_per_run"`
}

// LoopDetectionConfig configures exact-repeat, oscillation, and near-duplicate loop breakers.
type LoopDetectionConfig struct {
	MaxIdenticalToolCalls int     `json:"max_identical_tool_calls"`
	DetectOscillation     bool    `json:"detect_oscillation"`
	SimilarityThreshold   float64 `json:"similarity_threshold"`
}

// TenantDowngradeConfig automatically downgrades expensive models once a tenant exceeds its threshold.
type TenantDowngradeConfig struct {
	Enabled                  bool              `json:"enabled"`
	MonthlySpendThresholdUSD float64           `json:"monthly_spend_threshold_usd"`
	FallbackModel            string            `json:"fallback_model"`
	ProviderFallbacks        map[string]string `json:"provider_fallbacks,omitempty"`
}

// DLPPattern defines a custom regex-based outbound DLP pattern.
type DLPPattern struct {
	Name    string `json:"name"`
	Pattern string `json:"pattern"`
	Action  string `json:"action,omitempty"` // "block" (default) | "redact"
}

// DLPConfig configures outbound secret egress blocking, PII log redaction,
// and opt-out payload capture for incident autopsy.
type DLPConfig struct {
	BlockSecretsEgress    bool         `json:"block_secrets_egress"`
	RedactPIIInLogs       bool         `json:"redact_pii_in_logs"`
	DisablePayloadCapture bool         `json:"disable_payload_capture,omitempty"`
	CustomPatterns        []DLPPattern `json:"custom_patterns,omitempty"`
}

// ToolRule defines a blast-radius policy rule evaluated against intercepted tool calls.
type ToolRule struct {
	Name          string `json:"name"`
	Match         string `json:"match"`
	WhenArgsMatch string `json:"when_args_match,omitempty"`
	WhenArgGt     string `json:"when_arg_gt,omitempty"`
	WhenArgLt     string `json:"when_arg_lt,omitempty"`
	WhenArgEq     string `json:"when_arg_eq,omitempty"`
	WhenArgNeq    string `json:"when_arg_neq,omitempty"`
	Action        string `json:"action"` // "deny" | "require_approval" | "allow"
	Reason        string `json:"reason"`
}

// RecordedToolCall captures an individual tool invocation inside a turn
// (including parallel multi-tool calls).
type RecordedToolCall struct {
	ID   string `json:"id,omitempty"`
	Name string `json:"name"`
	Args string `json:"args,omitempty"`
}

// TraceEvent records a single event in an agent run's lifecycle.
type TraceEvent struct {
	Turn             int                `json:"turn"`
	Kind             string             `json:"kind"` // llm_request | llm_response | tool_call | fuse_trip | approval_requested | approval_resolved | dlp_redacted
	Model            string             `json:"model,omitempty"`
	ToolName         string             `json:"tool_name,omitempty"`
	ToolArgs         string             `json:"tool_args,omitempty"`
	ToolOutput       string             `json:"tool_output,omitempty"`
	ToolCalls        []RecordedToolCall `json:"tool_calls,omitempty"`
	PromptPreview    string             `json:"prompt_preview,omitempty"`
	ResponsePreview  string             `json:"response_preview,omitempty"`
	PromptTokens        int                `json:"prompt_tokens,omitempty"`
	CacheCreationTokens int                `json:"cache_creation_tokens,omitempty"`
	CacheReadTokens     int                `json:"cache_read_tokens,omitempty"`
	CompletionTokens    int                `json:"completion_tokens,omitempty"`
	ParentRunID         string             `json:"parent_run_id,omitempty"`
	CostUSD          float64 `json:"cost_usd"`
	LatencyMs        int64   `json:"latency_ms"`
	Status           string  `json:"status"`
	Message          string  `json:"message,omitempty"`
	Rule             string  `json:"rule,omitempty"`
	Fuse             string  `json:"fuse,omitempty"`
	PrevHash         string  `json:"prev_hash,omitempty"`
	EntryHash        string  `json:"entry_hash,omitempty"`
	Timestamp        string  `json:"timestamp"`
}

// RunSummary represents a run's live breaker state, spend metrics, and trace history.
type RunSummary struct {
	RunID               string             `json:"run_id"`
	ParentRunID         string             `json:"parent_run_id,omitempty"`
	Tenant              string             `json:"tenant"`
	Agent               string             `json:"agent"`
	Env                 string             `json:"env,omitempty"`
	Model               string             `json:"model"`
	Status              string             `json:"status"` // "closed" | "hold" | "tripped" | "completed"
	Turns               int                `json:"turns"`
	TotalTokens         int                `json:"total_tokens"`
	UncachedInputTokens int                `json:"uncached_input_tokens,omitempty"`
	CacheCreationTokens int                `json:"cache_creation_tokens,omitempty"`
	CacheReadTokens     int                `json:"cache_read_tokens,omitempty"`
	OutputTokens        int                `json:"output_tokens,omitempty"`
	SpentUSD            float64            `json:"spent_usd"`
	SubagentSpendUSD    map[string]float64 `json:"subagent_spend_usd,omitempty"`
	VelocityUSDPerMin   float64            `json:"velocity_usd_per_min"`
	EstimatedSavedUSD   float64            `json:"estimated_saved_usd"`
	TrippedFuse         string             `json:"tripped_fuse,omitempty"`
	TrippedReason       string             `json:"tripped_reason,omitempty"`
	StartedAt           string             `json:"started_at"`
	UpdatedAt           string             `json:"updated_at"`
	Events              []TraceEvent       `json:"events"`
}

// RunDetail extends RunSummary with SHA-256 chain validity for GET /api/v1/runs/{run_id}.
type RunDetail struct {
	RunSummary
	ChainValid bool `json:"chain_valid"`
}

// TenantFinOps matches the /api/v1/finops tenant entry schema.
type TenantFinOps struct {
	Tenant              string             `json:"tenant"`
	PlanMRRUSD          float64            `json:"plan_mrr_usd"`
	SpentUSD            float64            `json:"spent_usd"`
	EstimatedSavedUSD   float64            `json:"estimated_saved_usd"`
	Runs                int                `json:"runs"`
	TrippedRuns         int                `json:"tripped_runs"`
	AutoDowngradeActive bool               `json:"auto_downgrade_active"`
	TopAgent            string             `json:"top_agent"`
	Models              map[string]float64 `json:"models"`
}

// FinOpsResponse matches GET /api/v1/finops.
type FinOpsResponse struct {
	Tenants       []TenantFinOps `json:"tenants"`
	TotalSpentUSD float64        `json:"total_spent_usd"`
	TotalSavedUSD float64        `json:"total_saved_usd"`
}

// ApprovalRequest is posted by fusebox-proxy to fusebox-cloud when a tool requires approval.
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

// ApprovalDecision is returned to fusebox-proxy once an operator decides a pending approval.
type ApprovalDecision struct {
	Decision   string `json:"decision"` // "approve" | "approve_edited" | "deny" | "kill_run" | "expired"
	EditedArgs string `json:"edited_args,omitempty"`
	DecidedBy  string `json:"decided_by,omitempty"`
	Note       string `json:"note,omitempty"`
}

// ApprovalItem matches the GET /api/v1/approvals schema.
type ApprovalItem struct {
	ID           string `json:"id"`
	RunID        string `json:"run_id"`
	Tenant       string `json:"tenant"`
	Agent        string `json:"agent"`
	RuleName     string `json:"rule_name"`
	ToolName     string `json:"tool_name"`
	OriginalArgs string `json:"original_args"`
	EditedArgs   string `json:"edited_args"`
	Reason       string `json:"reason"`
	Status       string `json:"status"` // "pending" | "approved" | "approved_edited" | "denied" | "expired"
	DecidedBy    string `json:"decided_by"`
	Note         string `json:"note,omitempty"`
	CreatedAt    string `json:"created_at"`
	DecidedAt    string `json:"decided_at"`
}

// DecideRequest matches POST /api/v1/approvals/{id}/decide.
type DecideRequest struct {
	Decision   string `json:"decision"` // "approve" | "approve_edited" | "deny" | "kill_run"
	EditedArgs string `json:"edited_args"`
	DecidedBy  string `json:"decided_by"`
	Note       string `json:"note"`
}

// CloudEventPayload is posted by fusebox-proxy to /api/v1/internal/events.
type CloudEventPayload struct {
	Run   RunSummary  `json:"run"`
	Event *TraceEvent `json:"event,omitempty"`
}

// PolicySyncPayload is pushed from fusebox-cloud to fusebox-proxy over SSE or GET /api/v1/internal/policy.
type PolicySyncPayload struct {
	Type         string   `json:"type,omitempty"` // "policy" | "kill_switch" | "kill_run" | "reset_run" | "capabilities"
	Version      int      `json:"version,omitempty"`
	Policy       *Policy  `json:"policy,omitempty"`
	GlobalKilled *bool    `json:"global_killed,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"`
	Plan         string   `json:"plan,omitempty"`
	RunID        string   `json:"run_id,omitempty"`
	Reason       string   `json:"reason,omitempty"`
}

// PlanDefinition describes one Fusebox Cloud commercial tier and its included capabilities.
type PlanDefinition struct {
	ID              string            `json:"id"` // "free" | "team" | "growth" | "enterprise"
	Name            string            `json:"name"`
	PriceLabel      string            `json:"price_label"`
	PriceMonthlyUSD int               `json:"price_monthly_usd"`
	Summary         string            `json:"summary"`
	Capabilities    []string          `json:"capabilities"`
	Limits          map[string]string `json:"limits,omitempty"`
}

// EntitlementSummary matches GET /api/v1/entitlements.
type EntitlementSummary struct {
	Plan         string           `json:"plan"`
	Capabilities []string         `json:"capabilities"`
	Plans        []PlanDefinition `json:"plans"`
	DevMode      bool             `json:"dev_mode"`
}

// ReplayRequest matches POST /api/v1/runs/{run_id}/replay.
type ReplayRequest struct {
	TargetModel           string  `json:"target_model"`
	MaxUSDPerRun          float64 `json:"max_usd_per_run"`
	MaxIdenticalToolCalls int     `json:"max_identical_tool_calls"`
	OverrideSystemPrompt  string  `json:"override_system_prompt"`
}

// ReplayDiffTurn compares one turn between the original run and deterministic replay.
type ReplayDiffTurn struct {
	Turn         int     `json:"turn"`
	OriginalCost float64 `json:"original_cost"`
	ReplayCost   float64 `json:"replay_cost"`
	Status       string  `json:"status"`
	Note         string  `json:"note"`
}

// ReplayExports contains copy-ready CI regression tests generated from a captured trace.
type ReplayExports struct {
	Pytest      string `json:"pytest"`
	GoTest      string `json:"go_test"`
	JSONFixture string `json:"json_fixture"`
}

// ReplayResponse matches POST /api/v1/runs/{run_id}/replay response schema.
type ReplayResponse struct {
	RunID           string           `json:"run_id"`
	OriginalModel   string           `json:"original_model"`
	TargetModel     string           `json:"target_model"`
	OriginalCostUSD float64          `json:"original_cost_usd"`
	ReplayCostUSD   float64          `json:"replay_cost_usd"`
	CostSavingsPct  float64          `json:"cost_savings_pct"`
	OriginalOutcome string           `json:"original_outcome"`
	ReplayOutcome   string           `json:"replay_outcome"`
	TurnsReplayed   int              `json:"turns_replayed"`
	Diff            []ReplayDiffTurn `json:"diff"`
	Exports         ReplayExports    `json:"exports"`
}

// ScenarioResult summarizes the outcome of a live chaos simulation run through fusebox-proxy.
type ScenarioResult struct {
	Scenario   string `json:"scenario"`
	RunID      string `json:"run_id"`
	Tenant     string `json:"tenant"`
	Agent      string `json:"agent"`
	Status     string `json:"status"` // "tripped" | "queued" | "completed"
	Fuse       string `json:"fuse,omitempty"`
	HTTPStatus int    `json:"http_status"`
	Turns      int    `json:"turns"`
	Message    string `json:"message"`
	ExtraRunID string `json:"extra_run_id,omitempty"`
}
