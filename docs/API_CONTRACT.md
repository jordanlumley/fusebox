# Fusebox — API & Architecture Contract

**Fusebox** splits cleanly into two components:
1. **Open-Source Data Plane (`fusebox-proxy`, default `:4100`)** — zero-dependency static Go binary running in the customer's laptop or VPC. Holds API keys locally, enforces cached fuses synchronously (`<1ms`), intercepts OpenAI/Anthropic/MCP traffic, and streams metadata/traces/approvals to the Control Plane.
2. **Commercial Control Plane (`fusebox-cloud`, default `:4200`)** — SaaS platform owning the live Breaker Panel UI, Human-in-the-Loop Approval Queue (with Edit-and-Approve), Deterministic Trace Replay & CI Regression Export, Per-Tenant FinOps, and Live Fleet Policy Push.

---

## 1. Proxy Endpoints (`fusebox-proxy`, `:4100`)

### Supported Headers (Caller → Proxy)
- `X-Fusebox-Run-Id`: Unique identifier for an agent run (e.g. `ticket-9412`). Auto-derived if omitted.
- `X-Fusebox-Tenant`: Customer/org ID for margin attribution (e.g. `acme-corp`). Defaults to `default`.
- `X-Fusebox-Agent`: Logical agent name/version (e.g. `billing-agent@v2.4`).
- `Authorization` / `x-api-key`: Passed upstream cleanly (never logged in plaintext).

### Proxy Routes
- `GET /healthz` → `200 OK` `{ "status": "ok", "service": "fusebox-proxy", "policy_version": 1, "global_killed": false, "upstream_url": "..." }`
- `POST /v1/chat/completions` — OpenAI-compatible proxy (supports non-streaming JSON + SSE `stream: true` pass-through accounting).
- `POST /v1/messages` — Anthropic Messages API proxy (inspects `tool_use` blocks).
- `POST /mcp` — MCP JSON-RPC 2.0 proxy (intercepts `tools/call` method + params).

### Structured Fuse Trip Responses
- **Spend / Velocity Cap (`402 Payment Required`):**
  ```json
  {
    "error": {
      "code": "fusebox_budget_tripped",
      "fuse": "spend_cap",
      "run_id": "ticket-9412",
      "tenant": "acme-corp",
      "spent_usd": 2.04,
      "limit_usd": 2.00,
      "message": "Run ticket-9412 exceeded max_usd_per_run ($2.00)"
    }
  }
  ```
- **Loop / Oscillation Tripped (`429 Too Many Requests`):**
  ```json
  {
    "error": {
      "code": "fusebox_loop_tripped",
      "fuse": "loop_detector",
      "run_id": "ticket-9412",
      "pattern": "identical_tool_call",
      "tool": "search_orders",
      "repeats": 3,
      "message": "Detected 3 identical calls to search_orders — circuit tripped"
    }
  }
  ```
- **Blast-Radius Policy Denied / Secret DLP Blocked (`403 Forbidden`):**
  ```json
  {
    "error": {
      "code": "fusebox_policy_denied",
      "fuse": "blast_radius",
      "rule": "block-destructive-sql",
      "tool": "run_sql",
      "message": "Blocked destructive SQL statement matching policy rule block-destructive-sql"
    }
  }
  ```
- **Global or Per-Run Kill Switch (`423 Locked`):**
  ```json
  {
    "error": {
      "code": "fusebox_circuit_killed",
      "fuse": "kill_switch",
      "run_id": "ticket-9412",
      "message": "Circuit manually tripped by operator"
    }
  }
  ```

---

## 2. Control Plane API (`fusebox-cloud`, `:4200`)

All JSON endpoints live under `/api/v1/*` and allow CORS in local dev mode.

### Health & Summary
- `GET /healthz` → `{ "status": "ok", "service": "fusebox-cloud", "version": "0.1.0" }`
- `GET /api/v1/overview` →
  ```json
  {
    "global_killed": false,
    "policy_version": 1,
    "connected_proxies": 1,
    "active_runs": 1,
    "tripped_runs": 2,
    "pending_approvals": 1,
    "total_spend_usd": 0.42,
    "estimated_saved_usd": 485.00,
    "audit_chain_valid": true,
    "audit_entries": 18
  }
  ```

### Live Stream (SSE)
- `GET /api/v1/stream` — Server-Sent Events (`text/event-stream`) emitting `event: update` whenever runs, approvals, policies, or kill-switches change.

### Runs & Kill Switch
- `GET /api/v1/runs` → `{ "runs": [RunSummary...] }`
  - `RunSummary`: `run_id`, `tenant`, `agent`, `model`, `status` (`"closed" | "hold" | "tripped" | "completed"`), `turns`, `spent_usd`, `velocity_usd_per_min`, `estimated_saved_usd`, `tripped_fuse`, `tripped_reason`, `started_at`, `updated_at`, `events` (`[TraceEvent...]`).
- `GET /api/v1/runs/{run_id}` → Full `RunDetail` including every `TraceEvent` (`turn`, `kind`: `llm_request | llm_response | tool_call | fuse_trip | approval_requested | approval_resolved | dlp_redacted`, `model`, `tool_name`, `tool_args`, `tool_output`, `cost_usd`, `latency_ms`, `status`, `prev_hash`, `entry_hash`, `timestamp`) + `chain_valid: bool`.
- `POST /api/v1/runs/{run_id}/kill` → Immediately trips the run circuit (`status: "tripped"`, `tripped_fuse: "kill_switch"`) and broadcasts kill signal to all proxies.
- `POST /api/v1/runs/{run_id}/reset` → Re-closes a manually tripped circuit so new turns can proceed.
- `POST /api/v1/kill-switch` — Body `{ "killed": true|false }` — Toggles Global Master Breaker across all connected proxies.

### Human-in-the-Loop Approvals (With Edit-and-Approve)
- `GET /api/v1/approvals` → `{ "approvals": [ApprovalItem...] }`
  - `ApprovalItem`: `id`, `run_id`, `tenant`, `agent`, `rule_name`, `tool_name`, `original_args` (JSON string), `edited_args` (JSON string), `reason`, `status` (`"pending" | "approved" | "approved_edited" | "denied" | "expired"`), `decided_by`, `created_at`, `decided_at`.
- `POST /api/v1/approvals/{id}/decide` — Body:
  ```json
  {
    "decision": "approve | approve_edited | deny | kill_run",
    "edited_args": "{\"amount_usd\": 250, \"order\": \"ORD-88\"}",
    "decided_by": "jordan@company.com",
    "note": "Capped refund to policy limit"
  }
  ```
  - Unblocks the waiting `fusebox-proxy` HTTP call immediately!

### Deterministic Replay & CI Regression Export ("Sentry for AI Agents")
- `POST /api/v1/runs/{run_id}/replay` — Body:
  ```json
  {
    "target_model": "gpt-4o-mini",
    "max_usd_per_run": 1.00,
    "max_identical_tool_calls": 2,
    "override_system_prompt": ""
  }
  ```
  - Replays the captured trace deterministically with mocked tool responses from the original trace, re-evaluates fuses and pricing against `target_model`, and returns:
    ```json
    {
      "run_id": "ticket-9412",
      "original_model": "claude-sonnet-4",
      "target_model": "gpt-4o-mini",
      "original_cost_usd": 0.142,
      "replay_cost_usd": 0.011,
      "cost_savings_pct": 92.3,
      "original_outcome": "tripped:loop_detector@turn4",
      "replay_outcome": "tripped:loop_detector@turn2",
      "turns_replayed": 2,
      "diff": [{"turn": 1, "original_cost": 0.035, "replay_cost": 0.0027, "status": "ok", "note": "..."}],
      "exports": {
        "pytest": "...",
        "go_test": "...",
        "json_fixture": "..."
      }
    }
    ```

### Customer FinOps Attribution
- `GET /api/v1/finops` →
  ```json
  {
    "tenants": [
      {
        "tenant": "acme-corp",
        "plan_mrr_usd": 499.00,
        "spent_usd": 142.80,
        "estimated_saved_usd": 1240.00,
        "runs": 14,
        "tripped_runs": 3,
        "auto_downgrade_active": false,
        "top_agent": "billing-agent@v2.4",
        "models": {"claude-sonnet-4": 118.20, "gpt-4o-mini": 24.60}
      }
    ],
    "total_spent_usd": 184.50,
    "total_saved_usd": 1820.00
  }
  ```

### Live Policy Management & Proxy Sync
- `GET /api/v1/policy` → `{ "version": 1, "policy": PolicyObject }`
- `PUT /api/v1/policy` → Updates active fleet policy, bumps `version`, pushes to all connected proxies immediately.
- `GET /api/v1/audit/verify` → Verifies entire SHA-256 hash chain (`{ "valid": true, "entries": 42, "head_hash": "..." }`).

### Built-In Chaos Simulator (For Live Local Proof & Demos)
- `POST /api/v1/simulate/{scenario}` where `scenario` is one of:
  - `runaway_loop` — Fires a real multi-turn agent through `fusebox-proxy` repeating `search_orders(id="ORD-ERR")` until the Loop Fuse trips.
  - `oscillation` — Fires an agent bouncing `read_config` ↔ `apply_patch` until the Oscillation Detector trips.
  - `rogue_refund` — Fires a prompt-injected agent attempting `issue_refund(amount_usd=1250)` that pauses live in the Approval Queue (returns immediately once queued while the background agent awaits Jordan's click!).
  - `destructive_sql` — Fires an agent attempting `run_sql("DROP TABLE invoices")` + secret key leak (`sk-live-...`) that gets hard-blocked immediately.
  - `budget_burn` — Fires a high-token agent run that hits `max_usd_per_run` synchronously before burning past the cap.

### Internal Proxy ↔ Cloud Sync Routes
- `POST /api/v1/internal/events` — Proxy reports run turn / fuse trip / audit entry to Cloud.
- `POST /api/v1/internal/approvals` — Proxy registers a pending approval & long-polls `GET /api/v1/internal/approvals/{id}/wait` (up to 120s) until operator decides.
- `GET /api/v1/internal/policy` — Proxy polls/receives latest policy version + kill-switch flags (`GET /api/v1/internal/policy-stream` SSE).
