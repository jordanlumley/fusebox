# Fusebox (Open-Source Data Plane) — Architecture

**Repository:** `~/Projects/fusebox` (Public · Apache-2.0)  
**Companion Private Repo:** `~/Projects/fusebox-cloud` (Proprietary SaaS Control Plane & Web App)

---

## 1. Why Two Separate Repositories?

Post the March 2026 LiteLLM PyPI supply-chain incident, engineering teams will not route production OpenAI, Anthropic, or MCP master credentials through opaque binaries or bloated dependency trees.

Splitting into two repos enforces a **hard licensing, security, and trust boundary** from Day 1:

| Boundary | `fusebox` (This Repo — Apache 2.0) | `fusebox-cloud` (Private Commercial Repo) |
|---|---|---|
| **Role** | Auditable Data Plane Proxy + Shared Wire Protocol | SaaS Control Plane API, Entitlements, Replay, FinOps, Slack/SSO, Web UI |
| **Runtime Dependencies** | **Zero external Go dependencies** (Go 1.24 stdlib only) | Imports `github.com/fusebox-dev/fusebox/pkg/protocol` + Postgres/Redis/Stripe/React |
| **Binary Footprint** | `< 15 MB` static `CGO_ENABLED=0` binary (`< 1ms` overhead) | Cloud Run / Fly.io API + Cloudflare Pages SPA |
| **Data Custody** | Runs inside customer laptop or VPC; API keys never leave customer infra | Receives only telemetry/approvals (supports metadata-only mode with redacted prompts) |
| **Import Direction** | **Never** imports `fusebox-cloud` | Imports `fusebox/pkg/protocol` cleanly via versioned Go module |

---

## 2. Target Repository Layout (`~/Projects/fusebox`)

```text
fusebox/
├── cmd/
│   ├── fusebox-proxy/      # Static data-plane binary (:4100)
│   └── fusebox-chaos/      # Standalone runaway-agent & rogue-tool chaos CLI
├── pkg/
│   └── protocol/           # Public Go contract shared with fusebox-cloud & SDKs
│                           # (Headers, Policy, RunSummary, TraceEvent, Approval, ErrorEnvelope, Capabilities)
├── internal/
│   ├── policy/             # Zero-dep YAML policy parser & rule matcher
│   ├── pricing/            # Deterministic model token pricing table
│   ├── audit/              # SHA-256 hash-chained tamper-evident JSONL ledger
│   ├── fuses/              # Synchronous 3-fuse circuit-breaker engine
│   ├── proxy/              # OpenAI, Anthropic, and MCP reverse proxy + Edit-and-Approve
│   └── chaos/              # Zero-cost deterministic mock upstream + 5 incident scenarios
├── deploy/
│   ├── Dockerfile          # Multi-stage scratch/distroless static build
│   └── k8s-sidecar.yaml    # Ready-to-apply Kubernetes sidecar manifest
├── docs/
│   ├── ARCHITECTURE.md     # This document
│   ├── API_CONTRACT.md     # Exact HTTP/SSE/MCP wire specification
│   ├── STANDARDS.md        # Code, testing, benchmark, and naming rules
│   └── INFRASTRUCTURE.md   # Local dev, customer VPC sidecar, and release signing
├── fusebox.yaml            # Default declarative circuit-breaker policy
├── Makefile
├── LICENSE                 # Apache 2.0
└── README.md
```

---

## 3. Core Request Lifecycle (Data Plane)

Every request traverses a strictly ordered, synchronous pipeline inside `fusebox-proxy`:

```text
Agent / SDK (1-line base_url swap)
   │  Headers: X-Fusebox-Run-Id, X-Fusebox-Tenant, X-Fusebox-Agent, X-Fusebox-Env
   ▼
[1. Kill-Switch & Capability Gate]  ──► 423 fusebox_circuit_killed (Global or per-run kill)
   │                                ──► 403 fusebox_capability_required (if MCP/feature gated)
   ▼
[2. Outgoing Secret DLP Fuse]       ──► 403 fusebox_policy_denied (sk-, AKIA, ghp_, PEM keys)
   │
   ▼
[3. Spend, Velocity & Turn Fuse]    ──► 402 fusebox_budget_tripped (synchronous in-memory check)
   │                                    + Tenant auto-downgrade model rewrite if threshold crossed
   ▼
[4. Loop & Thrash Fuse]             ──► 429 fusebox_loop_tripped (identical hash, A↔B cycle, Jaccard thrash)
   │
   ▼
[5. Upstream Forward]               ──► OpenAI /v1/chat/completions | Anthropic /v1/messages | MCP /mcp
   │
   ▼
[6. Pre-Execution Tool Interception]
   ├── Policy: allow            ──► Return 200 OK to agent + record cost & SHA-256 audit entry
   ├── Policy: deny             ──► 403 fusebox_policy_denied (agent NEVER sees tool call)
   └── Policy: require_approval ──► Hold HTTP connection -> wait on Cloud Approval Queue
                                    ├── approve        -> forward original tool call
                                    ├── approve_edited -> rewrite tool arguments JSON in-flight -> 200 OK
                                    ├── deny           -> 403 fusebox_policy_denied
                                    └── kill_run       -> trip circuit -> 423 fusebox_circuit_killed
```

---

## 4. Canonical Domain Glossary (Shared Across Proxy, Cloud, API & UI)

Every backend struct, database column, API route, error code, and frontend component MUST use these exact terms:

| Term | Identifier | Canonical Values / Meaning |
|---|---|---|
| **Circuit / Run** | `run_id` | One isolated agent execution (`X-Fusebox-Run-Id`). States: `closed` (healthy), `hold` (awaiting approval), `tripped` (fuse blown or killed), `completed` (finished). |
| **Fuse** | `fuse` | One safety boundary: `spend_cap`, `velocity_cap`, `loop_detector`, `blast_radius`, `dlp_secret`, `kill_switch`. |
| **Policy** | `policy_version` | Declarative ruleset (`fusebox.yaml` locally or pushed live from `fusebox-cloud`). |
| **Approval** | `approval_id` | Paused tool/MCP invocation waiting for human decision: `approve`, `approve_edited`, `deny`, `kill_run`. |
| **Tenant** | `tenant_id` | Downstream customer org (`X-Fusebox-Tenant`) for margin attribution & auto-downgrade. |
| **Capability** | `capability` | Feature gate token enforced by `fusebox-cloud` (and optionally synced to `fusebox-proxy`): `core_proxy`, `mcp_gate`, `cloud_replay`, `slack_approvals`, `fleet_sync`, `soc2_audit`, `hosted_edge`. |
