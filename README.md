<p align="center">
  <img src="assets/logo.svg" width="76" height="76" alt="Fusebox logo" />
</p>

<h1 align="center">Fusebox</h1>

<p align="center">
  <strong>Zero-dependency AI agent circuit-breaker &amp; blast-radius firewall for OpenAI, Anthropic, and MCP traffic.</strong>
</p>

<p align="center">
  <a href="https://github.com/jordanlumley/fusebox/actions/workflows/ci.yml"><img src="https://github.com/jordanlumley/fusebox/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://github.com/jordanlumley/fusebox/releases"><img src="https://img.shields.io/github/v/release/jordanlumley/fusebox?color=F97316" alt="Release" /></a>
  <img src="https://img.shields.io/badge/go-1.24%20(0%20deps)-00ADD8" alt="Go 1.24 zero dependencies" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-34D399" alt="Apache 2.0 License" /></a>
</p>

---

AI agents fail in ways standard API gateways never catch: infinite tool loops burning hundreds of dollars overnight, prompt-injected destructive SQL or oversized refunds, and accidental secret leaks in outbound prompts.

**Fusebox** is a single static Go binary (`~6 MB`, **0 external dependencies**, **`~0.10 ms` overhead**) that sits between your agents and OpenAI, Anthropic, or MCP servers — tripping circuits synchronously *before* damage happens.

## Install

### One-line installer (macOS & Linux)
```bash
curl -fsSL https://raw.githubusercontent.com/jordanlumley/fusebox/main/scripts/install.sh | sh
```

### Go install
```bash
go install github.com/jordanlumley/fusebox/cmd/fusebox-proxy@latest
```

### Docker
```bash
docker build -f deploy/Dockerfile -t fusebox-proxy .
docker run -p 4100:4100 -v $(pwd)/fusebox.yaml:/etc/fusebox/fusebox.yaml fusebox-proxy
```

---

## 60-Second Quickstart

### Option A: Wrap any agent run in one command (`fusebox-proxy run`)
Zero server setup, zero account required. Starts an ephemeral local proxy, injects `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `GEMINI_BASE_URL`, `FUSEBOX_MCP_URL`, and `FUSEBOX_RUN_ID`, enforces your cap across parallel sub-agents, and prints a **Run Receipt** on exit:

```bash
# Hard $2 cap + accurate cache-aware Run Receipt
fusebox-proxy run --budget 2.00 -- claude -p "Fix failing checkout tests"

# Rehearsal mode (read MCP tools run normally; external writes withheld & reported)
# + MCP tools/list context dieting + SHA-256 lockfile rug-pull protection
fusebox-proxy run \
  --budget 2.00 \
  --mcp-upstream https://mcp.example.com/mcp \
  --rehearse --rehearse-allow "get_*,list_*" \
  --mcp-allow "get_*,issue_refund" \
  --mcp-lock ./fusebox.lock --mcp-lock-update \
  --receipt-json ./receipt.json \
  -- my-agent-command
```

**GitHub Actions (PR Run Receipt in `$GITHUB_STEP_SUMMARY`)**
```yaml
- uses: jordanlumley/fusebox@v0.5.0
  with:
    budget: "2.00"
    rehearse: "true"
    command: "python agent.py --task triage"
```

### Option B: Run as a persistent local / sidecar proxy
```bash
fusebox-proxy --upstream https://api.openai.com --policy ./fusebox.yaml
```
*(Or test all fuses locally right now with `$0` API spend: `git clone https://github.com/jordanlumley/fusebox && cd fusebox && make demo`)*

Point your SDK at `http://127.0.0.1:4100` (2 lines, zero SDK lock-in):

**Python (OpenAI SDK)**
```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:4100/v1",
    default_headers={
        "X-Fusebox-Agent": "billing-agent@v2.4",
        "X-Fusebox-Tenant": "acme-corp",
        "X-Fusebox-Run-Id": "ticket-9412",
    },
)
```

**Anthropic (`/v1/messages`) & Streaming (`stream: true`)**
```bash
fusebox-proxy --upstream https://api.anthropic.com --policy ./fusebox.yaml
```
Point your Anthropic SDK `base_url` to `http://127.0.0.1:4100`. Full zero-buffering SSE pass-through (`stream: true`) is supported for both OpenAI and Anthropic, with live streamed token usage and tool-call extraction.

**MCP Tool Gate (`POST /mcp`)**
Route JSON-RPC 2.0 `tools/call` traffic through `http://127.0.0.1:4100/mcp` to block destructive tool invocations before they ever reach downstream MCP servers.

---

## How It Works

```text
  Your Agent (Python / TypeScript / Go / MCP Client)
                        │
                        ▼  (base_url = http://127.0.0.1:4100)
  ┌──────────────────────────────────────────────────────────────┐
  │                 fusebox-proxy (~6 MB static Go)              │
  │                                                              │
  │  1. Spend & Velocity Fuse   -> 429 fusebox_budget_tripped    │
  │  2. Loop & Thrash Fuse      -> 429 fusebox_loop_tripped      │
  │  3. Blast-Radius & DLP Fuse -> 403 fusebox_policy_denied     │
  │  4. SHA-256 Hash-Chained Audit Ledger (tamper-evident JSONL) │
  │  5. /metrics (Prometheus) · /readyz · Redacted slog JSON     │
  └─────────────────────┬────────────────────────────────────────┘
                        │  (API keys stay inside your laptop/VPC)
                        ▼
           OpenAI  ·  Anthropic  ·  MCP Servers
```

### The 3 Synchronous Fuses
| Fuse | What It Catches | Enforcement |
|---|---|---|
| **Spend & Velocity** | Per-run dollar caps, `$/min` burn spikes, max turns/tokens, and automatic per-tenant model downgrade (e.g. `gpt-4o` → `gpt-4o-mini`). | `429 fusebox_budget_tripped` or transparent model downgrade |
| **Loop & Oscillation** | Identical repeating tool calls (`3× search_orders`), `A ↔ B` oscillation thrash, and Jaccard near-duplicate prompt loops. | `429 fusebox_loop_tripped` |
| **Blast-Radius & DLP** | Regex/numeric tool policies (e.g. block `DROP TABLE`, hold `issue_refund > $500`), plus outbound secret egress blocking (`sk-`, `AKIA`, `ghp_`, PEM keys). | `403 fusebox_policy_denied` or approval hold |

---

## Declarative Policy (`fusebox.yaml`)

```yaml
limits:
  max_usd_per_run: 2.00
  max_usd_per_minute: 0.75
  max_turns_per_run: 20

loop_detection:
  max_identical_tool_calls: 3
  detect_oscillation: true
  similarity_threshold: 0.88

tenant_downgrade:
  enabled: true
  monthly_spend_threshold_usd: 250.00
  fallback_model: gpt-4o-mini

dlp:
  block_secrets_egress: true
  redact_pii_in_logs: true

tools:
  - name: block-destructive-sql
    match: run_sql
    when_args_match: "(?i)(drop\\s+table|truncate|delete\\s+from)"
    action: deny
    reason: Destructive SQL statements are blocked by policy

  - name: approve-high-refund
    match: issue_refund
    when_arg_gt: "amount_usd:500"
    action: require_approval
    reason: Refunds above $500 require Finance/Ops approval
```

---

## Observability & Performance

Every `fusebox-proxy` instance ships with production observability out of the box (still zero external dependencies):
- **`GET /healthz`** & **`GET /readyz`** — Kubernetes liveness and readiness probes (see [deploy/k8s-sidecar.yaml](deploy/k8s-sidecar.yaml)).
- **`GET /metrics`** — Prometheus text exposition (`fusebox_proxy_requests_total`, `fusebox_proxy_trips_total`, `fusebox_proxy_streaming_requests_total`, HTTP latency histograms).
- **Structured `log/slog` JSON logs** — automatic `X-Request-Id` correlation and secret redaction.

| Benchmark (`Apple M5 Max`, `go test -bench`) | Latency | Memory / Request | External Dependencies |
|---|---|---|---|
| `BenchmarkProxyOverhead` | **`0.101 ms/op`** (`101,460 ns/op`) | `22.5 KB/op` | **0** (`go.mod` stdlib only) |

```bash
make test    # go vet + full -race test suite
make bench   # measure proxy overhead locally
make demo    # run all chaos scenarios against a $0 mock upstream
```

---

## Repository Layout

- `cmd/fusebox-proxy` — Static HTTP/SSE/MCP proxy binary
- `cmd/fusebox-chaos` — Zero-cost mock upstream & incident chaos generator
- `pkg/fuses` — Synchronous 3-fuse circuit-breaker engine
- `pkg/policy` — Declarative `fusebox.yaml` parser and tool evaluator
- `pkg/audit` — Tamper-evident SHA-256 hash-chained JSONL ledger
- `pkg/obs` — Zero-dep `slog` JSON redaction, `X-Request-Id`, and Prometheus `/metrics`
- `pkg/protocol` — Canonical headers, error envelopes, and shared types
- `deploy/` — Distroless `Dockerfile` and Kubernetes sidecar manifest

## Documentation
- [Architecture](docs/ARCHITECTURE.md)
- [API Contract](docs/API_CONTRACT.md)
- [Engineering Standards](docs/STANDARDS.md)
- [Security Policy](SECURITY.md)

## Optional: Fleet Control Plane
`fusebox-proxy` runs 100% standalone under the Apache 2.0 license. For multi-node fleet policy push (`<1s` SSE), interactive Slack/web **Edit-and-Approve**, **Deterministic Trace Replay** with CI test exports, per-tenant FinOps, and a hosted MCP server for Claude/ChatGPT, connect proxies via `--cloud <control-plane-url> --api-key <fb_live_...>`.

## License
[Apache 2.0](LICENSE)
