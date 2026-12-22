# Fusebox

**Circuit breakers, pre-execution blast-radius guardrails, and deterministic trace replay for production AI agents.**

Zero third-party Go dependencies (`go.mod` uses Go 1.24 stdlib only). Single static binary Data Plane (`fusebox-proxy`) + live Control Plane (`fusebox-cloud`).

## Architecture

- **`fusebox-proxy` (`:4100`)** — Open-source Data Plane proxy running in your laptop or VPC. Keeps API keys local, enforces 3 synchronous in-memory fuses (`<1ms`), intercepts OpenAI (`/v1/chat/completions`), Anthropic (`/v1/messages`), and MCP (`POST /mcp`) traffic, and syncs live policy updates and human approvals with the Control Plane.
- **`fusebox-cloud` (`:4200`)** — Commercial Control Plane hosting the Breaker Panel UI, Human-in-the-Loop Approval Queue with live **Edit-and-Approve** JSON argument rewriting, **Deterministic Trace Replay** with Pytest/Go/JSON CI exports, per-tenant **FinOps** attribution, and **SHA-256 hash-chained** audit verification.
- **`fusebox-chaos`** — Built-in zero-cost incident simulator that sends real multi-turn agent traffic through `fusebox-proxy`.

## Quick Start (Zero API Spend)

```bash
make dev
```

Open **http://127.0.0.1:4200** and trigger any chaos incident (`runaway_loop`, `oscillation`, `rogue_refund`, `destructive_sql`, `budget_burn`).

## Testing & Benchmarks

```bash
make test
make bench
```

## Policy (`fusebox.yaml`)

Edit `fusebox.yaml` locally or update fleet policy live from the Control Plane UI (`PUT /api/v1/policy`), pushed to all connected proxies in `<1s` via SSE.
