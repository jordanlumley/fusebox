# Fusebox (Open-Source Data Plane) — Engineering & Quality Standards

## 1. Non-Negotiable Invariants
1. **Zero External Runtime Dependencies:** `go.mod` in `~/Projects/fusebox` MUST remain Go 1.24 stdlib-only (`require` block empty). This eliminates transitive supply-chain risk next to customer master API keys.
2. **Synchronous Safety on the Hot Path:** Spend caps, velocity caps, kill switches, loop checks, and secret DLP MUST execute synchronously *before* dispatching upstream. Never rely on asynchronous database writes to enforce a hard budget ceiling.
3. **Sub-Millisecond Overhead Gate:** Proxy hot-path overhead (`BenchmarkProxyOverhead`) MUST stay under **1.0 ms/op** (current baseline: `~0.10 ms/op`).
4. **Zero Plaintext Secret Leakage:** Upstream `Authorization` and `x-api-key` headers are never logged, persisted to audit ledgers, or forwarded to `fusebox-cloud`.
5. **Race-Free Concurrency:** Every stateful fuse, ledger, and SSE hub is guarded under `-race` in CI and local pre-push.

---

## 2. Go Coding & Naming Conventions
- **Packages:** Short, lowercase, singular domain names (`policy`, `pricing`, `audit`, `fuses`, `proxy`, `protocol`). Avoid `utils`, `common`, or `helpers`.
- **Error Handling:** Wrap errors with `fmt.Errorf("<context>: %w", err)`; export sentinel errors (`ErrBudgetTripped`, `ErrLoopDetected`, `ErrPolicyDenied`) for `errors.Is` matching.
- **Wire JSON:** Strict `snake_case` JSON field names matching `docs/API_CONTRACT.md` 1:1.
- **HTTP Headers:** Prefix all custom headers with `X-Fusebox-*` (`X-Fusebox-Run-Id`, `X-Fusebox-Tenant`, `X-Fusebox-Agent`, `X-Fusebox-Env`, `X-Fusebox-Capabilities`).
- **Structured Error Envelope:** Every non-2xx proxy or API error returns:
  ```json
  {
    "error": {
      "code": "fusebox_<reason>",
      "fuse": "<fuse_name>",
      "run_id": "<run_id>",
      "message": "Human-readable explanation"
    }
  }
  ```

---

## 3. Testing & Verification Gates

Every change MUST pass `make verify` before commit/push:
1. `go vet ./...` — zero warnings.
2. `go test -race -count=1 ./...` — all unit, table-driven policy/loop, and end-to-end proxy tests pass with zero external network calls.
3. `go test -bench=BenchmarkProxyOverhead -benchmem ./internal/proxy` — verify `< 1ms/op` overhead.
4. `CGO_ENABLED=0 go build ./cmd/fusebox-proxy` — verify static single-binary compilation and `< 15 MB` size.
5. **Zero-dep check:** Verify `go.mod` contains no `require` lines.

### Required Test Coverage per Feature
- **New fuse rule:** Table-driven tests covering allow, deny, boundary value (`== limit` vs `> limit`), and concurrent goroutines under `-race`.
- **New protocol adapter (OpenAI / Anthropic / MCP):** Both non-streaming and streaming (or JSON-RPC) round-trips plus `approve`, `approve_edited` (verifying mutated JSON args), `deny`, and `kill_run`.
- **Audit changes:** Verify `VerifyChain()` succeeds on valid chains and returns `false` on any single-byte mutation of payload, timestamp, or `prev_hash`.

---

## 4. Git & Commit Hygiene
- Keep commits small, scoped, and imperative (`Add MCP tools/call policy interception`).
- Never bypass `.githooks/pre-push` (`--no-verify` prohibited for normal pushes).
- Leave AI attribution out of commits, PRs, and code comments.
