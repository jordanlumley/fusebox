# Fusebox (Open-Source Data Plane) — Infrastructure & Deployment Map

## 1. Local Development Topology (`$0` Spend)

```text
[ Developer Laptop ]
  ├── fusebox-proxy  (:4100)  ← Open-source static Go binary (~/Projects/fusebox)
  ├── fusebox-cloud  (:4200)  ← Commercial Control Plane API (~/Projects/fusebox-cloud/api)
  ├── fusebox-web    (:5173)  ← React + TS + Vite Control Room (~/Projects/fusebox-cloud/web)
  └── mock-upstream  (:4300)  ← Deterministic chaos LLM/MCP upstream (or Ollama :11434)
```

### Quick Local Commands
- Proxy standalone (local YAML only): `fusebox-proxy --policy ./fusebox.yaml --port 4100 --upstream http://127.0.0.1:4300`
- Proxy paired with local Control Plane: `CLOUD_URL=http://127.0.0.1:4200 fusebox-proxy`
- Proxy wired to local Ollama (`qwen2.5:14b`): `UPSTREAM_URL=http://127.0.0.1:11434 fusebox-proxy`

---

## 2. How Customers Deploy `fusebox-proxy` in Production

### Mode A — Self-Hosted Sidecar / VPC (Team & Enterprise Default)
- **Container:** Multi-stage static Go build onto `gcr.io/distroless/static-debian12:nonroot` (`< 15 MB`, zero shell, zero package manager, non-root UID `65532`).
- **Kubernetes Pattern:** Runs either as a **Deployment behind an internal ClusterIP Service** (`http://fusebox-proxy.ai.svc.cluster.local:4100`) or a **Pod Sidecar** (`http://127.0.0.1:4100`).
- **Privacy Guarantee (Metadata-Only Mode):** Customer OpenAI/Anthropic API keys stay inside their VPC; `fusebox-proxy` sends only hashed run IDs, token counts, costs, tool names, and policy/approval events over TLS to `cloud.fusebox.dev` (with optional full-trace capture for Replay).
- **Horizontal Scaling (Step 2):** Optional Redis sidecar/cluster using atomic Lua scripts (`INCRBYFLOAT` + sliding velocity window + loop ring buffer) so multi-replica K8s pods share exact budgets without Enterprise Raft lock-in.

### Mode B — Zero-Ops Hosted Edge (Pro Cloud Tier)
- Customers who do not want to run containers point `base_url` directly at Fusebox-managed multi-region edge proxies (`https://edge.fusebox.dev/v1`) running on Fly.io / Google Cloud Run, authenticated with a scoped `fb_live_*` gateway key issued by `fusebox-cloud`.

---

## 3. Release & Supply-Chain Security (Post-LiteLLM Standard)
- **Reproducible static builds:** `CGO_ENABLED=0 GOOS=<os> GOARCH=<arch> go build -trimpath -ldflags="-s -w"`
- **Distribution channels:** GitHub Releases (signed SHA-256 checksums + Cosign/SLSA provenance), Homebrew tap (`brew install fusebox-dev/tap/fusebox`), and signed GHCR Distroless images (`ghcr.io/fusebox-dev/proxy`).
- **Never published via PyPI or npm** as a runtime engine—eliminating Python/Node supply-chain vectors entirely.
