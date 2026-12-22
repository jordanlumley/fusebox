# Security Policy

Fusebox is designed to keep your LLM API keys, prompts, and tool arguments inside your own network boundary.

## Security Architecture
- **Zero external dependencies:** `go.mod` uses the Go 1.24 standard library exclusively, minimizing supply-chain attack surface.
- **No credential exfiltration:** `fusebox-proxy` forwards `Authorization` / `x-api-key` headers directly to your configured upstream provider and scrubs secret patterns (`sk-`, `fb_live_`, `AKIA`, `ghp_`, PEM keys, `Bearer` tokens) from structured JSON logs automatically.
- **Pre-execution enforcement:** Destructive tool policies, loop detection, spend ceilings, and secret DLP checks evaluate synchronously before upstream requests or tool calls execute.

## Reporting a Vulnerability
Please do **not** open a public GitHub issue for security vulnerabilities.

Instead, use [GitHub Private Vulnerability Reporting](https://github.com/jordanlumley/fusebox/security/advisories/new) on this repository with reproduction steps and impact details. You can expect an initial response within 48 hours.
