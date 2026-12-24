package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jordanlumley/fusebox/internal/proxy"
	"github.com/jordanlumley/fusebox/pkg/obs"
	"github.com/jordanlumley/fusebox/pkg/policy"
)

var version = "dev"

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "demo":
			os.Exit(runDemoCommand(os.Args[2:]))
		case "run":
			os.Exit(runWrapCommand(os.Args[2:]))
		}
	}

	host := flag.String("host", envOrDefault("HOST", "127.0.0.1"), "HTTP bind host (default 127.0.0.1; use 0.0.0.0 to expose on all interfaces)")
	port := flag.String("port", envOrDefault("PORT", "4100"), "HTTP listen port")
	upstreamURL := flag.String("upstream", envOrDefault("UPSTREAM_URL", "https://api.openai.com"), "Default upstream LLM or MCP base URL")
	openaiUpstream := flag.String("openai-upstream", envOrDefault("OPENAI_UPSTREAM_URL", ""), "Optional OpenAI upstream base URL for /v1/chat/completions and /v1/responses")
	anthropicUpstream := flag.String("anthropic-upstream", envOrDefault("ANTHROPIC_UPSTREAM_URL", ""), "Optional Anthropic upstream base URL for /v1/messages")
	geminiUpstream := flag.String("gemini-upstream", envOrDefault("GEMINI_UPSTREAM_URL", ""), "Optional Google Gemini upstream base URL for /v1beta/models/...")
	mcpUpstream := flag.String("mcp-upstream", envOrDefault("MCP_UPSTREAM_URL", ""), "Optional dedicated upstream URL for /mcp JSON-RPC traffic")
	rehearse := flag.Bool("rehearse", false, "Withhold external MCP writes and return structured rehearsal responses")
	rehearseAllow := flag.String("rehearse-allow", "", "Comma-separated read-only MCP tool glob patterns still dispatched in --rehearse mode")
	mcpAllow := flag.String("mcp-allow", "", "Comma-separated MCP tools/list allowlist glob patterns to reduce context tokens")
	mcpLock := flag.String("mcp-lock", "", "Optional fusebox.lock SHA-256 MCP tool schema lockfile path")
	mcpLockUpdate := flag.Bool("mcp-lock-update", false, "Write or update --mcp-lock from live tools/list definitions")
	cloudURL := flag.String("cloud", envOrDefault("CLOUD_URL", ""), "Optional control plane URL for live policy sync and remote approvals")
	apiKey := flag.String("api-key", envOrDefault("FUSEBOX_API_KEY", ""), "Optional Bearer API key (proxy:ingest) for control plane sync")
	policyFile := flag.String("policy", envOrDefault("POLICY_FILE", "fusebox.yaml"), "Path to fusebox.yaml policy file")
	auditFile := flag.String("audit", envOrDefault("AUDIT_FILE", ""), "Optional append-only SHA-256 JSONL audit ledger path")
	showVersion := flag.Bool("version", false, "Print version and exit")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, `fusebox-proxy %s — zero-dependency AI agent circuit breaker, Run Receipt CLI & MCP firewall

Usage:
  fusebox-proxy run [flags] -- <command> [args...]   Wrap an agent command with a hard cap & Run Receipt
  fusebox-proxy demo [flags]                         Run a zero-key local demo of DLP, holds & loop trips
  fusebox-proxy [flags]                              Start persistent local / sidecar HTTP proxy

Examples:
  fusebox-proxy run --budget 2.00 --rehearse -- claude -p "Triage ticket #4812"
  fusebox-proxy demo --cloud= --skip-approval
  fusebox-proxy --port 4100 --upstream https://api.openai.com --policy ./fusebox.yaml

Run "fusebox-proxy run --help" or "fusebox-proxy demo --help" for subcommand flags.

Proxy daemon flags:
`, version)
		flag.PrintDefaults()
	}
	flag.Parse()

	if *showVersion {
		fmt.Printf("fusebox-proxy %s\n", version)
		return
	}

	logger := obs.NewLogger("fusebox-proxy", slog.LevelInfo)
	metrics := obs.NewRegistry()

	policyExplicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "policy" {
			policyExplicit = true
		}
	})
	if strings.TrimSpace(os.Getenv("POLICY_FILE")) != "" {
		policyExplicit = true
	}

	pol := policy.DefaultPolicy()
	if *policyFile != "" {
		loaded, err := policy.LoadFile(*policyFile)
		if err == nil {
			pol = loaded
			logger.Info("loaded policy", "policy_file", *policyFile, "tool_rules", len(pol.Tools))
		} else if !policyExplicit && errors.Is(err, os.ErrNotExist) {
			logger.Info("using built-in default policy", "policy_file", *policyFile, "reason", "default file not found")
		} else {
			logger.Error("failed to load policy file", "policy_file", *policyFile, "error", err.Error())
			os.Exit(1)
		}
	}

	p, err := proxy.New(proxy.Config{
		UpstreamURL:          *upstreamURL,
		OpenAIUpstreamURL:    *openaiUpstream,
		AnthropicUpstreamURL: *anthropicUpstream,
		GeminiUpstreamURL:    *geminiUpstream,
		MCPUpstreamURL:       *mcpUpstream,
		RehearsalMode:        *rehearse,
		RehearsalAllowTools:  splitCSVPatterns(*rehearseAllow),
		MCPAllowTools:        splitCSVPatterns(*mcpAllow),
		MCPLockFile:          *mcpLock,
		MCPLockUpdate:        *mcpLockUpdate,
		CloudURL:             *cloudURL,
		APIKey:               *apiKey,
		Policy:               pol,
		AuditFile:            *auditFile,
		Logger:               logger,
		Metrics:              metrics,
	})
	if err != nil {
		logger.Error("proxy init failed", "error", err.Error())
		os.Exit(1)
	}
	defer p.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if strings.TrimSpace(*cloudURL) != "" {
		p.StartSync(ctx)
		logger.Info("live policy sync enabled", "cloud_url", *cloudURL, "auth_enabled", strings.TrimSpace(*apiKey) != "")
	}

	handler := obs.RequestID(obs.RecoverAndLog(logger, metrics, p))
	addr := net.JoinHostPort(strings.TrimSpace(*host), strings.TrimPrefix(*port, ":"))
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	ln, err := listenTCP(addr, logger)
	if err != nil {
		os.Exit(1)
	}

	logger.Info("listening", "version", version, "addr", "http://"+addr, "upstream_url", *upstreamURL)

	srvErrCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			srvErrCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-srvErrCh:
		logger.Error("server error", "error", err.Error())
	}
	logger.Info("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func listenTCP(addr string, logger *slog.Logger) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		if isAddrInUse(err) {
			if logger != nil {
				logger.Error("port already in use; retry with --port 4101 or stop existing fusebox-proxy", "addr", addr, "error", err.Error())
			}
			return nil, fmt.Errorf("port %s already in use; retry with --port 4101 or stop existing fusebox-proxy: %w", addr, err)
		}
		if logger != nil {
			logger.Error("listen failed", "addr", addr, "error", err.Error())
		}
		return nil, err
	}
	return ln, nil
}

func isAddrInUse(err error) bool {
	if errors.Is(err, syscall.EADDRINUSE) {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "address already in use")
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
