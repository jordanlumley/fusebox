package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/fusebox-dev/fusebox/internal/proxy"
	"github.com/fusebox-dev/fusebox/pkg/obs"
	"github.com/fusebox-dev/fusebox/pkg/policy"
)

func main() {
	port := flag.String("port", envOrDefault("PORT", "4100"), "HTTP listen port")
	upstreamURL := flag.String("upstream", envOrDefault("UPSTREAM_URL", "http://127.0.0.1:4300"), "Upstream LLM/MCP base URL")
	cloudURL := flag.String("cloud", envOrDefault("CLOUD_URL", "http://127.0.0.1:4200"), "Fusebox Control Plane URL (empty for standalone mode)")
	apiKey := flag.String("api-key", envOrDefault("FUSEBOX_API_KEY", ""), "Optional Fusebox API key (proxy:ingest) for cloud sync auth")
	policyFile := flag.String("policy", envOrDefault("POLICY_FILE", "fusebox.yaml"), "Path to fusebox.yaml policy file")
	auditFile := flag.String("audit", envOrDefault("AUDIT_FILE", ""), "Optional append-only JSONL audit ledger path")
	flag.Parse()

	logger := obs.NewLogger("fusebox-proxy", slog.LevelInfo)
	metrics := obs.NewRegistry()

	pol := policy.DefaultPolicy()
	if *policyFile != "" {
		if loaded, err := policy.LoadFile(*policyFile); err == nil {
			pol = loaded
			logger.Info("loaded policy", "policy_file", *policyFile, "tool_rules", len(pol.Tools))
		} else {
			logger.Warn("using default policy", "error", err.Error())
		}
	}

	p, err := proxy.New(proxy.Config{
		UpstreamURL: *upstreamURL,
		CloudURL:    *cloudURL,
		APIKey:      *apiKey,
		Policy:      pol,
		AuditFile:   *auditFile,
		Logger:      logger,
		Metrics:     metrics,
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
		logger.Info("live policy sync connected", "cloud_url", *cloudURL, "api_key_configured", strings.TrimSpace(*apiKey) != "")
	}

	handler := obs.RequestID(obs.RecoverAndLog(logger, metrics, p))
	addr := ":" + strings.TrimPrefix(*port, ":")
	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("listening", "addr", "http://127.0.0.1"+addr, "upstream_url", *upstreamURL)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server error", "error", err.Error())
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
