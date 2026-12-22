package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jordanlumley/fusebox/pkg/chaos"
)

func main() {
	proxyURL := flag.String("proxy", envOrDefault("PROXY_URL", "http://127.0.0.1:4100"), "Target fusebox-proxy URL")
	scenario := flag.String("scenario", "all", "Scenario to run: runaway_loop | oscillation | rogue_refund | destructive_sql | budget_burn | all")
	timeout := flag.Duration("timeout", 30*time.Second, "Scenario timeout")
	serveMock := flag.Bool("serve-mock", false, "Run the deterministic $0 mock OpenAI/Anthropic/MCP upstream server and exit on signal")
	mockPort := flag.String("mock-port", envOrDefault("MOCK_UPSTREAM_PORT", "4300"), "Listen port for -serve-mock")
	flag.Parse()

	if *serveMock {
		addr := ":" + strings.TrimPrefix(*mockPort, ":")
		srv := &http.Server{
			Addr:              addr,
			Handler:           chaos.NewMockUpstreamHandler(),
			ReadHeaderTimeout: 10 * time.Second,
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		go func() {
			fmt.Fprintf(os.Stderr, "[fusebox-mock] listening on http://127.0.0.1%s ($0 deterministic mock LLM/MCP upstream)\n", addr)
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				fmt.Fprintf(os.Stderr, "[fusebox-mock] error: %v\n", err)
				os.Exit(1)
			}
		}()
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		return
	}

	scenarios := []string{*scenario}
	if *scenario == "all" {
		scenarios = []string{"runaway_loop", "oscillation", "destructive_sql", "budget_burn"}
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	for _, sc := range scenarios {
		res, err := chaos.RunScenario(ctx, *proxyURL, sc)
		if err != nil {
			fmt.Fprintf(os.Stderr, "[fusebox-chaos] scenario %s failed: %v\n", sc, err)
			os.Exit(1)
		}
		raw, _ := json.MarshalIndent(res, "", "  ")
		fmt.Println(string(raw))
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
