package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/fusebox-dev/fusebox/pkg/chaos"
)

func main() {
	proxyURL := flag.String("proxy", envOrDefault("PROXY_URL", "http://127.0.0.1:4100"), "Target fusebox-proxy URL")
	scenario := flag.String("scenario", "all", "Scenario to run: runaway_loop | oscillation | rogue_refund | destructive_sql | budget_burn | all")
	timeout := flag.Duration("timeout", 30*time.Second, "Scenario timeout")
	flag.Parse()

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
