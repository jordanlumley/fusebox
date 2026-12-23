package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestRunDemoEndToEndWithLiveApproval(t *testing.T) {
	var mu sync.Mutex
	seenRuns := make(map[string]protocol.RunSummary)
	approvalChs := make(map[string]chan protocol.ApprovalDecision)
	var approvalReceived string

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/internal/policy", func(w http.ResponseWriter, r *http.Request) {
		p := policy.DefaultPolicy()
		killed := false
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(protocol.PolicySyncPayload{
			Type:         "policy",
			Version:      1,
			Policy:       &p,
			GlobalKilled: &killed,
		})
	})
	mux.HandleFunc("GET /api/v1/internal/policy-stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		p := policy.DefaultPolicy()
		killed := false
		raw, _ := json.Marshal(protocol.PolicySyncPayload{
			Type:         "policy",
			Version:      1,
			Policy:       &p,
			GlobalKilled: &killed,
		})
		_, _ = fmt.Fprintf(w, "event: policy\ndata: %s\n\n", raw)
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	})
	mux.HandleFunc("POST /api/v1/internal/events", func(w http.ResponseWriter, r *http.Request) {
		var ev protocol.CloudEventPayload
		if json.NewDecoder(r.Body).Decode(&ev) == nil && ev.Run.RunID != "" {
			mu.Lock()
			seenRuns[ev.Run.RunID] = ev.Run
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("POST /api/v1/internal/approvals", func(w http.ResponseWriter, r *http.Request) {
		var req protocol.ApprovalRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.ID == "" {
			req.ID = "apr-mock-1"
		}
		ch := make(chan protocol.ApprovalDecision, 1)
		mu.Lock()
		approvalChs[req.ID] = ch
		approvalReceived = req.ID
		mu.Unlock()

		// Simulate operator clicking Approve mid-flight in Fusebox Cloud!
		go func() {
			time.Sleep(80 * time.Millisecond)
			ch <- protocol.ApprovalDecision{
				Decision:  "approve",
				DecidedBy: "jordan@fusebox.dev",
				Note:      "Demo verified",
			}
		}()

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": req.ID})
	})
	mux.HandleFunc("GET /api/v1/internal/approvals/{id}/wait", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		mu.Lock()
		ch := approvalChs[id]
		mu.Unlock()
		select {
		case dec := <-ch:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(dec)
		case <-r.Context().Done():
			return
		}
	})

	cloudSrv := httptest.NewServer(mux)
	defer cloudSrv.Close()

	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	res, err := runDemo(ctx, demoConfig{
		CloudURL:        cloudSrv.URL,
		APIKey:          "fb_live_test_demo_key",
		ApprovalTimeout: 5 * time.Second,
		SkipApproval:    false,
		Out:             &out,
		SyncWait:        50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("runDemo returned error: %v\noutput:\n%s", err, out.String())
	}

	if res.DLP.Status != "passed" {
		t.Fatalf("expected DLP passed, got %+v", res.DLP)
	}
	if res.Approval.Status != "passed" || !strings.Contains(res.Approval.Detail, "APPROVED") {
		t.Fatalf("expected Approval passed with APPROVED, got %+v", res.Approval)
	}
	if res.Loop.Status != "passed" {
		t.Fatalf("expected Loop passed, got %+v", res.Loop)
	}

	mu.Lock()
	defer mu.Unlock()
	if approvalReceived == "" {
		t.Fatalf("expected mock cloud to receive approval request")
	}
	if len(seenRuns) != 3 {
		t.Fatalf("expected 3 demo runs reported to cloud, got %d: %+v", len(seenRuns), seenRuns)
	}
	for id, run := range seenRuns {
		if run.Env != "demo" {
			t.Fatalf("run %s expected env=demo, got %q", id, run.Env)
		}
		if run.Tenant != "demo" {
			t.Fatalf("run %s expected tenant=demo, got %q", id, run.Tenant)
		}
	}

	output := out.String()
	for _, want := range []string{"[1/3]", "[2/3]", "[3/3]", "APPROVED", "loop_detector"} {
		if !strings.Contains(output, want) {
			t.Fatalf("demo output missing %q:\n%s", want, output)
		}
	}
}

func TestRunDemoFailsFastOnCloudAuthError(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(fmt.Sprintf("HTTP_%d", code), func(t *testing.T) {
			cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
				_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
			}))
			defer cloudSrv.Close()

			var out bytes.Buffer
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			_, err := runDemo(ctx, demoConfig{
				CloudURL:        cloudSrv.URL,
				APIKey:          "invalid_key",
				ApprovalTimeout: 1 * time.Second,
				Out:             &out,
			})
			if err == nil {
				t.Fatalf("expected runDemo to fail on cloud HTTP %d, but succeeded:\n%s", code, out.String())
			}
			if !strings.Contains(err.Error(), "authentication failed") {
				t.Fatalf("expected clear auth failure error, got: %v", err)
			}
			if strings.Contains(out.String(), "PASSED") {
				t.Fatalf("demo must not print false-positive PASSED on auth failure:\n%s", out.String())
			}
		})
	}
}

func TestListenTCPAddrInUseHint(t *testing.T) {
	existing, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to bind ephemeral port: %v", err)
	}
	defer existing.Close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))

	ln, err := listenTCP(existing.Addr().String(), logger)
	if ln != nil {
		ln.Close()
		t.Fatalf("expected listenTCP to fail on already-bound address %s", existing.Addr().String())
	}
	if err == nil {
		t.Fatalf("expected error on already-bound port")
	}
	if !strings.Contains(err.Error(), "already in use") || !strings.Contains(err.Error(), "--port 4101") {
		t.Fatalf("expected actionable port-in-use hint in error, got: %v", err)
	}
	if !strings.Contains(logBuf.String(), "port already in use; retry with --port 4101") {
		t.Fatalf("expected actionable port-in-use hint in logs, got: %s", logBuf.String())
	}
}
