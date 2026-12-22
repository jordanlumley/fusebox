package obs

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestLoggerRedactsSecretsAndSensitiveKeys(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLoggerWithWriter(&buf, "fusebox-proxy", slog.LevelDebug)

	logger.Info("outbound call",
		"authorization", "Bearer super-secret-header",
		"api_key", "fb_live_1234567890abcdef",
		"secret", "topsecret",
		"token", "tok_999",
		"password", "hunter2",
		"note", "calling with fb_live_abcdef0123456789 and sk-proj-abcdefghijkl123456 and Bearer xyz987",
		"err", errors.New("upstream rejected sk-1234567890abcdef"),
	)

	out := buf.String()
	forbidden := []string{
		"super-secret-header",
		"fb_live_1234567890abcdef",
		"topsecret",
		"tok_999",
		"hunter2",
		"fb_live_abcdef0123456789",
		"sk-proj-abcdefghijkl123456",
		"xyz987",
		"sk-1234567890abcdef",
	}
	for _, secret := range forbidden {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked into JSON log output: %s", secret, out)
		}
	}

	var parsed map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &parsed); err != nil {
		t.Fatalf("log output is not valid JSON: %v (%s)", err, out)
	}
	if parsed["service"] != "fusebox-proxy" {
		t.Fatalf("expected service=fusebox-proxy, got %v", parsed["service"])
	}
	if parsed["authorization"] != "[REDACTED]" || parsed["api_key"] != "[REDACTED]" || parsed["password"] != "[REDACTED]" {
		t.Fatalf("expected sensitive keys to be [REDACTED], got %+v", parsed)
	}
}

func TestRequestIDAndPanicRecoveryMiddleware(t *testing.T) {
	var logBuf bytes.Buffer
	logger := NewLoggerWithWriter(&logBuf, "fusebox-test", slog.LevelInfo)
	reg := NewRegistry()

	// 1. Auto-generated X-Request-Id + context propagation
	var seenID string
	okHandler := RequestID(RecoverAndLog(logger, reg, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenID = RequestIDFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})))

	rec := httptest.NewRecorder()
	okHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	hdrID := rec.Header().Get(HeaderRequestID)
	if !strings.HasPrefix(hdrID, "req_") || len(hdrID) != 20 || seenID != hdrID {
		t.Fatalf("expected req_<16 hex> propagated in header and ctx, got hdr=%q ctx=%q", hdrID, seenID)
	}

	// 2. Preserves caller-supplied X-Request-Id
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req2.Header.Set(HeaderRequestID, "req_custom_123")
	okHandler.ServeHTTP(rec2, req2)
	if rec2.Header().Get(HeaderRequestID) != "req_custom_123" || seenID != "req_custom_123" {
		t.Fatalf("expected preserved custom request ID, got hdr=%q ctx=%q", rec2.Header().Get(HeaderRequestID), seenID)
	}

	// 3. Panic recovery returns 500 JSON ErrorEnvelope & redacts secrets in panic message
	panicHandler := RequestID(RecoverAndLog(logger, reg, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom with fb_live_secretpanictoken12345")
	})))
	rec3 := httptest.NewRecorder()
	panicHandler.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/boom", nil))
	if rec3.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on panic, got %d", rec3.Code)
	}
	var env protocol.ErrorEnvelope
	if err := json.NewDecoder(rec3.Body).Decode(&env); err != nil {
		t.Fatalf("decode 500 ErrorEnvelope: %v", err)
	}
	if env.Error == nil || env.Error.Code != "fusebox_internal_error" {
		t.Fatalf("unexpected 500 error envelope: %+v", env.Error)
	}
	if strings.Contains(logBuf.String(), "fb_live_secretpanictoken12345") {
		t.Fatalf("panic log leaked secret: %s", logBuf.String())
	}
}

func TestPrometheusMetricsExposition(t *testing.T) {
	reg := NewRegistry()
	reg.IncCounter("fusebox_proxy_requests_total", map[string]string{"endpoint": "/v1/chat/completions", "status": "200"}, 3)
	reg.SetGauge("fusebox_active_runs", map[string]string{"env": "prod"}, 7)
	reg.ObserveHistogram("fusebox_proxy_overhead_ms", map[string]string{"endpoint": "/v1/chat/completions"}, 0.12, []float64{0.1, 0.5, 1.0})
	reg.ObserveHistogram("fusebox_proxy_overhead_ms", map[string]string{"endpoint": "/v1/chat/completions"}, 0.08, []float64{0.1, 0.5, 1.0})

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}
	ct := rec.Header().Get("Content-Type")
	if ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}

	body := rec.Body.String()
	expectedSubstrings := []string{
		"# TYPE fusebox_active_runs gauge",
		`fusebox_active_runs{env="prod"} 7`,
		"# TYPE fusebox_proxy_overhead_ms histogram",
		`fusebox_proxy_overhead_ms_bucket{endpoint="/v1/chat/completions",le="0.1"} 1`,
		`fusebox_proxy_overhead_ms_bucket{endpoint="/v1/chat/completions",le="0.5"} 2`,
		`fusebox_proxy_overhead_ms_bucket{endpoint="/v1/chat/completions",le="+Inf"} 2`,
		`fusebox_proxy_overhead_ms_count{endpoint="/v1/chat/completions"} 2`,
		"# TYPE fusebox_proxy_requests_total counter",
		`fusebox_proxy_requests_total{endpoint="/v1/chat/completions",status="200"} 3`,
	}
	for _, want := range expectedSubstrings {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics output missing %q:\n%s", want, body)
		}
	}
}
