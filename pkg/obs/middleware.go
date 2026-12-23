package obs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/jordanlumley/fusebox/pkg/protocol"
)

// HeaderRequestID is the canonical request correlation header.
const HeaderRequestID = "X-Request-Id"

type ctxKeyRequestID struct{}

// RequestIDFromContext extracts the correlation request ID from ctx, or "" if absent.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(ctxKeyRequestID{}).(string); ok {
		return v
	}
	return ""
}

// RequestID middleware reads or generates X-Request-Id (req_<16 hex>), echoes it
// on the response, and stores it in the request context.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := strings.TrimSpace(r.Header.Get(HeaderRequestID))
		if reqID == "" {
			reqID = "req_" + randomHex(8)
		}
		w.Header().Set(HeaderRequestID, reqID)
		ctx := context.WithValue(r.Context(), ctxKeyRequestID{}, reqID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (sr *statusRecorder) WriteHeader(code int) {
	if !sr.wroteHeader {
		sr.status = code
		sr.wroteHeader = true
	}
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	if !sr.wroteHeader {
		sr.status = http.StatusOK
		sr.wroteHeader = true
	}
	return sr.ResponseWriter.Write(p)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

// RecoverAndLog catches panics cleanly (returning 500 JSON ErrorEnvelope), emits
// structured JSON access logs, and records HTTP request metrics.
func RecoverAndLog(logger *slog.Logger, metrics *Registry, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		reqID := RequestIDFromContext(r.Context())

		defer func() {
			if pv := recover(); pv != nil {
				stack := RedactString(string(debug.Stack()))
				if logger != nil {
					logger.Error("http handler panic recovered",
						"panic", RedactString(fmt.Sprint(pv)),
						"method", r.Method,
						"path", r.URL.Path,
						"request_id", reqID,
						"stack", stack,
					)
				}
				if metrics != nil {
					metrics.IncCounter("fusebox_http_panics_total", map[string]string{
						"method": r.Method,
						"path":   NormalizeMetricPath(r.Pattern, r.URL.Path),
					}, 1)
				}
				if !rec.wroteHeader {
					rec.Header().Set("Content-Type", "application/json")
					rec.WriteHeader(http.StatusInternalServerError)
					_ = json.NewEncoder(rec).Encode(protocol.ErrorEnvelope{
						Error: &protocol.ErrorBody{
							Code:    "fusebox_internal_error",
							Message: "internal server error",
						},
					})
				}
			}

			durationMs := float64(time.Since(start).Microseconds()) / 1000.0
			metricPath := NormalizeMetricPath(r.Pattern, r.URL.Path)
			if metrics != nil {
				metrics.IncCounter("fusebox_http_requests_total", map[string]string{
					"method": r.Method,
					"path":   metricPath,
					"status": strconv.Itoa(rec.status),
				}, 1)
				metrics.ObserveHistogram("fusebox_http_request_duration_ms", map[string]string{
					"method": r.Method,
					"path":   metricPath,
				}, durationMs, DefaultOverheadBuckets)
			}
			if logger != nil && r.URL.Path != "/metrics" {
				logger.Info("http request",
					"method", r.Method,
					"path", r.URL.Path,
					"status", rec.status,
					"duration_ms", durationMs,
					"request_id", reqID,
				)
			}
		}()

		next.ServeHTTP(rec, r)
	})
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// NormalizeMetricPath collapses dynamic IDs, emails, and unknown scanner paths
// into bounded low-cardinality route templates safe for Prometheus labels.
func NormalizeMetricPath(pattern, rawPath string) string {
	if p := strings.TrimSpace(pattern); p != "" {
		if idx := strings.IndexByte(p, ' '); idx >= 0 {
			p = strings.TrimSpace(p[idx+1:])
		}
		if strings.HasPrefix(p, "/") {
			return p
		}
	}
	clean := rawPath
	if idx := strings.IndexByte(clean, '?'); idx >= 0 {
		clean = clean[:idx]
	}
	switch clean {
	case "", "/", "/healthz", "/readyz", "/metrics", "/mcp":
		if clean == "" {
			return "/"
		}
		return clean
	}
	if !strings.HasPrefix(clean, "/api/") && !strings.HasPrefix(clean, "/v1/") && !strings.HasPrefix(clean, "/gateway/") {
		return "/_other"
	}
	parts := strings.Split(clean, "/")
	for i, seg := range parts {
		if seg == "" {
			continue
		}
		if isDynamicMetricSegment(seg) {
			parts[i] = ":id"
		}
	}
	return strings.Join(parts, "/")
}

func isDynamicMetricSegment(seg string) bool {
	if strings.Contains(seg, "@") || strings.Contains(seg, "%40") {
		return true
	}
	for _, prefix := range []string{"run_", "run-", "org_", "org-", "key_", "key-", "mem_", "mem-", "apr_", "apr-", "inq_", "inq-", "srv_", "srv-", "alt_", "alt-", "sub_", "cus_", "pm_", "seti_", "pi_", "fb_"} {
		if strings.HasPrefix(seg, prefix) {
			return true
		}
	}
	if len(seg) >= 16 {
		allHexOrDash := true
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == '-' || c == '_') {
				allHexOrDash = false
				break
			}
		}
		if allHexOrDash {
			return true
		}
	}
	allDigits := true
	for i := 0; i < len(seg); i++ {
		if seg[i] < '0' || seg[i] > '9' {
			allDigits = false
			break
		}
	}
	return allDigits
}
