package obs

import (
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"
)

var (
	reFBKey      = regexp.MustCompile(`\bfb_live_[a-zA-Z0-9_-]+\b`)
	reStripeKey  = regexp.MustCompile(`\b(?:sk|rk)_(?:live|test)_[a-zA-Z0-9]{10,}\b`)
	reOpenAIKey  = regexp.MustCompile(`\bsk-[a-zA-Z0-9_-]{10,}\b`)
	reBearer     = regexp.MustCompile(`(?i)\bBearer\s+[^\s"',;]+`)
	reAWSKey     = regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`)
	reGitHubKey  = regexp.MustCompile(`\bgh[pousr]_[A-Za-z0-9]{12,}\b`)
	rePrivateKey = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)
)

var sensitiveKeys = []string{
	"authorization",
	"api_key",
	"apikey",
	"x-api-key",
	"secret",
	"token",
	"password",
	"passwd",
	"private_key",
}

// NewLogger creates a structured JSON slog.Logger writing to stdout with automatic secret redaction.
func NewLogger(service string, level slog.Level) *slog.Logger {
	return NewLoggerWithWriter(os.Stdout, service, level)
}

// NewLoggerWithWriter creates a JSON slog.Logger writing to w with automatic secret redaction.
func NewLoggerWithWriter(w io.Writer, service string, level slog.Level) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	handler := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: redactAttr,
	})
	logger := slog.New(handler)
	if strings.TrimSpace(service) != "" {
		logger = logger.With("service", service)
	}
	return logger
}

// RedactString masks known API keys, Bearer tokens, and secret credentials inside arbitrary text.
func RedactString(s string) string {
	if s == "" {
		return s
	}
	out := rePrivateKey.ReplaceAllString(s, "[REDACTED:PRIVATE_KEY]")
	out = reFBKey.ReplaceAllString(out, "[REDACTED:FB_KEY]")
	out = reStripeKey.ReplaceAllString(out, "[REDACTED:STRIPE_KEY]")
	out = reOpenAIKey.ReplaceAllString(out, "[REDACTED:API_KEY]")
	out = reBearer.ReplaceAllString(out, "Bearer [REDACTED]")
	out = reAWSKey.ReplaceAllString(out, "[REDACTED:AWS_KEY]")
	out = reGitHubKey.ReplaceAllString(out, "[REDACTED:GITHUB_TOKEN]")
	return out
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	for _, sk := range sensitiveKeys {
		if lower == sk || strings.HasSuffix(lower, "_"+sk) || strings.HasPrefix(lower, sk+"_") {
			return true
		}
	}
	return false
}

func redactAttr(_ []string, a slog.Attr) slog.Attr {
	if isSensitiveKey(a.Key) {
		return slog.String(a.Key, "[REDACTED]")
	}
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, RedactString(a.Value.String()))
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok && err != nil {
			return slog.String(a.Key, RedactString(err.Error()))
		}
	}
	return a
}
