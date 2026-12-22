package proxy_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jordanlumley/fusebox/internal/proxy"
	"github.com/jordanlumley/fusebox/pkg/chaos"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

func TestProxyPropagatesEnvHeaderAcrossProtocols(t *testing.T) {
	upstream := httptest.NewServer(chaos.NewMockUpstreamHandler())
	defer upstream.Close()

	p, err := proxy.New(proxy.Config{
		UpstreamURL: upstream.URL,
		Policy:      policy.DefaultPolicy(),
	})
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	defer p.Close()

	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()

	cases := []struct {
		name  string
		path  string
		runID string
		env   string
		body  string
	}{
		{
			name:  "openai-json",
			path:  "/v1/chat/completions",
			runID: "env-oai-1",
			env:   "demo",
			body:  `{"model":"gpt-4o-mini","messages":[{"role":"user","content":"hello"}]}`,
		},
		{
			name:  "openai-stream",
			path:  "/v1/chat/completions",
			runID: "env-oai-stream-1",
			env:   "demo",
			body:  `{"model":"gpt-4o-mini","stream":true,"messages":[{"role":"user","content":"hello"}]}`,
		},
		{
			name:  "anthropic-json",
			path:  "/v1/messages",
			runID: "env-anth-1",
			env:   "staging",
			body:  `{"model":"claude-sonnet-4","messages":[{"role":"user","content":"hello"}]}`,
		},
		{
			name:  "mcp",
			path:  "/mcp",
			runID: "env-mcp-1",
			env:   "demo",
			body:  `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_invoice","arguments":{"id":"inv_1"}}}`,
		},
	}

	for _, tc := range cases {
		req, _ := http.NewRequest(http.MethodPost, proxySrv.URL+tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderRunID, tc.runID)
		req.Header.Set(protocol.HeaderTenant, "demo")
		req.Header.Set(protocol.HeaderEnv, tc.env)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s request failed: %v", tc.name, err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s expected 200 OK, got %d", tc.name, resp.StatusCode)
		}
		run, ok := p.Engine().GetRun(tc.runID)
		if !ok {
			t.Fatalf("%s run %s not recorded", tc.name, tc.runID)
		}
		if run.Env != tc.env {
			t.Fatalf("%s expected run.Env=%q, got %q", tc.name, tc.env, run.Env)
		}
	}
}
