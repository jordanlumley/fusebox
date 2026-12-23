package protocol

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestErrorBodyUnwrapSentinels(t *testing.T) {
	cases := []struct {
		code string
		want error
	}{
		{ErrCodeBudgetTripped, ErrBudgetTripped},
		{ErrCodeLoopTripped, ErrLoopDetected},
		{ErrCodePolicyDenied, ErrPolicyDenied},
		{ErrCodeCircuitKilled, ErrCircuitKilled},
		{ErrCodeCapabilityRequired, ErrCapabilityRequired},
		{"unknown_code", nil},
	}

	for _, tc := range cases {
		eb := &ErrorBody{
			HTTPStatus: 403,
			Code:       tc.code,
			Message:    "msg:" + tc.code,
		}
		if eb.Error() != "msg:"+tc.code {
			t.Fatalf("Error() = %q, want %q", eb.Error(), "msg:"+tc.code)
		}
		if tc.want == nil {
			if eb.Unwrap() != nil {
				t.Fatalf("code=%q: expected nil Unwrap, got %v", tc.code, eb.Unwrap())
			}
			continue
		}
		if !errors.Is(eb, tc.want) {
			t.Fatalf("code=%q: errors.Is failed for %v", tc.code, tc.want)
		}
	}
}

func TestErrorEnvelopeJSONRoundTrip(t *testing.T) {
	env := ErrorEnvelope{
		Error: &ErrorBody{
			HTTPStatus:   402,
			Code:         ErrCodeBudgetTripped,
			Fuse:         "spend_cap",
			RunID:        "run-1",
			SpentUSD:     2.15,
			LimitUSD:     2.00,
			RequiredPlan: "team",
			Message:      "budget exceeded",
		},
	}
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded ErrorEnvelope
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Error == nil || decoded.Error.Code != ErrCodeBudgetTripped || decoded.Error.HTTPStatus != 0 {
		t.Fatalf("unexpected decoded envelope: %+v", decoded.Error)
	}
}
