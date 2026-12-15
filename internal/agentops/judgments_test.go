package agentops

import (
	"math"
	"testing"
)

func TestJudgeParamsConfidence(t *testing.T) {
	ptr := func(v float64) *float64 { return &v }
	tests := []struct {
		name           string
		confidence     any
		present        bool
		wantErr        string
		wantConfidence *float64
	}{
		{name: "absent stays unset", present: false, wantConfidence: nil},
		{name: "zero accepted", confidence: float64(0), present: true, wantConfidence: ptr(0)},
		{name: "one accepted", confidence: float64(1), present: true, wantConfidence: ptr(1)},
		{name: "negative out of range", confidence: float64(-0.1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "above one out of range", confidence: float64(1.1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "NaN rejected", confidence: math.NaN(), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "positive infinity rejected", confidence: math.Inf(1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "negative infinity rejected", confidence: math.Inf(-1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "string rejected", confidence: "0.5", present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
		{name: "bool rejected", confidence: true, present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
		{name: "nil value rejected", confidence: nil, present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
		{name: "object rejected", confidence: map[string]any{"value": 0.5}, present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := map[string]any{
				"judgment_id": "rel-1",
				"relation":    "related",
			}
			if tc.present {
				args["confidence"] = tc.confidence
			}
			params, err := JudgeParams(args)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error %q, got nil (confidence=%v)", tc.wantErr, params.Confidence)
				}
				if err.Error() != tc.wantErr {
					t.Fatalf("error = %q, want %q", err.Error(), tc.wantErr)
				}
				if params.Confidence != nil {
					t.Fatalf("rejected call must leave confidence unset, got %v", *params.Confidence)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantConfidence == nil {
				if params.Confidence != nil {
					t.Fatalf("expected confidence unset, got %v", *params.Confidence)
				}
				return
			}
			if params.Confidence == nil || *params.Confidence != *tc.wantConfidence {
				t.Fatalf("confidence = %v, want %v", params.Confidence, *tc.wantConfidence)
			}
		})
	}
}
