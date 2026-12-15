package mcp

import (
	"context"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/Gentleman-Programming/engram/v3/internal/store"
	mcppkg "github.com/mark3labs/mcp-go/mcp"
)

func relationSnapshot(t *testing.T, s *store.Store) (int, []store.RelationListItem) {
	t.Helper()
	count, err := s.CountRelations(store.ListRelationsOptions{})
	if err != nil {
		t.Fatalf("CountRelations: %v", err)
	}
	items, err := s.ListRelations(store.ListRelationsOptions{})
	if err != nil {
		t.Fatalf("ListRelations: %v", err)
	}
	return count, items
}

func TestHandleCompare_RejectsInvalidConfidence(t *testing.T) {
	tests := []struct {
		name       string
		confidence any
		present    bool
		wantErr    string
	}{
		{name: "NaN rejected with range message", confidence: math.NaN(), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "positive infinity rejected with range message", confidence: math.Inf(1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "negative infinity rejected with range message", confidence: math.Inf(-1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "negative out of range", confidence: float64(-0.1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "above one out of range", confidence: float64(1.1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "string mistyped", confidence: "0.5", present: true, wantErr: "confidence is required (float 0.0..1.0)"},
		{name: "bool mistyped", confidence: true, present: true, wantErr: "confidence is required (float 0.0..1.0)"},
		{name: "nil mistyped", confidence: nil, present: true, wantErr: "confidence is required (float 0.0..1.0)"},
		{name: "missing confidence", present: false, wantErr: "confidence is required (float 0.0..1.0)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newMCPTestStore(t)
			idA, idB := seedCompareFixture(t, s)
			beforeCount, beforeItems := relationSnapshot(t, s)

			args := map[string]any{
				"memory_id_a": float64(idA),
				"memory_id_b": float64(idB),
				"relation":    "supersedes",
				"reasoning":   "newer supersedes older",
			}
			if tc.present {
				args["confidence"] = tc.confidence
			}
			h := handleCompare(s, NewSessionActivity(10*time.Minute))
			req := mcppkg.CallToolRequest{Params: mcppkg.CallToolParams{Arguments: args}}

			res, err := h(context.Background(), req)
			if err != nil {
				t.Fatalf("handleCompare error: %v", err)
			}
			if res == nil || !res.IsError {
				t.Fatalf("expected IsError=true, got %+v", res)
			}
			if got := callResultText(t, res); got != tc.wantErr {
				t.Fatalf("error message = %q, want %q", got, tc.wantErr)
			}

			afterCount, afterItems := relationSnapshot(t, s)
			if afterCount != beforeCount {
				t.Fatalf("relation count changed: before=%d after=%d", beforeCount, afterCount)
			}
			if !reflect.DeepEqual(beforeItems, afterItems) {
				t.Fatalf("persisted relations changed: before=%+v after=%+v", beforeItems, afterItems)
			}
		})
	}
}

func TestHandleJudge_RejectsInvalidConfidenceLeavesRelationUnchanged(t *testing.T) {
	tests := []struct {
		name       string
		confidence any
		present    bool
		wantErr    string
	}{
		{name: "NaN rejected", confidence: math.NaN(), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "positive infinity rejected", confidence: math.Inf(1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "negative infinity rejected", confidence: math.Inf(-1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "negative out of range", confidence: float64(-0.1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "above one out of range", confidence: float64(1.1), present: true, wantErr: "confidence must be between 0.0 and 1.0"},
		{name: "string mistyped", confidence: "0.5", present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
		{name: "bool mistyped", confidence: true, present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
		{name: "nil mistyped", confidence: nil, present: true, wantErr: "confidence must be a number between 0.0 and 1.0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newMCPTestStore(t)
			judgmentID, _, _ := seedJudgeFixture(t, s)
			before, err := s.GetRelation(judgmentID)
			if err != nil {
				t.Fatalf("GetRelation before: %v", err)
			}
			beforeCount, beforeItems := relationSnapshot(t, s)

			args := map[string]any{
				"judgment_id": judgmentID,
				"relation":    "not_conflict",
			}
			if tc.present {
				args["confidence"] = tc.confidence
			}
			h := handleJudge(s, NewSessionActivity(10*time.Minute))
			req := mcppkg.CallToolRequest{Params: mcppkg.CallToolParams{Arguments: args}}

			res, err := h(context.Background(), req)
			if err != nil {
				t.Fatalf("handleJudge error: %v", err)
			}
			if res == nil || !res.IsError {
				t.Fatalf("expected IsError=true, got %+v", res)
			}
			if got := callResultText(t, res); got != tc.wantErr {
				t.Fatalf("error message = %q, want %q", got, tc.wantErr)
			}

			after, err := s.GetRelation(judgmentID)
			if err != nil {
				t.Fatalf("GetRelation after: %v", err)
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("relation changed: before=%+v after=%+v", before, after)
			}
			afterCount, afterItems := relationSnapshot(t, s)
			if afterCount != beforeCount || !reflect.DeepEqual(beforeItems, afterItems) {
				t.Fatalf("persisted relations changed: beforeCount=%d afterCount=%d", beforeCount, afterCount)
			}
		})
	}
}
