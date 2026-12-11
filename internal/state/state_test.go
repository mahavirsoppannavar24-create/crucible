package state_test

import (
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/crucible-verify/crucible/internal/state"
)

func snap(phase state.Phase, key []string, rows ...state.Row) state.Snapshot {
	return state.Snapshot{Probe: "events", Phase: phase, Key: key, Rows: state.NormalizeRows(rows)}
}

func TestKeyedDiff(t *testing.T) {
	before := snap(state.Before, []string{"id"},
		state.Row{"id": 1, "title": "a"},
		state.Row{"id": 2, "title": "b"},
		state.Row{"id": 3, "title": "c"})
	after := snap(state.After, []string{"id"},
		state.Row{"id": 1, "title": "a"},
		state.Row{"id": 2, "title": "B"},
		state.Row{"id": 4, "title": "d"})
	d, err := state.Diff(before, after)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Added) != 1 || d.Added[0]["id"] != int64(4) {
		t.Errorf("added = %v", d.Added)
	}
	if len(d.Removed) != 1 || d.Removed[0]["id"] != int64(3) {
		t.Errorf("removed = %v", d.Removed)
	}
	if len(d.Changed) != 1 || !cmp.Equal(d.Changed[0].Fields, []string{"title"}) {
		t.Errorf("changed = %+v", d.Changed)
	}
	if d.Unchanged != 1 {
		t.Errorf("unchanged = %d", d.Unchanged)
	}
}

func TestDuplicateKeyIsAnError(t *testing.T) {
	before := snap(state.Before, []string{"id"})
	after := snap(state.After, []string{"id"}, state.Row{"id": 1}, state.Row{"id": 1})
	if _, err := state.Diff(before, after); err == nil {
		t.Fatal("duplicate key accepted")
	}
	missing := snap(state.After, []string{"id"}, state.Row{"title": "x"})
	if _, err := state.Diff(before, missing); err == nil {
		t.Fatal("missing key accepted")
	}
}

func TestUnkeyedDiffCountsDuplicates(t *testing.T) {
	before := snap(state.Before, nil, state.Row{"slot": "15:00"})
	after := snap(state.After, nil, state.Row{"slot": "15:00"}, state.Row{"slot": "15:00"}, state.Row{"slot": "16:00"})
	d, err := state.Diff(before, after)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.Added) != 2 || d.Unchanged != 1 || len(d.Removed) != 0 {
		t.Errorf("delta = %+v", d)
	}
}

func TestNormalize(t *testing.T) {
	ts := time.Date(2026, 12, 1, 9, 0, 0, 5, time.FixedZone("x", 3600))
	got := state.Normalize(map[string]any{
		"i":   int32(7),
		"f":   float64(3),
		"g":   2.5,
		"n":   json.Number("12"),
		"big": big.NewInt(9),
		"t":   ts,
		"b":   []byte{1, 2},
		"l":   []int{1, 2},
	})
	want := map[string]any{
		"i": int64(7), "f": int64(3), "g": 2.5, "n": int64(12), "big": int64(9),
		"t": "2026-12-01T08:00:00.000000005Z", "b": "AQI=", "l": []any{int64(1), int64(2)},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("normalize mismatch (-want +got):\n%s", diff)
	}
	if state.Canonical(map[string]any{"b": 1, "a": 2}) != state.Canonical(map[string]any{"a": 2, "b": 1}) {
		t.Error("canonical encoding depends on map order")
	}
}
