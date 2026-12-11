package assert

import (
	"sort"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/trace"
)

// trialActivation binds every variable celx.Variables declares for
// ContextAssertTrial. It is built once per trial and shared (read-only) by
// all assertions; session activations copy it and add the session
// variables.
//
// Value shapes follow internal/trace (exchange, session, claim, delta) so
// assertions, explanations and reports describe the same objects.
func trialActivation(in *core.EvalInput) (map[string]any, error) {
	tr := in.Trace
	deltas := in.Deltas
	if deltas == nil {
		d, err := tr.Deltas()
		if err != nil {
			return nil, err
		}
		deltas = d
	}

	exchanges := make([]any, len(tr.Exchanges))
	for i, x := range tr.Exchanges {
		exchanges[i] = trace.ExchangeValue(x)
	}

	sessions := make([]any, 0, len(tr.Sessions))
	for _, key := range sessionOrder(in) {
		s := sessionOf(tr, key)
		sessions = append(sessions, trace.SessionValue(s, tr.FinalClaim(key)))
	}

	claims := make([]any, len(tr.Claims))
	for i := range tr.Claims {
		claims[i] = trace.ClaimValue(&tr.Claims[i])
	}

	faults := make([]any, len(tr.Faults))
	for i := range tr.Faults {
		f := &tr.Faults[i]
		v := trace.FaultValue(&f.Action)
		v["exchange"] = int64(f.Exchange)
		v["session"] = f.Session
		faults[i] = v
	}

	st := map[string]any{"before": phaseRows(tr, state.Before), "after": phaseRows(tr, state.After)}

	delta := make(map[string]any, len(deltas))
	for name, d := range deltas {
		delta[name] = trace.DeltaValue(d)
	}

	spans := make([]any, len(tr.Spans))
	for i, sp := range tr.Spans {
		attrs := map[string]any{}
		for k, v := range sp.Attributes {
			attrs[k] = state.Normalize(v)
		}
		spans[i] = map[string]any{
			"traceId":      sp.TraceID,
			"spanId":       sp.SpanID,
			"parentSpanId": sp.ParentSpanID,
			"name":         sp.Name,
			"kind":         int64(sp.Kind),
			// Span times come from the target's clock. startMs/endMs are
			// relative to the trial start like exchange times; the Unix
			// epoch values are kept for absolute comparisons.
			"startMs":     relMs(sp.Start, tr.Started),
			"endMs":       relMs(sp.End, tr.Started),
			"startUnixMs": sp.Start.UnixMilli(),
			"endUnixMs":   sp.End.UnixMilli(),
			"statusCode":  int64(sp.StatusCode),
			"attributes":  attrs,
		}
	}

	vars := make(map[string]any, len(in.Vars))
	for k, v := range in.Vars {
		vars[k] = v
	}
	env := make(map[string]string, len(in.EnvVars))
	for k, v := range in.EnvVars {
		env[k] = v
	}

	scenario := ""
	if in.Scenario != nil {
		scenario = in.Scenario.Metadata.Name
	}
	return map[string]any{
		"trial": map[string]any{
			"run":      string(in.Run),
			"scenario": scenario,
			"index":    int64(in.Index),
			"seed":     in.Seed.String(),
			"mode":     string(in.Mode),
		},
		"trace":       exchanges,
		"sessions":    sessions,
		"claims":      claims,
		"faults":      faults,
		"state":       st,
		"delta":       delta,
		"spans":       spans,
		"vars":        vars,
		"environment": env,
	}, nil
}

// sessionActivation extends a trial activation with the variables of
// ContextAssertSession. "claim" is bound to nil (CEL null) when the session
// made no claim, so expressions can test `claim == null` without has().
func sessionActivation(base map[string]any, tr *trace.Trace, key string) map[string]any {
	act := make(map[string]any, len(base)+3)
	for k, v := range base {
		act[k] = v
	}
	s := sessionOf(tr, key)
	final := tr.FinalClaim(key)
	act["session"] = trace.SessionValue(s, final)
	if final != nil {
		act["claim"] = trace.ClaimValue(final)
	} else {
		act["claim"] = nil
	}
	own := tr.BySession(key)
	reqs := make([]any, len(own))
	for i, x := range own {
		reqs[i] = trace.ExchangeValue(x)
	}
	act["requests"] = reqs
	return act
}

func phaseRows(tr *trace.Trace, phase state.Phase) map[string]any {
	out := map[string]any{}
	for name, snap := range tr.Snapshots[phase] {
		out[name] = trace.RowsValue(snap.Rows)
	}
	return out
}

// sessionOrder returns session keys in declaration order: the order the
// journal recorded at trial start, else the scenario's, followed by any
// session that appears only in later events (sorted, for determinism).
func sessionOrder(in *core.EvalInput) []string {
	var keys []string
	switch {
	case len(in.Trace.SessionKeys) > 0:
		keys = append(keys, in.Trace.SessionKeys...)
	case in.Scenario != nil:
		keys = in.Scenario.SessionKeys()
	}
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		seen[k] = true
	}
	var extra []string
	for k := range in.Trace.Sessions {
		if !seen[k] {
			extra = append(extra, k)
		}
	}
	sort.Strings(extra)
	return append(keys, extra...)
}

// sessionOf returns the journaled session, or a placeholder for a declared
// session that never started (its status is empty), so session-scoped
// assertions still evaluate for it and can detect the omission.
func sessionOf(tr *trace.Trace, key string) *trace.Session {
	if s, ok := tr.Sessions[key]; ok {
		return s
	}
	name, replica := splitKey(key)
	return &trace.Session{Key: key, Name: name, Replica: replica}
}

func splitKey(key string) (string, int) {
	i := strings.LastIndexByte(key, '#')
	if i < 0 {
		return key, 0
	}
	n := 0
	for _, c := range key[i+1:] {
		if c < '0' || c > '9' {
			return key, 0
		}
		n = n*10 + int(c-'0')
	}
	return key[:i], n
}

// sessionName returns the declared session name of a key.
func sessionName(tr *trace.Trace, key string) string {
	if s, ok := tr.Sessions[key]; ok && s.Name != "" {
		return s.Name
	}
	name, _ := splitKey(key)
	return name
}

// relMs is t in milliseconds since origin; with no origin (a trace without
// trial.started) it falls back to Unix epoch milliseconds.
func relMs(t, origin time.Time) int64 {
	if origin.IsZero() {
		return t.UnixMilli()
	}
	return t.Sub(origin).Milliseconds()
}
