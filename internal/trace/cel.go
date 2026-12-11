package trace

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/state"
)

// The functions below define the value shapes CEL expressions see. They are
// part of the scenario language contract (documented for users in the CEL
// reference of docs/configuration.md): renaming a key breaks user
// assertions.
//
// All maps use lowerCamelCase keys, all numbers are int64 or float64, all
// timestamps are milliseconds since trial start (int64), and absent values
// are null rather than missing keys, so `has()` is never needed for the
// fields listed here.

// ExchangeValue renders an exchange for CEL.
func ExchangeValue(x *Exchange) map[string]any {
	var fault any
	if x.Fault != nil {
		fault = FaultValue(x.Fault)
	}
	return map[string]any{
		"id":              int64(x.ID),
		"seq":             int64(x.RequestSeq),
		"responseSeq":     int64(x.ResponseSeq),
		"session":         x.Session,
		"upstream":        x.Upstream,
		"sessionSeq":      int64(x.SessionSeq),
		"operation":       x.Operation,
		"effect":          string(x.Effect),
		"resource":        x.Resource,
		"write":           x.IsWrite(),
		"idempotent":      x.Idempotent,
		"idempotencyKey":  x.IdempotencyKey,
		"method":          x.Method,
		"path":            x.Path,
		"query":           queryValue(x.Query),
		"headers":         headerValue(x.Header),
		"body":            string(x.Body),
		"json":            x.JSON,
		"forwarded":       x.Forwarded,
		"committed":       x.Committed,
		"commitState":     string(x.CommitState),
		"upstreamStatus":  int64(x.UpstreamStatus),
		"status":          int64(x.ClientStatus),
		"delivery":        string(x.Delivery),
		"outcome":         string(x.Outcome),
		"responseHeaders": headerValue(x.UpstreamHeader),
		"responseBody":    string(x.ResponseBody),
		"responseJson":    x.ResponseJSON,
		"fault":           fault,
		"replayed":        x.Replayed,
		"complete":        x.Complete,
		"startMs":         x.StartNs / 1e6,
		"endMs":           x.EndNs / 1e6,
	}
}

// FaultValue renders an applied fault for CEL.
func FaultValue(a *model.FaultAction) map[string]any {
	return map[string]any{
		"rule":       a.Rule,
		"type":       string(a.Type),
		"occurrence": int64(a.Occurrence),
		"mode":       a.Mode,
		"status":     int64(a.Status),
		"forwarded":  a.Type.Forwards(),
	}
}

// SessionValue renders a session for CEL.
func SessionValue(s *Session, final *model.Claim) map[string]any {
	var claim any
	if final != nil {
		claim = ClaimValue(final)
	}
	var exit any
	if s.ExitCode != nil {
		exit = int64(*s.ExitCode)
	}
	return map[string]any{
		"key":        s.Key,
		"name":       s.Name,
		"replica":    int64(s.Replica),
		"status":     string(s.Status),
		"error":      s.Error,
		"output":     string(s.Output),
		"outputJson": s.OutputJSON,
		"exitCode":   exit,
		"claim":      claim,
		"startSeq":   int64(s.StartSeq),
		"endSeq":     int64(s.EndSeq),
	}
}

// ClaimValue renders a claim for CEL.
func ClaimValue(c *model.Claim) map[string]any {
	effects := make([]any, len(c.Effects))
	for i, e := range c.Effects {
		attrs := map[string]any{}
		for k, v := range e.Attributes {
			attrs[k] = state.Normalize(v)
		}
		effects[i] = map[string]any{"kind": e.Kind, "resource": e.Resource, "id": e.ID, "attributes": attrs}
	}
	data := map[string]any{}
	for k, v := range c.Data {
		data[k] = state.Normalize(v)
	}
	return map[string]any{
		"session": c.Session,
		"seq":     int64(c.Seq),
		"source":  c.Source,
		"final":   c.Final,
		"outcome": string(c.Outcome),
		"summary": c.Summary,
		"effects": effects,
		"data":    data,
	}
}

// RowsValue renders rows for CEL.
func RowsValue(rows []state.Row) []any {
	out := make([]any, len(rows))
	for i, r := range rows {
		out[i] = map[string]any(r)
	}
	return out
}

// DeltaValue renders a delta for CEL as
// {added: [row], removed: [row], changed: [{key, before, after, fields}], unchanged: int}.
func DeltaValue(d state.Delta) map[string]any {
	changed := make([]any, len(d.Changed))
	for i, c := range d.Changed {
		fields := make([]any, len(c.Fields))
		for j, f := range c.Fields {
			fields[j] = f
		}
		changed[i] = map[string]any{"key": c.Key, "before": map[string]any(c.Before), "after": map[string]any(c.After), "fields": fields}
	}
	return map[string]any{
		"added":     RowsValue(d.Added),
		"removed":   RowsValue(d.Removed),
		"changed":   changed,
		"unchanged": int64(d.Unchanged),
	}
}

// ToValue converts any JSON-serializable value into the CEL value set via a
// JSON round trip and normalization.
func ToValue(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil
	}
	return state.Normalize(out)
}

func headerValue(h http.Header) map[string]any {
	out := make(map[string]any, len(h))
	for k, vs := range h {
		out[strings.ToLower(k)] = strings.Join(vs, ", ")
	}
	return out
}

func queryValue(q map[string][]string) map[string]any {
	out := make(map[string]any, len(q))
	for k, vs := range q {
		if len(vs) > 0 {
			out[k] = vs[0]
		}
	}
	return out
}
