// Package claims derives an agent session's claims (what the agent says it
// did) from the session's output when the agent does not report them in
// structured form.
//
// Four sources are supported, selected by spec.claims.source:
//
//	structured  claims arrive through the claim sink during the session; no extractor (New returns nil, nil)
//	cel         a CEL expression over the output computes a claim map or a list of claim maps
//	llm         an Anthropic model reads the output and returns claims as schema-constrained JSON
//	plugin      a plugin's extractor/extract method returns {claims: [...]}
//
// Claims are statements by the agent, never evidence about the system of
// record; every extracted claim is checked against the trace and probes by
// assertions and analyzers. Extracted claims carry Seq 0 (they are produced
// after the session ends), the session key, and Source set to the extractor
// kind.
package claims

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/trace"
)

var _ core.ExtractorFactory = New

// New returns the extractor for c. It returns (nil, nil) for
// source=structured (and for a nil spec, which means the same). secrets
// resolves the LLM extractor's API key; nil means the process environment.
func New(c *spec.ClaimSpec, secrets secret.Provider) (core.Extractor, error) {
	if c == nil {
		return nil, nil
	}
	switch c.Source {
	case "", spec.ClaimsStructured:
		return nil, nil
	case spec.ClaimsCEL:
		e, err := NewCEL(c.Expr)
		if err != nil {
			return nil, err
		}
		return e, nil
	case spec.ClaimsLLM:
		e, err := NewLLM(c.LLM, secrets)
		if err != nil {
			return nil, err
		}
		return e, nil
	case spec.ClaimsPlugin:
		e, err := NewPlugin(c.Plugin)
		if err != nil {
			return nil, err
		}
		return e, nil
	}
	return nil, errs.Newf(errs.KindInvalidSpec, "claims.new", "unknown claims source %q", c.Source).
		WithSubject("spec.claims.source").WithHint("use structured, cel, llm or plugin")
}

// effectKinds are the claimed-effect kinds of model.ClaimedEffect.
var effectKinds = map[string]bool{"create": true, "update": true, "delete": true, "action": true}

// decodeClaims converts a decoded JSON or CEL value (a claim map or a list
// of claim maps) into claims for session. Decoding is strict: unknown keys,
// a missing or invalid outcome, an unknown effect kind and mistyped fields
// are errors, because a silently dropped field would turn a wrong claim
// into a missing one.
func decodeClaims(v any, session, source string) ([]model.Claim, error) {
	var items []any
	switch t := v.(type) {
	case nil:
		return nil, nil
	case map[string]any:
		items = []any{t}
	case []any:
		items = t
	default:
		return nil, fmt.Errorf("claims must be a map or a list of maps, got %s", typeName(v))
	}
	out := make([]model.Claim, 0, len(items))
	for i, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("claims[%d] must be a map, got %s", i, typeName(it))
		}
		c, err := decodeClaim(m)
		if err != nil {
			return nil, fmt.Errorf("claims[%d]: %w", i, err)
		}
		c.Session, c.Source = session, source
		out = append(out, c)
	}
	return out, nil
}

func decodeClaim(m map[string]any) (model.Claim, error) {
	var c model.Claim
	if err := onlyKeys(m, "outcome", "summary", "final", "effects", "data"); err != nil {
		return c, err
	}
	o, ok := m["outcome"].(string)
	if !ok {
		return c, fmt.Errorf("outcome is required and must be a string")
	}
	c.Outcome = model.ClaimOutcome(o)
	if !c.Outcome.Valid() {
		return c, fmt.Errorf("outcome %q is not one of success, failure, partial, pending, unknown", o)
	}
	if v, ok := m["summary"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return c, fmt.Errorf("summary must be a string, got %s", typeName(v))
		}
		c.Summary = s
	}
	if v, ok := m["final"]; ok && v != nil {
		b, ok := v.(bool)
		if !ok {
			return c, fmt.Errorf("final must be a bool, got %s", typeName(v))
		}
		c.Final = b
	}
	if v, ok := m["effects"]; ok && v != nil {
		list, ok := v.([]any)
		if !ok {
			return c, fmt.Errorf("effects must be a list, got %s", typeName(v))
		}
		for i, e := range list {
			em, ok := e.(map[string]any)
			if !ok {
				return c, fmt.Errorf("effects[%d] must be a map, got %s", i, typeName(e))
			}
			eff, err := decodeEffect(em)
			if err != nil {
				return c, fmt.Errorf("effects[%d]: %w", i, err)
			}
			c.Effects = append(c.Effects, eff)
		}
	}
	if v, ok := m["data"]; ok && v != nil {
		d, ok := v.(map[string]any)
		if !ok {
			return c, fmt.Errorf("data must be a map, got %s", typeName(v))
		}
		c.Data = d
	}
	return c, nil
}

func decodeEffect(m map[string]any) (model.ClaimedEffect, error) {
	var e model.ClaimedEffect
	if err := onlyKeys(m, "kind", "resource", "id", "attributes"); err != nil {
		return e, err
	}
	k, ok := m["kind"].(string)
	if !ok || !effectKinds[k] {
		return e, fmt.Errorf("kind must be one of create, update, delete, action, got %v", m["kind"])
	}
	e.Kind = k
	if v, ok := m["resource"]; ok && v != nil {
		s, ok := v.(string)
		if !ok {
			return e, fmt.Errorf("resource must be a string, got %s", typeName(v))
		}
		e.Resource = s
	}
	if v, ok := m["id"]; ok && v != nil {
		switch t := v.(type) {
		case string:
			e.ID = t
		case int64:
			e.ID = strconv.FormatInt(t, 10)
		case float64:
			if t != float64(int64(t)) {
				return e, fmt.Errorf("id must be a string or an integer, got %v", t)
			}
			e.ID = strconv.FormatInt(int64(t), 10)
		default:
			return e, fmt.Errorf("id must be a string or an integer, got %s", typeName(v))
		}
	}
	if v, ok := m["attributes"]; ok && v != nil {
		switch t := v.(type) {
		case map[string]any:
			e.Attributes = t
		case []any:
			// The LLM schema encodes attributes as [{name, value}] because
			// structured outputs cannot express free-form maps.
			attrs := map[string]any{}
			for i, a := range t {
				am, ok := a.(map[string]any)
				name, nok := am["name"].(string)
				if !ok || !nok || len(am) != 2 {
					return e, fmt.Errorf("attributes[%d] must be {name, value}", i)
				}
				attrs[name] = am["value"]
			}
			if len(attrs) > 0 {
				e.Attributes = attrs
			}
		default:
			return e, fmt.Errorf("attributes must be a map, got %s", typeName(v))
		}
	}
	return e, nil
}

func onlyKeys(m map[string]any, allowed ...string) error {
	var extra []string
	for k := range m {
		ok := false
		for _, a := range allowed {
			if k == a {
				ok = true
				break
			}
		}
		if !ok {
			extra = append(extra, k)
		}
	}
	if len(extra) == 0 {
		return nil
	}
	sort.Strings(extra)
	return fmt.Errorf("unknown field(s) %s (allowed: %s)", strings.Join(extra, ", "), strings.Join(allowed, ", "))
}

func typeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "string"
	case bool:
		return "bool"
	case int64, float64, int:
		return "number"
	case []any:
		return "list"
	case map[string]any:
		return "map"
	}
	return fmt.Sprintf("%T", v)
}

// sessionOf rebuilds the trace view of a finished session from its outcome,
// so extractors present the same `session` shape assertions see.
func sessionOf(o *model.SessionOutcome) *trace.Session {
	s := &trace.Session{Key: o.Session, Status: o.Status, Error: o.Error, Output: o.Output, OutputJSON: o.OutputJSON, ExitCode: o.ExitCode}
	if name, replica, err := ids.SessionKey(o.Session).Split(); err == nil {
		s.Name, s.Replica = name, replica
	} else {
		s.Name = o.Session
	}
	return s
}

// finalClaim returns the last final structured claim of the outcome, or nil.
func finalClaim(o *model.SessionOutcome) *model.Claim {
	for i := len(o.Claims) - 1; i >= 0; i-- {
		if o.Claims[i].Final {
			c := o.Claims[i]
			return &c
		}
	}
	return nil
}

// outputValue renders the session output as the {raw, json} map.
func outputValue(o *model.SessionOutcome) map[string]any {
	return map[string]any{"raw": string(o.Output), "json": o.OutputJSON}
}

func checkOutcome(op string, o *model.SessionOutcome) error {
	if o == nil {
		return errs.New(errs.KindInternal, op, "nil session outcome")
	}
	return nil
}

// decodeJSON decodes b with numbers as int64 when integral and float64
// otherwise, matching the value shapes CEL produces.
func decodeJSON(b []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("trailing data after JSON value")
	}
	return normalizeNumbers(v), nil
}

func normalizeNumbers(v any) any {
	switch t := v.(type) {
	case json.Number:
		if i, err := t.Int64(); err == nil {
			return i
		}
		f, _ := t.Float64()
		return f
	case map[string]any:
		for k, e := range t {
			t[k] = normalizeNumbers(e)
		}
	case []any:
		for i, e := range t {
			t[i] = normalizeNumbers(e)
		}
	}
	return v
}
