// Package fault implements the live fault planner: it decides, for each
// request released at the API boundary, which declared fault (if any) the
// proxy applies, with every random choice resolved from the trial seed.
//
// Semantics (the scenario language contract):
//
//   - Rules are evaluated in declaration order. Every rule whose match
//     accepts the request increments its occurrence counter within its
//     scope: one counter per trial (scope trial) or one per session key
//     (scope session). The first rule whose occurrence condition fires
//     supplies the action; later matching rules still count but do not fire.
//   - nth fires at counter == n; first at counter <= n; every at counter
//     mod n == 0; probability when seed.FaultUniform(trial, rule, scopeKey,
//     counter) < p; always on every match. max caps the number of fires.
//   - Latency jitter is resolved as seed.FaultJitter(trial, rule, scopeKey,
//     counter) * jitter, so the returned model.FaultAction is concrete.
//
// Determinism: a decision is a pure function of (trial seed, rule, scope
// key, counter value), and counter values depend only on the order in which
// Plan is called. With session scope that order is the session's own
// request order; with trial scope across concurrent sessions it is the
// release order, which a scheduler makes deterministic.
//
// A `when` expression that fails at runtime (for example, it reads a JSON
// field of a non-JSON body) does not match. Such errors are returned from
// Plan alongside the decision so the proxy can journal them; they never
// suppress the decision.
package fault

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

var _ core.FaultPlannerFactory = NewPlanner

type headerMatcher struct {
	name  string // canonical
	exact string
	re    *regexp.Regexp
}

type rule struct {
	spec    *spec.FaultRule
	path    spec.PathMatcher
	headers []headerMatcher
	when    *celx.Program
}

type counterKey struct {
	rule  int
	scope string
}

// Planner is the live interpose.FaultPlanner of one trial.
type Planner struct {
	seed  seed.Seed
	rules []*rule
	vars  map[string]any
	env   map[string]string

	mu     sync.Mutex
	counts map[counterKey]int
	fires  map[counterKey]int
}

var _ interpose.FaultPlanner = (*Planner)(nil)

// NewPlanner compiles the scenario's fault rules for one trial. It returns
// (nil, nil) when the scenario declares no faults.
func NewPlanner(trial *core.TrialEnv) (interpose.FaultPlanner, error) {
	if trial == nil || trial.Scenario == nil {
		return nil, errs.New(errs.KindInternal, "fault.planner", "trial has no scenario")
	}
	faults := trial.Scenario.Spec.Faults
	if len(faults) == 0 {
		return nil, nil
	}
	p := &Planner{
		seed:   trial.Seed,
		vars:   map[string]any{},
		env:    map[string]string{},
		counts: map[counterKey]int{},
		fires:  map[counterKey]int{},
	}
	for k, v := range trial.Vars["vars"] {
		p.vars[k] = v
	}
	for k, v := range trial.Vars["environment"] {
		p.env[k] = v
	}
	for i := range faults {
		r, err := compileRule(&faults[i])
		if err != nil {
			return nil, err
		}
		p.rules = append(p.rules, r)
	}
	return p, nil
}

func compileRule(f *spec.FaultRule) (*rule, error) {
	fail := func(format string, args ...any) error {
		return errs.Newf(errs.KindInvalidSpec, "fault.compile", format, args...).WithSubject("fault " + f.Name)
	}
	o := f.Occurrence
	n := 0
	for _, set := range []bool{o.Nth != 0, o.First != 0, o.Every != 0, o.Probability != 0, o.Always} {
		if set {
			n++
		}
	}
	if n != 1 {
		return nil, fail("occurrence must select exactly one of nth, first, every, probability, always")
	}
	if o.Nth < 0 || o.First < 0 || o.Every < 0 || o.Max < 0 || o.Probability < 0 || o.Probability > 1 {
		return nil, fail("occurrence values out of range")
	}
	if f.Scope != "" && f.Scope != spec.ScopeTrial && f.Scope != spec.ScopeSession {
		return nil, fail("invalid scope %q", f.Scope)
	}
	r := &rule{spec: f}
	pm, err := spec.CompilePathPattern(f.Match.Path)
	if err != nil {
		return nil, fail("%v", err)
	}
	r.path = pm
	for name, v := range f.Match.Headers {
		hm := headerMatcher{name: strings.ToLower(name)}
		if re, ok := strings.CutPrefix(v, "~"); ok {
			c, err := regexp.Compile(`^(?:` + re + `)$`)
			if err != nil {
				return nil, fail("header %s: %v", name, err)
			}
			hm.re = c
		} else {
			hm.exact = v
		}
		r.headers = append(r.headers, hm)
	}
	if f.Match.When != "" {
		prg, err := celx.Compile(celx.ContextRequest, f.Match.When)
		if err != nil {
			return nil, fail("when: %v", err)
		}
		r.when = prg
	}
	return r, nil
}

// Plan implements interpose.FaultPlanner.
func (p *Planner) Plan(ctx context.Context, req *interpose.Request) (*model.FaultAction, error) {
	// Matching is a pure function of the request, so it runs outside the
	// lock; only counting must be serialized in call order.
	matched := make([]bool, len(p.rules))
	var evalErrs []error
	var reqVal map[string]any
	for i, r := range p.rules {
		ok, err := p.matches(ctx, r, req, &reqVal)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			evalErrs = append(evalErrs, fmt.Errorf("fault %s: when: %w", r.spec.Name, err))
		}
		matched[i] = ok
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	var action *model.FaultAction
	for i, r := range p.rules {
		if !matched[i] {
			continue
		}
		scope := ""
		if r.spec.Scope == spec.ScopeSession {
			scope = req.Session
		}
		k := counterKey{i, scope}
		p.counts[k]++
		c := p.counts[k]
		if action != nil {
			continue
		}
		if !p.shouldFire(r, k, scope, c) {
			continue
		}
		p.fires[k]++
		action = p.resolve(r, scope, c)
	}
	return action, errors.Join(evalErrs...)
}

// shouldFire evaluates the occurrence condition for counter value c.
func (p *Planner) shouldFire(r *rule, k counterKey, scope string, c int) bool {
	o := r.spec.Occurrence
	if o.Max > 0 && p.fires[k] >= o.Max {
		return false
	}
	switch {
	case o.Nth > 0:
		return c == o.Nth
	case o.First > 0:
		return c <= o.First
	case o.Every > 0:
		return c%o.Every == 0
	case o.Probability > 0:
		return seed.FaultUniform(p.seed, r.spec.Name, scope, c) < o.Probability
	case o.Always:
		return true
	}
	return false
}

// resolve builds the concrete action, applying the same defaults as
// spec.ApplyDefaults so that a planner built from an undefaulted scenario
// behaves identically.
func (p *Planner) resolve(r *rule, scope string, c int) *model.FaultAction {
	a := r.spec.Action
	out := &model.FaultAction{
		Rule:       r.spec.Name,
		Type:       a.Type,
		Occurrence: c,
		Status:     a.Status,
		Body:       a.Body,
		Mode:       a.Mode,
		Phase:      a.Phase,
		Bytes:      a.Bytes,
		Events:     a.Events,
	}
	if len(a.Headers) > 0 {
		out.Headers = make(map[string]string, len(a.Headers))
		for k, v := range a.Headers {
			out.Headers[k] = v
		}
	}
	switch a.Type {
	case spec.FaultLatency:
		d := a.Delay.Std()
		if j := a.Jitter.Std(); j > 0 {
			d += time.Duration(seed.FaultJitter(p.seed, r.spec.Name, scope, c) * float64(j))
		}
		out.Delay = d
		if out.Phase == "" {
			out.Phase = spec.LatencyPhaseRequest
		}
	case spec.FaultError:
		if out.Status == 0 {
			out.Status = 503
		}
	case spec.FaultThrottle:
		if out.Status == 0 {
			out.Status = 429
		}
		out.RetryAfter = a.RetryAfter.Or(spec.DefaultRetryAfter.Std())
		out.RetryAfterFormat = a.RetryAfterFormat
		if out.RetryAfterFormat == "" {
			out.RetryAfterFormat = spec.RetryAfterSeconds
		}
	case spec.FaultTimeout:
		out.HoldFor = a.HoldFor.Or(spec.DefaultHoldFor.Std())
	case spec.FaultUncertain:
		if out.Mode == "" {
			out.Mode = spec.UncertainTimeout
		}
		switch out.Mode {
		case spec.UncertainTimeout:
			out.HoldFor = a.HoldFor.Or(spec.DefaultHoldFor.Std())
		case spec.UncertainError:
			if out.Status == 0 {
				out.Status = 504
			}
		}
	case spec.FaultMalformed:
		if out.Mode == "" {
			out.Mode = spec.MalformedInvalidJSON
		}
	case spec.FaultTruncate:
		if out.Bytes == 0 {
			out.Bytes = -1 // half of the body
		}
	}
	return out
}

func (p *Planner) matches(ctx context.Context, r *rule, req *interpose.Request, reqVal *map[string]any) (bool, error) {
	m := &r.spec.Match
	if m.Upstream != "" && m.Upstream != req.Upstream {
		return false, nil
	}
	if m.Operation != "" && m.Operation != req.Operation {
		return false, nil
	}
	if m.Method != "" && !strings.EqualFold(m.Method, req.Method) {
		return false, nil
	}
	path := "/"
	if req.URL != nil && req.URL.Path != "" {
		path = req.URL.Path
	}
	if !r.path(path) {
		return false, nil
	}
	if m.Session != "" && !sessionMatches(m.Session, req.Session) {
		return false, nil
	}
	for _, hm := range r.headers {
		if !headerMatches(hm, req) {
			return false, nil
		}
	}
	if r.when == nil {
		return true, nil
	}
	if *reqVal == nil {
		*reqVal = RequestValue(req)
	}
	ok, err := r.when.EvalBool(ctx, map[string]any{
		"request":     *reqVal,
		"session":     req.Session,
		"upstream":    req.Upstream,
		"vars":        p.vars,
		"environment": p.env,
	})
	if err != nil {
		return false, err
	}
	return ok, nil
}

// sessionMatches accepts a session name (any replica) or an exact key.
func sessionMatches(want, key string) bool {
	if key == "" {
		return false
	}
	if strings.Contains(want, "#") {
		return want == key
	}
	name := key
	if i := strings.LastIndexByte(key, '#'); i >= 0 {
		name = key[:i]
	}
	return name == want
}

// headerMatches: an absent header never matches; a present header matches
// when any of its values, or all values joined with ", ", matches.
func headerMatches(hm headerMatcher, req *interpose.Request) bool {
	var vals []string
	for k, vs := range req.Header {
		if strings.ToLower(k) == hm.name {
			vals = append(vals, vs...)
		}
	}
	if len(vals) == 0 {
		return false
	}
	cands := append(vals, strings.Join(vals, ", "))
	for _, v := range cands {
		if hm.re != nil && hm.re.MatchString(v) || hm.re == nil && v == hm.exact {
			return true
		}
	}
	return false
}

// RequestValue renders a request for the CEL request context:
// {method, path, query{k: first value}, headers{lower: joined}, body, json}.
// The shapes match the exchange value of internal/trace.
func RequestValue(req *interpose.Request) map[string]any {
	query := map[string]any{}
	path := "/"
	if req.URL != nil {
		if req.URL.Path != "" {
			path = req.URL.Path
		}
		if q, err := url.ParseQuery(req.URL.RawQuery); err == nil {
			for k, vs := range q {
				if len(vs) > 0 {
					query[k] = vs[0]
				}
			}
		}
	}
	headers := map[string]any{}
	for k, vs := range req.Header {
		lk := strings.ToLower(k)
		if prev, ok := headers[lk].(string); ok {
			headers[lk] = prev + ", " + strings.Join(vs, ", ")
			continue
		}
		headers[lk] = strings.Join(vs, ", ")
	}
	return map[string]any{
		"method":  req.Method,
		"path":    path,
		"query":   query,
		"headers": headers,
		"body":    string(req.Body),
		"json":    parseJSON(req.Body),
	}
}

func parseJSON(b []byte) any {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || (b[0] != '{' && b[0] != '[') {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil || dec.More() {
		return nil
	}
	return state.Normalize(v)
}
