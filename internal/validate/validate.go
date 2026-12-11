// Package validate performs the semantic checks of `crucible validate` that
// need more than one document or a compiler: CEL expressions are compiled in
// the context they will run in, references between a scenario and its
// environment are resolved, and configurations that are legal but almost
// certainly not what the author meant are reported as warnings.
//
// Structural validation (field types, enums, required fields, references
// inside one scenario) happens when documents are loaded (spec.Parse*).
// Check repeats the intra-scenario reference checks so that scenarios built
// in code get the same diagnostics, adding "did you mean" hints.
//
// Every diagnostic is positioned with spec.Source.Locate: file, line and
// column of the offending node, or of its nearest existing parent when the
// node itself was filled in by defaults.
package validate

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Check validates scenarios against env and returns positioned diagnostics,
// sorted by file, line and column. env may be nil, in which case checks that
// need the environment (declared upstreams, databases, plugins, environment
// vars) are skipped. Findings about the environment alone (proxy listen
// settings) are reported once, positioned in the environment file, even
// when scenarios is empty. project carries defaults that have already been merged
// into the scenarios at load time; it is accepted so callers pass the whole
// configuration, and no check currently depends on it beyond that merge.
func Check(env *spec.Environment, scenarios []*spec.Scenario, project *spec.Project) spec.Diagnostics {
	_ = project
	var all spec.Diagnostics
	if env != nil {
		all = append(all, checkEnvironment(env)...)
	}
	names := map[string]*spec.Scenario{}
	for _, s := range scenarios {
		if s == nil {
			continue
		}
		c := &checker{s: s, env: env, src: s.Source}
		if prev, ok := names[s.Metadata.Name]; ok && s.Metadata.Name != "" {
			c.errorf("$.metadata.name", "scenario names must be unique within a run", "scenario %q is also declared in %s", s.Metadata.Name, fileOf(prev))
		} else {
			names[s.Metadata.Name] = s
		}
		c.run()
		all = append(all, c.ds...)
	}
	all.Sort()
	return all
}

func fileOf(s *spec.Scenario) string {
	if s.Source != nil && s.Source.Path != "" {
		return s.Source.Path
	}
	return "another scenario"
}

type checker struct {
	s   *spec.Scenario
	env *spec.Environment
	src *spec.Source
	ds  spec.Diagnostics
}

func (c *checker) add(level, path, hint, msg string) {
	d := spec.Diagnostic{Level: level, Path: path, Msg: msg, Hint: hint}
	if c.src != nil {
		d.File = c.src.Path
		d.Line, d.Col = c.src.Locate(path)
	}
	c.ds = append(c.ds, d)
}

func (c *checker) errorf(path, hint, format string, args ...any) {
	c.add(spec.LevelError, path, hint, fmt.Sprintf(format, args...))
}

func (c *checker) warnf(path, hint, format string, args ...any) {
	c.add(spec.LevelWarning, path, hint, fmt.Sprintf(format, args...))
}

func (c *checker) run() {
	c.cel()
	c.references()
	if c.env != nil {
		c.environment()
	}
	c.templates()
	c.faultDeterminism()
	c.trials()
	if c.env != nil {
		c.fixedListeners()
	}
	c.probeKeys()
}

// ---- CEL ----

var undeclared = regexp.MustCompile(`undeclared reference to '([A-Za-z_][A-Za-z0-9_]*)'`)

func (c *checker) compile(path string, ctxt celx.Context, expr string) {
	if strings.TrimSpace(expr) == "" {
		return // required-ness is structural
	}
	_, err := celx.Compile(ctxt, expr)
	if err == nil {
		return
	}
	msg := err.Error()
	if i := strings.Index(msg, ": "); i >= 0 && strings.HasPrefix(msg, "cel.") {
		msg = msg[i+2:]
	}
	hint := ""
	if m := undeclared.FindStringSubmatch(msg); m != nil {
		var vars []string
		for _, v := range celx.Variables(ctxt) {
			vars = append(vars, v.Name)
		}
		hint = didYouMean(m[1], vars)
		if hint == "" {
			hint = fmt.Sprintf("variables available in %s expressions: %s", ctxt, strings.Join(vars, ", "))
		}
	}
	c.errorf(path, hint, "%s", msg)
}

func (c *checker) cel() {
	sp := &c.s.Spec
	for i, a := range sp.Assertions {
		ctxt := celx.ContextAssertTrial
		if a.Scope == spec.AssertSession {
			ctxt = celx.ContextAssertSession
		}
		c.compile(fmt.Sprintf("$.spec.assertions[%d].expr", i), ctxt, a.Expr)
	}
	for i, f := range sp.Faults {
		c.compile(fmt.Sprintf("$.spec.faults[%d].match.when", i), celx.ContextRequest, f.Match.When)
	}
	for i, p := range sp.Probes {
		if p.HTTP != nil {
			c.compile(fmt.Sprintf("$.spec.probes[%d].http.rows", i), celx.ContextRows, p.HTTP.Rows)
		}
	}
	if cl := sp.Claims; cl != nil && cl.Source == spec.ClaimsCEL {
		c.compile("$.spec.claims.expr", celx.ContextClaims, cl.Expr)
	}
}

// ---- references inside the scenario ----

func (c *checker) references() {
	sp := &c.s.Spec
	ups := sp.Upstreams
	upSet := set(ups)
	ref := func(path, kind, name string, declared []string, where string) {
		if name == "" || contains(declared, name) {
			return
		}
		hint := didYouMean(name, declared)
		if hint == "" {
			hint = "declare it under " + where
		}
		c.errorf(path, hint, "%s %q is not declared in %s", kind, name, where)
	}
	for i, f := range sp.Faults {
		p := fmt.Sprintf("$.spec.faults[%d].match", i)
		if !upSet[f.Match.Upstream] {
			ref(p+".upstream", "upstream", f.Match.Upstream, ups, "spec.upstreams")
		}
		ref(p+".operation", "operation", f.Match.Operation, opNames(sp), "spec.operations")
		if s := f.Match.Session; s != "" {
			name := s
			if j := strings.IndexByte(s, '#'); j >= 0 {
				name = s[:j]
			}
			ref(p+".session", "session", name, sessionNames(sp), "spec.sessions")
		}
	}
	steps := func(kind string, list []spec.Step) {
		for i, st := range list {
			if st.HTTP != nil && !upSet[st.HTTP.Upstream] {
				ref(fmt.Sprintf("$.spec.%s[%d].http.upstream", kind, i), "upstream", st.HTTP.Upstream, ups, "spec.upstreams")
			}
		}
	}
	steps("setup", sp.Setup)
	steps("teardown", sp.Teardown)
	for i, p := range sp.Probes {
		if p.HTTP != nil && !upSet[p.HTTP.Upstream] {
			ref(fmt.Sprintf("$.spec.probes[%d].http.upstream", i), "upstream", p.HTTP.Upstream, ups, "spec.upstreams")
		}
	}
	for i, op := range sp.Operations {
		if !upSet[op.Upstream] {
			ref(fmt.Sprintf("$.spec.operations[%d].upstream", i), "upstream", op.Upstream, ups, "spec.upstreams")
		}
		ref(fmt.Sprintf("$.spec.operations[%d].compensatedBy", i), "operation", op.CompensatedBy, opNames(sp), "spec.operations")
	}
	for i, a := range sp.Assertions {
		ref(fmt.Sprintf("$.spec.assertions[%d].session", i), "session", a.Session, sessionNames(sp), "spec.sessions")
	}
	if cc := sp.Concurrency; cc != nil {
		for i, h := range cc.Hold {
			if !upSet[h] {
				ref(fmt.Sprintf("$.spec.concurrency.hold[%d]", i), "upstream", h, ups, "spec.upstreams")
			}
		}
	}
}

// ---- references into the environment ----

func (c *checker) environment() {
	sp := &c.s.Spec
	envFile := "the environment"
	if c.env.Source != nil && c.env.Source.Path != "" {
		envFile = c.env.Source.Path
	}
	var upNames, dbNames, plNames []string
	for _, u := range c.env.Spec.Upstreams {
		upNames = append(upNames, u.Name)
	}
	for _, d := range c.env.Spec.Databases {
		dbNames = append(dbNames, d.Name)
	}
	for _, p := range c.env.Spec.Plugins {
		plNames = append(plNames, p.Name)
	}
	missing := func(path, kind, name string, declared []string, section string) {
		if name == "" || contains(declared, name) {
			return
		}
		hint := didYouMean(name, declared)
		if hint == "" {
			hint = fmt.Sprintf("declare it under spec.%s in %s", section, envFile)
		}
		c.errorf(path, hint, "%s %q is not declared in environment %q", kind, name, c.env.Metadata.Name)
	}
	for i, u := range sp.Upstreams {
		missing(fmt.Sprintf("$.spec.upstreams[%d]", i), "upstream", u, upNames, "upstreams")
	}
	steps := func(kind string, list []spec.Step) {
		for i, st := range list {
			p := fmt.Sprintf("$.spec.%s[%d]", kind, i)
			if st.SQL != nil {
				missing(p+".sql.database", "database", st.SQL.Database, dbNames, "databases")
			}
			if st.Plugin != nil {
				missing(p+".plugin.plugin", "plugin", st.Plugin.Plugin, plNames, "plugins")
			}
		}
	}
	steps("setup", sp.Setup)
	steps("teardown", sp.Teardown)
	for i, pr := range sp.Probes {
		p := fmt.Sprintf("$.spec.probes[%d]", i)
		if pr.SQL != nil {
			missing(p+".sql.database", "database", pr.SQL.Database, dbNames, "databases")
		}
		if pr.Plugin != nil {
			missing(p+".plugin.plugin", "plugin", pr.Plugin.Plugin, plNames, "plugins")
		}
	}
	if cl := sp.Claims; cl != nil && cl.Source == spec.ClaimsPlugin && cl.Plugin != nil {
		missing("$.spec.claims.plugin.plugin", "plugin", cl.Plugin.Plugin, plNames, "plugins")
	}
}

// ---- templates ----

var templateRef = regexp.MustCompile(`\$\$\{|\$\{([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\}|\$\{([^}]*)\}`)

var fixedNamespaces = map[string][]string{
	"run":      {"id", "seed", "label"},
	"scenario": {"name"},
	"trial":    {"index", "key", "seed", "uid"},
	"session":  {"key", "name", "replica"},
}

// templates checks ${namespace.name} references in templated fields.
// session.* is valid only in session inputs and session-scope assertion
// messages; environment.* is checked only when the environment is known.
func (c *checker) templates() {
	sp := &c.s.Spec
	vars := keys(sp.Vars)
	var envVars []string
	if c.env != nil {
		envVars = keys(c.env.Spec.Vars)
	}
	check := func(path, s string, session bool) {
		for _, m := range templateRef.FindAllStringSubmatch(s, -1) {
			if m[0] == "$${" {
				continue
			}
			if m[1] == "" {
				inner := m[3]
				if strings.HasPrefix(inner, "env:") || strings.HasPrefix(inner, "file:") {
					// Scenarios are portable and never read secrets: probe
					// and step fields refuse the reference when the trial
					// runs, and session input and messages would carry it
					// as literal text.
					c.errorf(path, "put the credential in the environment file (upstream headers are sent with every probe and step request to that upstream); write $${ for a literal",
						"secret reference %s in a scenario: scenario documents cannot read secrets", m[0])
					continue
				}
				c.errorf(path, "templates have the form ${namespace.name}, e.g. ${vars.calendar}; write $${ for a literal", "malformed template reference %q", m[0])
				continue
			}
			ns, name := m[1], m[2]
			var known []string
			switch ns {
			case "vars":
				known = vars
			case "environment":
				if c.env == nil {
					continue
				}
				known = envVars
			case "session":
				if !session {
					c.errorf(path, "session values are available only in sessions[].input and session-scope assertion messages", "%s is not available here", m[0])
					continue
				}
				known = fixedNamespaces[ns]
			default:
				var ok bool
				if known, ok = fixedNamespaces[ns]; !ok {
					namespaces := []string{"environment", "run", "scenario", "session", "trial", "vars"}
					hint := didYouMean(ns, namespaces)
					if hint == "" {
						hint = "namespaces: " + strings.Join(namespaces, ", ")
					}
					c.errorf(path, hint, "unknown template namespace %q in %s", ns, m[0])
					continue
				}
			}
			if !contains(known, name) {
				hint := didYouMean(name, known)
				if hint == "" && len(known) > 0 {
					hint = fmt.Sprintf("%s has: %s", ns, strings.Join(known, ", "))
				} else if hint == "" {
					hint = fmt.Sprintf("declare it under spec.vars (%s has no entries)", ns)
				}
				c.errorf(path, hint, "template %s refers to an undeclared %s value", m[0], ns)
			}
		}
	}
	walk := func(path string, v any, session bool) {
		var rec func(p string, v any)
		rec = func(p string, v any) {
			switch t := v.(type) {
			case string:
				check(p, t, session)
			case map[string]any:
				for _, k := range sortedKeys(t) {
					rec(p+"."+k, t[k])
				}
			case []any:
				for i, e := range t {
					rec(fmt.Sprintf("%s[%d]", p, i), e)
				}
			case map[string]string:
				for _, k := range keys(t) {
					rec(p+"."+k, t[k])
				}
			}
		}
		rec(path, v)
	}
	for _, k := range keys(sp.Vars) {
		v := sp.Vars[k]
		for _, m := range templateRef.FindAllStringSubmatch(v, -1) {
			if m[1] == "vars" {
				c.errorf("$.spec.vars."+k, "vars are expanded once, before other templates; inline the value instead", "variable %s refers to another variable (%s)", k, m[0])
			}
		}
		walk("$.spec.vars."+k, strings.ReplaceAll(v, "${vars.", "$${vars."), false)
	}
	for i, ss := range sp.Sessions {
		walk(fmt.Sprintf("$.spec.sessions[%d].input", i), ss.Input, true)
	}
	stepTemplates := func(kind string, list []spec.Step) {
		for i, st := range list {
			if h := st.HTTP; h != nil {
				p := fmt.Sprintf("$.spec.%s[%d].http", kind, i)
				walk(p+".path", h.Path, false)
				walk(p+".query", h.Query, false)
				walk(p+".headers", h.Headers, false)
				walk(p+".body", h.Body, false)
			}
		}
	}
	stepTemplates("setup", sp.Setup)
	stepTemplates("teardown", sp.Teardown)
	for i, pr := range sp.Probes {
		if h := pr.HTTP; h != nil {
			p := fmt.Sprintf("$.spec.probes[%d].http", i)
			walk(p+".path", h.Path, false)
			walk(p+".query", h.Query, false)
			walk(p+".headers", h.Headers, false)
		}
	}
	for i, a := range sp.Assertions {
		walk(fmt.Sprintf("$.spec.assertions[%d].message", i), a.Message, a.Scope == spec.AssertSession)
	}
}

// ---- warnings ----

// faultDeterminism warns about trial-scope occurrence counting that depends
// on the order in which concurrent sessions happen to reach the upstream.
func (c *checker) faultDeterminism() {
	sp := &c.s.Spec
	replicas := map[string]int{}
	total := 0
	for _, ss := range sp.Sessions {
		n := ss.Replicas
		if n == 0 {
			n = 1
		}
		replicas[ss.Name] = n
		total += n
	}
	for i, f := range sp.Faults {
		if f.Scope == spec.ScopeSession {
			continue
		}
		o := f.Occurrence
		if o.Always && o.Max == 0 {
			continue // fires on every match: nothing depends on the count
		}
		// A probability rule depends on the count too: its draw is
		// FaultUniform(trial seed, rule, scope, counter), so which of two
		// concurrent requests gets which draw is a matter of arrival order
		// unless the scheduler orders them. Every strategy does, race
		// included (requests released together are planned in choice
		// order).
		n := total
		if s := f.Match.Session; s != "" {
			if strings.Contains(s, "#") {
				n = 1
			} else {
				n = replicas[s]
			}
		}
		if n < 2 {
			continue
		}
		if c.ordered(f.Match.Upstream) {
			continue
		}
		c.warnf(fmt.Sprintf("$.spec.faults[%d].scope", i),
			"set scope: session to count per session, or enable concurrency.strategy and hold this upstream so the order is scheduled",
			"fault %q counts occurrences per trial across %d concurrent sessions, but requests to upstream %q are not ordered by the scheduler, so which session receives the counted request varies between trials and is not reproduced by seed",
			f.Name, n, f.Match.Upstream)
	}
}

// ordered reports whether requests to upstream are scheduling points.
func (c *checker) ordered(upstream string) bool {
	cc := c.s.Spec.Concurrency
	if cc == nil || cc.Strategy == "" || cc.Strategy == spec.StrategyNone {
		return false
	}
	if len(cc.Hold) > 0 {
		return contains(cc.Hold, upstream)
	}
	if c.env == nil {
		return true // default hold is every http upstream; kinds unknown without env
	}
	if u, ok := c.env.Upstream(upstream); ok {
		return u.Kind != spec.UpstreamLLM
	}
	return true
}

func (c *checker) trials() {
	sp := &c.s.Spec
	t := sp.Trials
	if cc := sp.Concurrency; cc != nil && cc.Strategy == spec.StrategyExhaustive && t.Parallel > 1 {
		c.warnf("$.spec.trials.parallel", "set trials.parallel: 1 for exhaustive exploration",
			"exhaustive exploration enumerates schedules in order; with parallel %d trials, schedules are claimed concurrently and the exploration order and coverage report are not reproducible", t.Parallel)
	}
	sq := t.Sequential
	if sq == nil || t.Count <= 0 || sq.P0 <= 0 || sq.P1 <= 0 || sq.P1 >= sq.P0 || sq.P0 >= 1 {
		return
	}
	alpha, beta := sq.Alpha, sq.Beta
	if alpha <= 0 {
		alpha = spec.DefaultSequentialAlpha
	}
	if beta <= 0 {
		beta = spec.DefaultSequentialBeta
	}
	// Passes needed for the SPRT log-likelihood ratio to reach the accept
	// boundary ln(beta/(1-alpha)) when every trial passes.
	need := int(math.Ceil(math.Log(beta/(1-alpha)) / math.Log(sq.P1/sq.P0)))
	minTrials := sq.MinTrials
	switch {
	case minTrials >= t.Count:
		c.warnf("$.spec.trials.sequential.minTrials", fmt.Sprintf("lower minTrials below %d or raise trials.count", t.Count),
			"minTrials (%d) leaves no room for early stopping with count %d; the sequential test always runs every trial", minTrials, t.Count)
	case need > t.Count:
		c.warnf("$.spec.trials.count", fmt.Sprintf("raise trials.count to at least %d, or widen p0/p1", need),
			"with p0=%v, p1=%v, alpha=%v, beta=%v the sequential test needs at least %d consecutive passes to accept, more than count %d; it can only stop early to reject and is otherwise truncated",
			sq.P0, sq.P1, alpha, beta, need, t.Count)
	}
}

// ---- fixed proxy listen addresses ----

// Under header attribution a trial's proxy set binds upstreams[].listen
// exactly, once per trial. Two trials that overlap on one host therefore
// race for the same port, and the loser ends as an infrastructure error.
// Errors do not count against the pass rate, so the scenario can still
// pass on a silently smaller sample; that is why overlap is an error here
// rather than a runtime surprise.

func attribution(env *spec.Environment) spec.Attribution {
	if env.Spec.Proxy.Attribution == "" {
		return spec.AttributionListener
	}
	return env.Spec.Proxy.Attribution
}

// fixedListen is spec.Environment.FixedListen.
func fixedListen(env *spec.Environment, u *spec.Upstream) (host, port string, ok bool) {
	return env.FixedListen(u)
}

// hostsOverlap reports whether two listen hosts on the same port conflict:
// equal literals, or either is a wildcard address. Names are not resolved,
// so localhost and 127.0.0.1 are treated as distinct.
func hostsOverlap(a, b string) bool {
	wildcard := func(h string) bool { return h == "" || h == "0.0.0.0" || h == "::" }
	return a == b || wildcard(a) || wildcard(b)
}

// checkEnvironment reports listen settings that are wrong for the
// environment as a whole, independent of any scenario: listen under
// listener attribution (ignored), and pinned addresses without a
// concurrency limit that keeps trials from overlapping in distributed runs,
// where trials.parallel does not apply.
func checkEnvironment(env *spec.Environment) spec.Diagnostics {
	c := &checker{env: env, src: env.Source}
	for i := range env.Spec.Upstreams {
		u := &env.Spec.Upstreams[i]
		if u.Listen == "" {
			continue
		}
		p := fmt.Sprintf("$.spec.upstreams[%d].listen", i)
		if attribution(env) != spec.AttributionHeader {
			c.warnf(p, "remove listen, or set proxy.attribution: header if the target needs one fixed proxy address per upstream",
				"listen has no effect under listener attribution: every (session, upstream) pair gets its own ephemeral listener, so upstream %q is never served on %s",
				u.Name, u.Listen)
			continue
		}
		if _, _, ok := fixedListen(env, u); !ok {
			continue
		}
		if m := env.Spec.Limits.MaxConcurrentTrials; m != 1 {
			limit := "unset (unlimited)"
			if m > 1 {
				limit = fmt.Sprint(m)
			}
			c.warnf(p, "set limits.maxConcurrentTrials: 1 so trials using this environment never overlap, locally or across workers",
				"every trial binds %s for upstream %q, so trials that overlap on one host (a worker with capacity above 1, or several workers on the same machine) cannot bind it and end as errors; limits.maxConcurrentTrials is %s",
				u.Listen, u.Name, limit)
		}
	}
	return c.ds
}

// fixedListeners reports, for one scenario, pinned listen addresses that
// collide within a trial (two bound upstreams on one address) or across
// the trials the local runner executes concurrently.
func (c *checker) fixedListeners() {
	type pinned struct{ name, host, port, addr string }
	var fixed []pinned
	for i, name := range c.s.Spec.Upstreams {
		u, ok := c.env.Upstream(name)
		if !ok {
			continue // reported as an undeclared upstream
		}
		h, p, ok := fixedListen(c.env, u)
		if !ok {
			continue
		}
		for _, prev := range fixed {
			if prev.port == p && hostsOverlap(prev.host, h) {
				c.errorf(fmt.Sprintf("$.spec.upstreams[%d]", i), "give each upstream its own listen port in the environment",
					"upstreams %q (%s) and %q (%s) are both bound by this scenario on the same address; the second listener cannot bind, so every trial ends as an error",
					prev.name, prev.addr, name, u.Listen)
				break
			}
		}
		fixed = append(fixed, pinned{name: name, host: h, port: p, addr: u.Listen})
	}
	if len(fixed) == 0 {
		return
	}
	// Exhaustive exploration runs one schedule at a time whatever
	// trials.parallel says.
	if cc := c.s.Spec.Concurrency; cc != nil && cc.Strategy == spec.StrategyExhaustive {
		return
	}
	par := max(c.s.Spec.Trials.Parallel, 1)
	if m := c.env.Spec.Limits.MaxConcurrentTrials; m > 0 {
		par = min(par, m)
	}
	if par <= 1 {
		return
	}
	var list []string
	for _, f := range fixed {
		list = append(list, fmt.Sprintf("%q on %s", f.name, f.addr))
	}
	c.errorf("$.spec.trials.parallel",
		"set limits.maxConcurrentTrials: 1 in the environment, set trials.parallel: 1, or remove listen so each trial gets an ephemeral port",
		"%d trials would run at once, but environment %q uses header attribution with a fixed listen address (%s) that every trial binds; overlapping trials cannot bind it and end as errors, which shrinks the sample without failing the scenario",
		par, c.env.Metadata.Name, strings.Join(list, ", "))
}

var (
	selectList = regexp.MustCompile(`(?is)^\s*(?:with\s.*?\)\s*)?select\s+(?:distinct\s+)?(.*?)\s+from\s`)
	idKeyLit   = regexp.MustCompile(`["']id["']\s*:`)
)

// probeKeys warns when a probe has no key although its rows obviously carry
// an id: without a key an updated row appears as one removal plus one
// addition, and delta.NAME.changed stays empty.
func (c *checker) probeKeys() {
	for i, pr := range c.s.Spec.Probes {
		if len(pr.Key) > 0 {
			continue
		}
		obvious := false
		switch {
		case pr.SQL != nil:
			if m := selectList.FindStringSubmatch(pr.SQL.Query); m != nil {
				for _, col := range splitColumns(m[1]) {
					if columnName(col) == "id" {
						obvious = true
					}
				}
			}
		case pr.HTTP != nil:
			obvious = idKeyLit.MatchString(pr.HTTP.Rows)
		}
		if obvious {
			c.warnf(fmt.Sprintf("$.spec.probes[%d]", i), "add key: [id]",
				"probe %q returns an id column but declares no key; rows are compared whole, so an update shows as a removal plus an addition and delta.%s.changed stays empty", pr.Name, pr.Name)
		}
	}
}

// splitColumns splits a select list on top-level commas.
func splitColumns(s string) []string {
	var out []string
	depth, start := 0, 0
	for i, r := range s {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	return append(out, s[start:])
}

// columnName returns the output name of a select-list item: its alias, or
// the last identifier of a column reference.
func columnName(item string) string {
	f := strings.Fields(strings.TrimSpace(item))
	var name string
	switch {
	case len(f) == 1:
		name = f[0]
	case len(f) == 2, len(f) >= 3 && strings.EqualFold(f[len(f)-2], "as"):
		name = f[len(f)-1] // "expr alias" or "expr AS alias"
	default:
		return ""
	}
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		name = name[i+1:]
	}
	return strings.ToLower(strings.Trim(name, `"`+"`"))
}

// ---- helpers ----

// didYouMean returns a hint naming the closest candidate within edit
// distance 2, or "".
func didYouMean(name string, candidates []string) string {
	best, bestD := "", 3
	for _, c := range candidates {
		if c == name {
			return ""
		}
		d := levenshtein(name, c)
		if d < bestD || (d == bestD && c < best) {
			best, bestD = c, d
		}
	}
	if best == "" {
		return ""
	}
	return fmt.Sprintf("did you mean %q?", best)
}

func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

func opNames(sp *spec.ScenarioSpec) []string {
	var out []string
	for _, o := range sp.Operations {
		out = append(out, o.Name)
	}
	return out
}

func sessionNames(sp *spec.ScenarioSpec) []string {
	var out []string
	for _, s := range sp.Sessions {
		out = append(out, s.Name)
	}
	return out
}

func set(xs []string) map[string]bool {
	m := make(map[string]bool, len(xs))
	for _, x := range xs {
		m[x] = true
	}
	return m
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func keys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
