package spec

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/seed"
)

var (
	identPattern  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	envVarPattern = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)
	httpMethods   = []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
)

// Validate performs structural validation of a defaulted scenario. It does
// not resolve references to the environment or compile CEL; see
// internal/validate for semantic validation.
func (s *Scenario) Validate() Diagnostics {
	c := &collector{src: s.Source}
	sp := &s.Spec
	checkName(c, "$.metadata.name", s.Metadata.Name, true)

	ups := map[string]bool{}
	if len(sp.Upstreams) == 0 {
		c.errorf("$.spec.upstreams", "list every upstream the agent calls, e.g. [calendar, llm]", "at least one upstream is required")
	}
	for i, u := range sp.Upstreams {
		p := fmt.Sprintf("$.spec.upstreams[%d]", i)
		checkName(c, p, u, true)
		if ups[u] {
			c.errorf(p, "", "upstream %q listed twice", u)
		}
		ups[u] = true
	}
	for k := range sp.Vars {
		if !identPattern.MatchString(k) {
			c.errorf("$.spec.vars."+k, "variable names are used in CEL; use letters, digits and underscores", "invalid variable name %q", k)
		}
	}

	if len(sp.Sessions) == 0 {
		c.errorf("$.spec.sessions", "", "at least one session is required")
	}
	sessions := map[string]bool{}
	for i, ss := range sp.Sessions {
		p := fmt.Sprintf("$.spec.sessions[%d]", i)
		checkName(c, p+".name", ss.Name, true)
		if strings.Contains(ss.Name, "#") {
			c.errorf(p+".name", "", "session names must not contain '#'")
		}
		if sessions[ss.Name] {
			c.errorf(p+".name", "", "duplicate session name %q", ss.Name)
		}
		sessions[ss.Name] = true
		if ss.Replicas < 1 || ss.Replicas > 256 {
			c.errorf(p+".replicas", "", "replicas must be between 1 and 256, got %d", ss.Replicas)
		}
		checkDur(c, p+".startDelay", ss.StartDelay)
		checkDur(c, p+".timeout", ss.Timeout)
	}

	stepNames := map[string]bool{}
	for i := range sp.Setup {
		validateStep(c, fmt.Sprintf("$.spec.setup[%d]", i), &sp.Setup[i], ups, stepNames)
	}
	stepNames = map[string]bool{}
	for i := range sp.Teardown {
		validateStep(c, fmt.Sprintf("$.spec.teardown[%d]", i), &sp.Teardown[i], ups, stepNames)
	}

	probes := map[string]bool{}
	for i, pr := range sp.Probes {
		p := fmt.Sprintf("$.spec.probes[%d]", i)
		checkName(c, p+".name", pr.Name, true)
		if probes[pr.Name] {
			c.errorf(p+".name", "", "duplicate probe name %q", pr.Name)
		}
		probes[pr.Name] = true
		if !identPattern.MatchString(pr.Name) {
			c.errorf(p+".name", "probe names are CEL map keys (delta.NAME); use letters, digits and underscores", "probe name %q is not a CEL identifier", pr.Name)
		}
		for j, ph := range pr.When {
			if !ph.valid() {
				c.errorf(fmt.Sprintf("%s.when[%d]", p, j), "use before or after", "invalid phase %q", ph)
			}
		}
		n := countSet(pr.HTTP != nil, pr.SQL != nil, pr.Plugin != nil)
		if n != 1 {
			c.errorf(p, "set exactly one of http, sql, plugin", "probe must declare exactly one source, found %d", n)
		}
		if h := pr.HTTP; h != nil {
			checkUpstreamRef(c, p+".http.upstream", h.Upstream, ups)
			checkMethod(c, p+".http.method", h.Method)
			checkPath(c, p+".http.path", h.Path)
			if strings.TrimSpace(h.Rows) == "" {
				c.errorf(p+".http.rows", "for example: response.json.items", "rows expression is required")
			}
		}
		if q := pr.SQL; q != nil {
			if q.Database == "" {
				c.errorf(p+".sql.database", "", "database is required")
			}
			if strings.TrimSpace(q.Query) == "" {
				c.errorf(p+".sql.query", "", "query is required")
			}
		}
		if pl := pr.Plugin; pl != nil && pl.Plugin == "" {
			c.errorf(p+".plugin.plugin", "", "plugin name is required")
		}
	}

	ops := map[string]bool{}
	for _, op := range sp.Operations {
		ops[op.Name] = true
	}
	seenOps := map[string]bool{}
	for i, op := range sp.Operations {
		p := fmt.Sprintf("$.spec.operations[%d]", i)
		checkName(c, p+".name", op.Name, true)
		if seenOps[op.Name] {
			c.errorf(p+".name", "", "duplicate operation name %q", op.Name)
		}
		seenOps[op.Name] = true
		checkUpstreamRef(c, p+".upstream", op.Upstream, ups)
		if op.Method == "" {
			c.errorf(p+".method", "", "method is required")
		} else {
			checkMethod(c, p+".method", op.Method)
		}
		checkPathPattern(c, p+".path", op.Path, true)
		if !contains(effects, string(op.Effect)) {
			c.errorf(p+".effect", "use one of "+strings.Join(effects, ", "), "invalid effect %q", op.Effect)
		}
		if k := op.IdempotencyKey; k != nil {
			if countSet(k.Header != "", k.JSONPointer != "") != 1 {
				c.errorf(p+".idempotencyKey", "set exactly one of header, jsonPointer", "invalid idempotency key location")
			}
			if k.JSONPointer != "" && !strings.HasPrefix(k.JSONPointer, "/") {
				c.errorf(p+".idempotencyKey.jsonPointer", "JSON pointers start with '/', e.g. /idempotency_key", "invalid JSON pointer %q", k.JSONPointer)
			}
		}
		if op.CompensatedBy != "" && !ops[op.CompensatedBy] {
			c.errorf(p+".compensatedBy", "", "operation %q is not declared", op.CompensatedBy)
		}
	}

	faults := map[string]bool{}
	for i := range sp.Faults {
		validateFault(c, fmt.Sprintf("$.spec.faults[%d]", i), &sp.Faults[i], ups, ops, sessions, faults)
	}

	if cl := sp.Claims; cl != nil {
		switch cl.Source {
		case ClaimsStructured:
		case ClaimsCEL:
			if strings.TrimSpace(cl.Expr) == "" {
				c.errorf("$.spec.claims.expr", "", "source cel requires expr")
			}
		case ClaimsLLM:
			if cl.LLM == nil {
				c.errorf("$.spec.claims.llm", "the model extractor must be configured explicitly", "source llm requires an llm block")
			} else {
				if cl.LLM.Provider != ProviderAnthropic {
					c.errorf("$.spec.claims.llm.provider", "set provider: anthropic", "unsupported provider %q", cl.LLM.Provider)
				}
				if cl.LLM.Model == "" {
					c.errorf("$.spec.claims.llm.model", "for example claude-haiku-5-5", "model is required")
				}
				if !envVarPattern.MatchString(cl.LLM.APIKeyEnv) {
					c.errorf("$.spec.claims.llm.apiKeyEnv", "", "invalid environment variable name %q", cl.LLM.APIKeyEnv)
				}
			}
		case ClaimsPlugin:
			if cl.Plugin == nil || cl.Plugin.Plugin == "" {
				c.errorf("$.spec.claims.plugin", "", "source plugin requires plugin.plugin")
			}
		default:
			c.errorf("$.spec.claims.source", "use structured, cel, llm or plugin", "invalid claim source %q", cl.Source)
		}
	}

	asserts := map[string]bool{}
	for i, a := range sp.Assertions {
		p := fmt.Sprintf("$.spec.assertions[%d]", i)
		checkName(c, p+".name", a.Name, true)
		if asserts[a.Name] {
			c.errorf(p+".name", "", "duplicate assertion name %q", a.Name)
		}
		asserts[a.Name] = true
		if strings.TrimSpace(a.Expr) == "" {
			c.errorf(p+".expr", "", "expr is required")
		}
		if a.Scope != AssertTrial && a.Scope != AssertSession {
			c.errorf(p+".scope", "use trial or session", "invalid scope %q", a.Scope)
		}
		if a.Session != "" {
			if a.Scope != AssertSession {
				c.errorf(p+".session", "set scope: session", "session restriction requires session scope")
			}
			if !sessions[a.Session] {
				c.errorf(p+".session", "", "session %q is not declared", a.Session)
			}
		}
		if !a.Severity.valid() {
			c.errorf(p+".severity", "use error, warning or off", "invalid severity %q", a.Severity)
		}
	}

	if an := sp.Analyzers; an != nil {
		for name, t := range map[string]*AnalyzerToggle{
			"duplicateWrite": an.DuplicateWrite, "retryWithoutIdempotencyKey": an.RetryWithoutIdempotencyKey,
			"successClaimWithoutWrite": an.SuccessClaimWithoutWrite, "writeAfterReportedFailure": an.WriteAfterReportedFailure,
			"missingCompensation": an.MissingCompensation,
		} {
			if t != nil && t.Severity != "" && !t.Severity.valid() {
				c.errorf("$.spec.analyzers."+name+".severity", "use error, warning or off", "invalid severity %q", t.Severity)
			}
		}
		if rs := an.RetryStorm; rs != nil {
			if rs.Severity != "" && !rs.Severity.valid() {
				c.errorf("$.spec.analyzers.retryStorm.severity", "use error, warning or off", "invalid severity %q", rs.Severity)
			}
			if rs.MaxAttempts < 1 {
				c.errorf("$.spec.analyzers.retryStorm.maxAttempts", "", "maxAttempts must be at least 1")
			}
			checkDur(c, "$.spec.analyzers.retryStorm.window", rs.Window)
			checkDur(c, "$.spec.analyzers.retryStorm.tolerance", rs.Tolerance)
		}
	}

	if cc := sp.Concurrency; cc != nil {
		p := "$.spec.concurrency"
		switch cc.Strategy {
		case StrategyNone, StrategyPCT, StrategyRandom, StrategyRace, StrategyExhaustive:
		default:
			c.errorf(p+".strategy", "use none, pct, random, race or exhaustive", "invalid strategy %q", cc.Strategy)
		}
		if cc.Depth < 1 {
			c.errorf(p+".depth", "", "depth must be at least 1")
		}
		if cc.MaxSteps < 1 {
			c.errorf(p+".maxSteps", "", "maxSteps must be at least 1")
		}
		if cc.MaxSchedules < 1 {
			c.errorf(p+".maxSchedules", "", "maxSchedules must be at least 1")
		}
		for i, u := range cc.Hold {
			checkUpstreamRef(c, fmt.Sprintf("%s.hold[%d]", p, i), u, ups)
		}
		checkDur(c, p+".settle", cc.Settle)
		checkDur(c, p+".stallTimeout", cc.StallTimeout)
		total := 0
		for _, ss := range sp.Sessions {
			total += ss.Replicas
		}
		if cc.Strategy != StrategyNone && total < 2 {
			c.warnf(p+".strategy", "add sessions or replicas", "interleaving control has no effect with a single session")
		}
	}

	validateTrials(c, "$.spec.trials", &sp.Trials)

	if r := sp.Replay; r != nil {
		if r.Volatile != VolatileAuto && r.Volatile != VolatileOff {
			c.errorf("$.spec.replay.volatile", "use auto or off", "invalid volatile mode %q", r.Volatile)
		}
		for i, ptr := range r.IgnoreJSON {
			if !strings.HasPrefix(ptr, "/") {
				c.errorf(fmt.Sprintf("$.spec.replay.ignoreJSON[%d]", i), "JSON pointers start with '/'", "invalid JSON pointer %q", ptr)
			}
		}
	}
	checkDur(c, "$.spec.timeouts.trial", sp.Timeouts.Trial)
	checkDur(c, "$.spec.timeouts.setup", sp.Timeouts.Setup)
	checkDur(c, "$.spec.timeouts.probe", sp.Timeouts.Probe)
	checkDur(c, "$.spec.timeouts.settle", sp.Timeouts.Settle)
	checkDur(c, "$.spec.timeouts.quiesce", sp.Timeouts.Quiesce)
	return c.ds
}

func validateStep(c *collector, p string, st *Step, ups map[string]bool, names map[string]bool) {
	checkName(c, p+".name", st.Name, true)
	if names[st.Name] {
		c.errorf(p+".name", "", "duplicate step name %q", st.Name)
	}
	names[st.Name] = true
	if n := countSet(st.HTTP != nil, st.SQL != nil, st.Plugin != nil); n != 1 {
		c.errorf(p, "set exactly one of http, sql, plugin", "step must declare exactly one action, found %d", n)
	}
	if h := st.HTTP; h != nil {
		checkUpstreamRef(c, p+".http.upstream", h.Upstream, ups)
		if h.Method == "" {
			c.errorf(p+".http.method", "", "method is required for setup and teardown requests")
		} else {
			checkMethod(c, p+".http.method", h.Method)
		}
		checkPath(c, p+".http.path", h.Path)
		for i, s := range h.ExpectStatus {
			if s < 100 || s > 599 {
				c.errorf(fmt.Sprintf("%s.http.expectStatus[%d]", p, i), "", "invalid HTTP status %d", s)
			}
		}
	}
	if q := st.SQL; q != nil {
		if q.Database == "" {
			c.errorf(p+".sql.database", "", "database is required")
		}
		if strings.TrimSpace(q.Statement) == "" {
			c.errorf(p+".sql.statement", "", "statement is required")
		}
	}
	if pl := st.Plugin; pl != nil && pl.Plugin == "" {
		c.errorf(p+".plugin.plugin", "", "plugin name is required")
	}
}

func validateFault(c *collector, p string, f *FaultRule, ups, ops, sessions, names map[string]bool) {
	checkName(c, p+".name", f.Name, true)
	if names[f.Name] {
		c.errorf(p+".name", "", "duplicate fault name %q", f.Name)
	}
	names[f.Name] = true
	m := &f.Match
	checkUpstreamRef(c, p+".match.upstream", m.Upstream, ups)
	if m.Operation != "" && !ops[m.Operation] {
		c.errorf(p+".match.operation", "declare it under spec.operations", "operation %q is not declared", m.Operation)
	}
	if m.Method != "" {
		checkMethod(c, p+".match.method", m.Method)
	}
	checkPathPattern(c, p+".match.path", m.Path, false)
	for h, v := range m.Headers {
		if strings.HasPrefix(v, "~") {
			if _, err := regexp.Compile(v[1:]); err != nil {
				c.errorf(p+".match.headers."+h, "", "invalid regular expression: %v", err)
			}
		}
	}
	if m.Session != "" {
		name := m.Session
		if i := strings.IndexByte(name, '#'); i >= 0 {
			name = name[:i]
		}
		if !sessions[name] {
			c.errorf(p+".match.session", "", "session %q is not declared", m.Session)
		}
	}
	o := f.Occurrence
	if n := countSet(o.Nth != 0, o.First != 0, o.Every != 0, o.Probability != 0, o.Always); n != 1 {
		c.errorf(p+".occurrence", "set exactly one of nth, first, every, probability, always", "occurrence must select exactly one mode, found %d", n)
	}
	if o.Nth < 0 || o.First < 0 || o.Every < 0 || o.Max < 0 {
		c.errorf(p+".occurrence", "", "occurrence counts must be positive")
	}
	if o.Probability < 0 || o.Probability > 1 {
		c.errorf(p+".occurrence.probability", "", "probability must be in (0, 1], got %v", o.Probability)
	}
	if o.Max != 0 && (o.Nth != 0 || o.First != 0) {
		c.errorf(p+".occurrence.max", "", "max applies only to every, probability and always")
	}
	if f.Scope != ScopeTrial && f.Scope != ScopeSession {
		c.errorf(p+".scope", "use trial or session", "invalid scope %q", f.Scope)
	}
	validateAction(c, p+".action", &f.Action)
}

func validateAction(c *collector, p string, a *FaultActionSpec) {
	if !contains(faultTypes, string(a.Type)) {
		c.errorf(p+".type", "use one of "+strings.Join(faultTypes, ", "), "invalid fault type %q", a.Type)
		return
	}
	allowed := map[FaultType][]string{
		FaultLatency:   {"delay", "jitter", "phase"},
		FaultError:     {"status", "body", "headers"},
		FaultThrottle:  {"status", "body", "headers", "retryAfter", "retryAfterFormat"},
		FaultReset:     {},
		FaultTimeout:   {"holdFor"},
		FaultUncertain: {"mode", "holdFor", "status", "body", "headers"},
		FaultMalformed: {"mode"},
		FaultTruncate:  {"bytes"},
		FaultStreamCut: {"events"},
	}[a.Type]
	set := map[string]bool{
		"delay": a.Delay != "", "jitter": a.Jitter != "", "phase": a.Phase != "", "status": a.Status != 0,
		"body": a.Body != "", "headers": len(a.Headers) > 0, "retryAfter": a.RetryAfter != "",
		"retryAfterFormat": a.RetryAfterFormat != "", "mode": a.Mode != "", "holdFor": a.HoldFor != "",
		"bytes": a.Bytes != 0, "events": a.Events != 0,
	}
	for field, isSet := range set {
		if isSet && !contains(allowed, field) {
			c.errorf(p+"."+field, fmt.Sprintf("fields for %s: %s", a.Type, strings.Join(allowed, ", ")), "field %q does not apply to fault type %s", field, a.Type)
		}
	}
	checkDur(c, p+".delay", a.Delay)
	checkDur(c, p+".jitter", a.Jitter)
	checkDur(c, p+".retryAfter", a.RetryAfter)
	checkDur(c, p+".holdFor", a.HoldFor)
	if a.Status != 0 && (a.Status < 100 || a.Status > 599) {
		c.errorf(p+".status", "", "invalid HTTP status %d", a.Status)
	}
	switch a.Type {
	case FaultLatency:
		if a.Delay == "" && a.Jitter == "" {
			c.errorf(p+".delay", "", "latency requires delay or jitter")
		}
		if a.Phase != LatencyPhaseRequest && a.Phase != LatencyPhaseResponse {
			c.errorf(p+".phase", "use request or response", "invalid phase %q", a.Phase)
		}
	case FaultThrottle:
		if a.Status != 429 && a.Status != 503 {
			c.errorf(p+".status", "throttling is signalled with 429 or 503", "invalid throttle status %d", a.Status)
		}
		if a.RetryAfterFormat != RetryAfterSeconds && a.RetryAfterFormat != RetryAfterHTTPDate {
			c.errorf(p+".retryAfterFormat", "use seconds or http-date", "invalid format %q", a.RetryAfterFormat)
		}
	case FaultUncertain:
		switch a.Mode {
		case UncertainTimeout, UncertainReset, UncertainError:
		default:
			c.errorf(p+".mode", "use timeout, reset or error", "invalid uncertain mode %q", a.Mode)
		}
		if a.Mode != UncertainError && (a.Status != 0 || a.Body != "" || len(a.Headers) > 0) {
			c.errorf(p+".mode", "status, body and headers apply only to mode error", "fields do not apply to mode %q", a.Mode)
		}
		if a.Mode != UncertainTimeout && a.HoldFor != "" {
			c.errorf(p+".holdFor", "", "holdFor applies only to mode timeout")
		}
	case FaultMalformed:
		switch a.Mode {
		case MalformedInvalidJSON, MalformedWrongType, MalformedEmpty:
		default:
			c.errorf(p+".mode", "use invalid-json, wrong-content-type or empty", "invalid malformed mode %q", a.Mode)
		}
	case FaultTruncate:
		if a.Bytes < 0 {
			c.errorf(p+".bytes", "", "bytes must not be negative")
		}
	case FaultStreamCut:
		if a.Events < 0 {
			c.errorf(p+".events", "", "events must not be negative")
		}
	}
}

func validateTrials(c *collector, p string, t *Trials) {
	if t.Count < 1 || t.Count > 100000 {
		c.errorf(p+".count", "", "count must be between 1 and 100000, got %d", t.Count)
	}
	if t.Parallel < 1 {
		c.errorf(p+".parallel", "", "parallel must be at least 1")
	}
	if t.MaxErrors != nil && *t.MaxErrors < 0 {
		c.errorf(p+".maxErrors", "", "maxErrors must not be negative")
	}
	if t.Seed != "" {
		if _, err := seed.Parse(t.Seed); err != nil {
			c.errorf(p+".seed", "", "%v", err)
		}
	}
	if sq := t.Sequential; sq != nil {
		if !(sq.P1 > 0 && sq.P1 < sq.P0 && sq.P0 < 1) {
			c.errorf(p+".sequential", "require 0 < p1 < p0 < 1, e.g. p0: 0.95, p1: 0.80", "invalid hypotheses p0=%v p1=%v", sq.P0, sq.P1)
		}
		if sq.Alpha <= 0 || sq.Alpha >= 0.5 {
			c.errorf(p+".sequential.alpha", "", "alpha must be in (0, 0.5)")
		}
		if sq.Beta <= 0 || sq.Beta >= 0.5 {
			c.errorf(p+".sequential.beta", "", "beta must be in (0, 0.5)")
		}
		if sq.MinTrials < 1 || sq.MinTrials > t.Count {
			c.errorf(p+".sequential.minTrials", "", "minTrials must be between 1 and count (%d)", t.Count)
		}
	}
	if ps := t.Pass; ps != nil {
		if ps.Criterion != CriterionObserved && ps.Criterion != CriterionLowerBound {
			c.errorf(p+".pass.criterion", "use observed or lower-bound", "invalid criterion %q", ps.Criterion)
		}
		if ps.MinRate != nil && (*ps.MinRate < 0 || *ps.MinRate > 1) {
			c.errorf(p+".pass.minRate", "", "minRate must be in [0, 1]")
		}
		if ps.Confidence <= 0 || ps.Confidence >= 1 {
			c.errorf(p+".pass.confidence", "", "confidence must be in (0, 1)")
		}
		if ps.Interval != IntervalWilson && ps.Interval != IntervalClopperPearson {
			c.errorf(p+".pass.interval", "use wilson or clopper-pearson", "invalid interval %q", ps.Interval)
		}
	}
}

// Validate performs structural validation of a defaulted environment.
func (e *Environment) Validate() Diagnostics {
	c := &collector{src: e.Source}
	sp := &e.Spec
	checkName(c, "$.metadata.name", e.Metadata.Name, true)
	if sp.Designation == "" {
		c.errorf("$.spec.designation", "declare development, test, staging or sandbox", "designation is required")
	} else if !sp.Designation.valid() {
		c.errorf("$.spec.designation", "use development, test, staging, sandbox or production", "invalid designation %q", sp.Designation)
	}
	names := map[string]bool{}
	for i, u := range sp.Upstreams {
		p := fmt.Sprintf("$.spec.upstreams[%d]", i)
		checkName(c, p+".name", u.Name, true)
		if names[u.Name] {
			c.errorf(p+".name", "", "duplicate upstream %q", u.Name)
		}
		names[u.Name] = true
		checkBaseURL(c, p+".url", u.URL)
		if u.Kind != UpstreamHTTP && u.Kind != UpstreamLLM {
			c.errorf(p+".kind", "use http or llm", "invalid upstream kind %q", u.Kind)
		}
		if !u.Designation.valid() {
			c.errorf(p+".designation", "", "invalid designation %q", u.Designation)
		}
		for j, v := range u.Inject.Env {
			if !envVarPattern.MatchString(v) {
				c.errorf(fmt.Sprintf("%s.inject.env[%d]", p, j), "use upper-case letters, digits and underscores", "invalid environment variable name %q", v)
			}
		}
		if u.Listen != "" {
			if _, _, err := net.SplitHostPort(u.Listen); err != nil {
				c.errorf(p+".listen", "use host:port, e.g. 127.0.0.1:18210", "invalid listen address %q", u.Listen)
			}
		}
		checkDur(c, p+".timeout", u.Timeout)
		checkOverride(c, p+".guardOverride", u.GuardOverride)
	}
	dbs := map[string]bool{}
	for i, d := range sp.Databases {
		p := fmt.Sprintf("$.spec.databases[%d]", i)
		checkName(c, p+".name", d.Name, true)
		if dbs[d.Name] {
			c.errorf(p+".name", "", "duplicate database %q", d.Name)
		}
		dbs[d.Name] = true
		if d.Driver != DriverPostgres {
			c.errorf(p+".driver", "only postgres is supported", "unsupported driver %q", d.Driver)
		}
		if d.DSN == "" {
			c.errorf(p+".dsn", "reference a secret, e.g. ${env:CALENDAR_DATABASE_URL}", "dsn is required")
		}
		if !d.Designation.valid() {
			c.errorf(p+".designation", "", "invalid designation %q", d.Designation)
		}
		checkOverride(c, p+".guardOverride", d.GuardOverride)
	}
	plugins := map[string]bool{}
	for i, pl := range sp.Plugins {
		p := fmt.Sprintf("$.spec.plugins[%d]", i)
		checkName(c, p+".name", pl.Name, true)
		if plugins[pl.Name] {
			c.errorf(p+".name", "", "duplicate plugin %q", pl.Name)
		}
		plugins[pl.Name] = true
		if len(pl.Command) == 0 || pl.Command[0] == "" {
			c.errorf(p+".command", "", "command is required")
		}
		checkEnvNames(c, p+".inheritEnv", pl.InheritEnv)
		checkDur(c, p+".startTimeout", pl.StartTimeout)
	}
	t := sp.Target
	if n := countSet(t.HTTP != nil, t.Subprocess != nil, t.Plugin != nil); n != 1 {
		c.errorf("$.spec.target", "set exactly one of http, subprocess, plugin", "target must declare exactly one adapter, found %d", n)
	}
	if t.HTTP != nil {
		checkBaseURL(c, "$.spec.target.http.url", t.HTTP.URL)
		checkDur(c, "$.spec.target.http.timeout", t.HTTP.Timeout)
	}
	if t.Subprocess != nil {
		if len(t.Subprocess.Command) == 0 || t.Subprocess.Command[0] == "" {
			c.errorf("$.spec.target.subprocess.command", "", "command is required")
		}
		checkEnvNames(c, "$.spec.target.subprocess.inheritEnv", t.Subprocess.InheritEnv)
	}
	if t.Plugin != nil && !plugins[t.Plugin.Plugin] {
		c.errorf("$.spec.target.plugin.plugin", "declare it under spec.plugins", "plugin %q is not declared", t.Plugin.Plugin)
	}
	if sp.Proxy.Attribution != AttributionListener && sp.Proxy.Attribution != AttributionHeader {
		c.errorf("$.spec.proxy.attribution", "use listener or header", "invalid attribution %q", sp.Proxy.Attribution)
	}
	if sp.Proxy.MaxBodyBytes < 0 {
		c.errorf("$.spec.proxy.maxBodyBytes", "", "maxBodyBytes must not be negative")
	}
	for i, pat := range sp.Redaction.Patterns {
		p := fmt.Sprintf("$.spec.redaction.patterns[%d]", i)
		checkName(c, p+".name", pat.Name, true)
		if _, err := regexp.Compile(pat.Regex); err != nil {
			c.errorf(p+".regex", "", "invalid regular expression: %v", err)
		}
	}
	if sp.Limits.MaxConcurrentTrials < 0 {
		c.errorf("$.spec.limits.maxConcurrentTrials", "", "must not be negative")
	}
	if in := sp.Telemetry.Ingest; in != nil && in.Listen != "" {
		if _, _, err := net.SplitHostPort(in.Listen); err != nil {
			c.errorf("$.spec.telemetry.ingest.listen", "use host:port", "invalid listen address %q", in.Listen)
		}
	}
	for k := range sp.Vars {
		if !identPattern.MatchString(k) {
			c.errorf("$.spec.vars."+k, "", "invalid variable name %q", k)
		}
	}
	return c.ds
}

// Validate performs structural validation of a defaulted project.
func (p *Project) Validate() Diagnostics {
	c := &collector{src: p.Source}
	checkName(c, "$.metadata.name", p.Metadata.Name, true)
	st := p.Spec.Statistics
	if st.Confidence <= 0 || st.Confidence >= 1 {
		c.errorf("$.spec.statistics.confidence", "", "confidence must be in (0, 1)")
	}
	if st.Interval != IntervalWilson && st.Interval != IntervalClopperPearson {
		c.errorf("$.spec.statistics.interval", "use wilson or clopper-pearson", "invalid interval %q", st.Interval)
	}
	if st.Compare.Test != CompareBarnard && st.Compare.Test != CompareFisher {
		c.errorf("$.spec.statistics.compare.test", "use barnard or fisher", "invalid test %q", st.Compare.Test)
	}
	if st.Compare.FDR <= 0 || st.Compare.FDR >= 1 {
		c.errorf("$.spec.statistics.compare.fdr", "", "fdr must be in (0, 1)")
	}
	if st.Compare.Alpha <= 0 || st.Compare.Alpha >= 1 {
		c.errorf("$.spec.statistics.compare.alpha", "", "alpha must be in (0, 1)")
	}
	for i, k := range st.PassK {
		if k < 1 {
			c.errorf(fmt.Sprintf("$.spec.statistics.passK[%d]", i), "", "k must be at least 1")
		}
	}
	for i, f := range p.Spec.Reports.Formats {
		if f != ReportJSON && f != ReportJUnit && f != ReportMarkdown {
			c.errorf(fmt.Sprintf("$.spec.reports.formats[%d]", i), "use json, junit or markdown", "invalid report format %q", f)
		}
	}
	if co := p.Spec.Coordinator; co != nil {
		checkBaseURL(c, "$.spec.coordinator.url", co.URL)
	}
	validateTrials(c, "$.spec.defaults.trials", withTrialDefaults(p.Spec.Defaults.Trials))
	return c.ds
}

// withTrialDefaults validates project-level trial defaults as they would
// apply to a scenario that sets nothing.
func withTrialDefaults(t Trials) *Trials {
	c := t
	defaultTrials(&c, nil)
	return &c
}

func checkName(c *collector, path, name string, required bool) {
	if name == "" {
		if required {
			c.errorf(path, "", "name is required")
		}
		return
	}
	if !ids.ValidName(name) {
		c.errorf(path, ids.NameRule, "invalid name %q", name)
	}
}

func checkDur(c *collector, path string, d Duration) {
	if err := d.check(); err != nil {
		c.errorf(path, "", "%v", err)
	}
}

func checkMethod(c *collector, path, m string) {
	if !contains(httpMethods, m) {
		c.errorf(path, "use one of "+strings.Join(httpMethods, ", "), "invalid HTTP method %q", m)
	}
}

func checkPath(c *collector, path, p string) {
	if !strings.HasPrefix(p, "/") {
		c.errorf(path, "paths are relative to the upstream base URL and start with '/'", "invalid path %q", p)
	}
}

func checkPathPattern(c *collector, path, p string, required bool) {
	if p == "" {
		if required {
			c.errorf(path, "", "path is required")
		}
		return
	}
	if strings.HasPrefix(p, "~") {
		if _, err := regexp.Compile(p[1:]); err != nil {
			c.errorf(path, "", "invalid regular expression: %v", err)
		}
		return
	}
	checkPath(c, path, p)
}

func checkUpstreamRef(c *collector, path, name string, ups map[string]bool) {
	if name == "" {
		c.errorf(path, "", "upstream is required")
		return
	}
	if !ups[name] {
		c.errorf(path, "add it to spec.upstreams", "upstream %q is not listed in spec.upstreams", name)
	}
}

func checkBaseURL(c *collector, path, raw string) {
	if raw == "" {
		c.errorf(path, "", "url is required")
		return
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		c.errorf(path, "use an absolute http(s) URL, e.g. https://calendar.staging.example.com", "invalid URL %q", raw)
		return
	}
	if u.RawQuery != "" || u.Fragment != "" {
		c.errorf(path, "", "base URLs must not carry a query or fragment")
	}
}

func checkOverride(c *collector, path string, o *GuardOverride) {
	if o == nil {
		return
	}
	if o.Pattern == "" {
		c.errorf(path+".pattern", "", "pattern is required")
	}
	if strings.TrimSpace(o.Reason) == "" {
		c.errorf(path+".reason", "the reason is written to the audit log", "reason is required")
	}
}

func checkEnvNames(c *collector, path string, names []string) {
	for i, n := range names {
		if !envVarPattern.MatchString(n) {
			c.errorf(fmt.Sprintf("%s[%d]", path, i), "", "invalid environment variable name %q", n)
		}
	}
}

func countSet(bs ...bool) int {
	n := 0
	for _, b := range bs {
		if b {
			n++
		}
	}
	return n
}
