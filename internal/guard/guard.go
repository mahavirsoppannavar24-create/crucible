// Package guard implements the authorization guard: the check that refuses
// to interpose on, inject faults into, probe, or replay against anything that
// is not explicitly declared as a non-production system.
//
// Rules (applied to every upstream and database the environment declares,
// and to every upstream a scenario of the run requires):
//
//   - designation: the environment and each item must be development, test,
//     staging or sandbox. model-provider is accepted only for kind llm
//     upstreams (a vendor API used as a dependency, never the subject of
//     verification). production is always refused, override or not. An
//     empty item designation inherits the environment's.
//   - host: a DNS label equal to prod, production, prd or live, or starting
//     with "prod-" or ending with "-prod", and any host matching a denyHosts
//     glob from the project or environment, is refused unless the item
//     carries a guardOverride whose pattern matches the host and whose
//     reason is non-empty. IP literals skip the label heuristic (labels of
//     an address carry no meaning) but are still checked against denyHosts.
//     Database hosts are the hosts the PostgreSQL driver would contact,
//     resolved by the driver's own parser (including PGHOST and service
//     files); a DSN that parser rejects is refused (dsn-unparsable).
//   - declaration: every upstream a scenario requires must be declared by
//     the environment; undeclared traffic is not interposed, so allowing it
//     would mean injecting faults "around" an unknown system.
//   - binds: a proxy bind or fixed listen address that is not loopback is
//     allowed but audited, since it exposes captured traffic beyond this host.
//
// Every decision, allow or refuse, is written to the audit sink before
// Authorize returns. Authorization fails closed: if the audit sink cannot
// record a decision, Authorize refuses the run.
package guard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Options configure a guard.
type Options struct {
	// Now returns the audit timestamp (default time.Now).
	Now func() time.Time
	// Secrets resolves secret references inside database DSNs so the
	// database host can be checked. When nil, a DSN that is entirely a
	// secret reference cannot be inspected: its host check is skipped and the
	// audit record says so. Resolved DSNs are never written anywhere.
	Secrets secret.Provider
	// LocalDenyHosts are host patterns from the configuration of the
	// process that runs the guard (a worker's policy), not from the
	// documents being authorized. They apply to every upstream and
	// database, and no guardOverride lifts them: a bundle cannot exempt
	// itself from the policy of the machine that executes it.
	LocalDenyHosts []string
}

// Audit actions.
const (
	ActionInterpose = "interpose"
	ActionProbe     = "probe"
	ActionReplay    = "replay"
)

// Rule identifiers used in refusals and audit details.
const (
	RuleDesignationProduction = "designation-production"
	RuleDesignationMissing    = "designation-missing"
	RuleDesignationInvalid    = "designation-invalid"
	RuleModelProviderKind     = "model-provider-requires-llm"
	RuleHostLabel             = "host-label"
	RuleDenyHost              = "deny-host"
	RuleLocalDenyHost         = "local-deny-host"
	RuleOverrideNoReason      = "override-without-reason"
	RuleInvalidURL            = "invalid-url"
	RuleUndeclaredUpstream    = "undeclared-upstream"
	RuleDSNUnresolved         = "dsn-unresolved"
	RuleDSNUnparsable         = "dsn-unparsable"
	RuleNonLoopbackBind       = "non-loopback-bind"
)

// Refusal is one refused item.
type Refusal struct {
	Subject string `json:"subject"`
	Rule    string `json:"rule"`
	Reason  string `json:"reason"`
	Remedy  string `json:"remedy"`
}

// Refusals is the cause attached to the KindGuard error returned by
// Authorize; errors.As retrieves it for structured reporting.
type Refusals struct {
	Items []Refusal
}

func (r *Refusals) Error() string {
	var b strings.Builder
	for i, it := range r.Items {
		if i > 0 {
			b.WriteString("; ")
		}
		fmt.Fprintf(&b, "%s: %s [rule %s] (remedy: %s)", it.Subject, it.Reason, it.Rule, it.Remedy)
	}
	return b.String()
}

type guard struct {
	audit core.AuditSink
	opts  Options
}

// New returns the production guard.
func New(audit core.AuditSink, opts Options) core.Guard {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	return &guard{audit: audit, opts: opts}
}

// check is one decision before auditing.
type check struct {
	action  string
	subject string
	refusal *Refusal
	reason  string
	detail  map[string]any
}

// Authorize implements core.Guard.
func (g *guard) Authorize(ctx context.Context, req core.GuardRequest) error {
	if req.Env == nil {
		return errs.New(errs.KindInternal, "guard.authorize", "no environment to authorize")
	}
	if g.audit == nil {
		return errs.New(errs.KindInternal, "guard.authorize", "no audit sink configured; refusing to authorize without an audit trail")
	}
	env := req.Env
	replay := req.Mode == model.ModeReplay
	act := func(live string) string {
		if replay {
			return ActionReplay
		}
		return live
	}
	deny := denyPatterns(req, g.opts.LocalDenyHosts)
	var checks []check

	envDesig := env.Spec.Designation
	{
		c := check{action: act(ActionInterpose), subject: "environment:" + env.Metadata.Name,
			detail: map[string]any{"designation": string(envDesig)}}
		switch {
		case envDesig == "":
			c.refusal = &Refusal{Rule: RuleDesignationMissing, Reason: "the environment declares no designation",
				Remedy: "set spec.designation to development, test, staging or sandbox"}
		case envDesig == spec.DesignationProduction:
			c.refusal = &Refusal{Rule: RuleDesignationProduction, Reason: "the environment is designated production",
				Remedy: "run against a non-production environment; production can never be interposed"}
		case !allowedDesignation(envDesig):
			c.refusal = &Refusal{Rule: RuleDesignationInvalid, Reason: fmt.Sprintf("environment designation %q is not permitted", envDesig),
				Remedy: "use development, test, staging or sandbox"}
		}
		checks = append(checks, c)
	}

	for i := range env.Spec.Upstreams {
		checks = append(checks, g.upstream(&env.Spec.Upstreams[i], envDesig, deny, act(ActionInterpose)))
	}
	for i := range env.Spec.Databases {
		checks = append(checks, g.database(ctx, &env.Spec.Databases[i], envDesig, deny, act(ActionProbe), replay))
	}

	// Upstreams required by scenarios but not declared.
	declared := map[string]bool{}
	for _, u := range env.Spec.Upstreams {
		declared[u.Name] = true
	}
	missing := map[string][]string{}
	for _, s := range req.Scenarios {
		if s == nil {
			continue
		}
		for _, u := range s.Spec.Upstreams {
			if !declared[u] {
				missing[u] = append(missing[u], s.Metadata.Name)
			}
		}
	}
	for _, u := range sortedKeys(missing) {
		checks = append(checks, check{
			action: act(ActionInterpose), subject: "upstream:" + u,
			detail: map[string]any{"scenarios": missing[u]},
			refusal: &Refusal{Rule: RuleUndeclaredUpstream,
				Reason: fmt.Sprintf("scenario(s) %s require upstream %q, which the environment does not declare", strings.Join(missing[u], ", "), u),
				Remedy: "declare the upstream under spec.upstreams of the environment with a non-production designation"},
		})
	}

	// Non-loopback listeners are allowed but audited.
	if !replay {
		bind := env.Spec.Proxy.Bind
		if bind == "" {
			bind = spec.DefaultProxyBind
		}
		if !isLoopbackHost(bind) {
			checks = append(checks, check{action: ActionInterpose, subject: "proxy-bind:" + bind,
				reason: "proxy listeners bind a non-loopback address; captured traffic is reachable from other hosts",
				detail: map[string]any{"rule": RuleNonLoopbackBind}})
		}
		for _, u := range env.Spec.Upstreams {
			if u.Listen == "" {
				continue
			}
			host, _, err := net.SplitHostPort(u.Listen)
			if err != nil || !isLoopbackHost(host) {
				checks = append(checks, check{action: ActionInterpose, subject: "proxy-listen:" + u.Name + " " + u.Listen,
					reason: "upstream proxy listens on a non-loopback address; captured traffic is reachable from other hosts",
					detail: map[string]any{"rule": RuleNonLoopbackBind}})
			}
		}
	}

	var refused []Refusal
	now := g.opts.Now().UTC()
	for _, c := range checks {
		rec := model.AuditRecord{
			At: now, Run: req.Run, Actor: req.Actor, Action: c.action, Subject: c.subject,
			Environment: env.Metadata.Name, Decision: model.AuditAllow, Reason: c.reason, Detail: c.detail,
		}
		if c.refusal != nil {
			c.refusal.Subject = c.subject
			rec.Decision = model.AuditRefuse
			rec.Reason = c.refusal.Reason
			d := map[string]any{"rule": c.refusal.Rule, "remedy": c.refusal.Remedy}
			for k, v := range c.detail {
				d[k] = v
			}
			rec.Detail = d
			refused = append(refused, *c.refusal)
		}
		if err := g.audit.Audit(ctx, rec); err != nil {
			return errs.Wrap(errs.KindStore, "guard.audit", err,
				"cannot record an authorization decision; refusing to proceed without an audit trail")
		}
	}
	if len(refused) == 0 {
		return nil
	}
	return &errs.Error{
		Kind:    errs.KindGuard,
		Op:      "guard.authorize",
		Subject: "environment " + env.Metadata.Name,
		Msg:     fmt.Sprintf("refused %d of %d item(s)", len(refused), len(checks)),
		Hint:    "fault injection and interposition are permitted only against explicitly declared non-production systems; see each item's remedy",
		Err:     &Refusals{Items: refused},
	}
}

func allowedDesignation(d spec.Designation) bool {
	switch d {
	case spec.DesignationDevelopment, spec.DesignationTest, spec.DesignationStaging, spec.DesignationSandbox:
		return true
	}
	return false
}

// designationRefusal applies the designation rule to one item.
func designationRefusal(d spec.Designation, llm bool) *Refusal {
	switch {
	case d == spec.DesignationProduction:
		return &Refusal{Rule: RuleDesignationProduction, Reason: "designated production",
			Remedy: "point the item at a development, test, staging or sandbox system; production is never interposed"}
	case d == spec.DesignationModelProvider && !llm:
		return &Refusal{Rule: RuleModelProviderKind, Reason: "designation model-provider is only valid for kind llm upstreams",
			Remedy: "set kind: llm for a model provider, or give a business API a non-production designation"}
	case d == spec.DesignationModelProvider:
		return nil
	case d == "":
		return &Refusal{Rule: RuleDesignationMissing, Reason: "no designation (and the environment declares none)",
			Remedy: "set a designation on the item or on the environment"}
	case !allowedDesignation(d):
		return &Refusal{Rule: RuleDesignationInvalid, Reason: fmt.Sprintf("designation %q is not permitted", d),
			Remedy: "use development, test, staging or sandbox"}
	}
	return nil
}

func (g *guard) upstream(u *spec.Upstream, envDesig spec.Designation, deny []denyPattern, action string) check {
	desig := u.Designation
	if desig == "" {
		desig = envDesig
	}
	c := check{action: action, subject: "upstream:" + u.Name + " " + safeURL(u.URL),
		detail: map[string]any{"designation": string(desig), "kind": string(kindOr(u.Kind))}}
	if r := designationRefusal(desig, kindOr(u.Kind) == spec.UpstreamLLM); r != nil {
		c.refusal = r
		return c
	}
	host, err := upstreamHost(u.URL)
	if err != nil {
		c.refusal = &Refusal{Rule: RuleInvalidURL, Reason: err.Error(), Remedy: "use scheme://host[:port][/base-path] with http or https"}
		return c
	}
	c.detail["host"] = host
	c.refusal, c.reason = hostDecision(host, deny, u.GuardOverride, c.detail)
	return c
}

func (g *guard) database(ctx context.Context, d *spec.Database, envDesig spec.Designation, deny []denyPattern, action string, replay bool) check {
	desig := d.Designation
	if desig == "" {
		desig = envDesig
	}
	c := check{action: action, subject: "database:" + d.Name,
		detail: map[string]any{"designation": string(desig), "driver": d.Driver}}
	if r := designationRefusal(desig, false); r != nil {
		c.refusal = r
		return c
	}
	dsn := d.DSN
	if secret.HasRef(dsn) {
		if replay {
			// Replay never connects to the database, so its secret is not
			// read just to check a host nothing will contact; the
			// designation check above still applies.
			c.detail["hostCheck"] = "skipped in replay: nothing is contacted, and the DSN's secrets are not read"
			return c
		}
		if g.opts.Secrets == nil {
			c.detail["hostCheck"] = "skipped: the DSN references secrets and the guard has no secret provider"
			return c
		}
		v, err := secret.Expand(ctx, g.opts.Secrets, dsn)
		if err != nil {
			c.refusal = &Refusal{Rule: RuleDSNUnresolved, Reason: "the DSN cannot be resolved, so its host cannot be checked: " + err.Error(),
				Remedy: "set the referenced variable or file before running"}
			return c
		}
		dsn = v
	}
	hosts, err := dsnHosts(dsn)
	if err != nil {
		if replay {
			c.detail["hostCheck"] = "skipped in replay: " + err.Error()
			return c
		}
		c.refusal = &Refusal{Rule: RuleDSNUnparsable,
			Reason: "the DSN cannot be parsed by the PostgreSQL driver on this machine, so the host it would reach is unknown: " + err.Error(),
			Remedy: "fix the DSN; a service file, CA file or certificate it names must be readable where the run is authorized"}
		return c
	}
	c.subject = "database:" + d.Name + " " + strings.Join(hosts, ",")
	c.detail["hosts"] = hosts
	var reasons []string
	for _, h := range hosts {
		ref, reason := hostDecision(h, deny, d.GuardOverride, c.detail)
		if ref != nil {
			c.refusal = ref
			return c
		}
		if reason != "" {
			reasons = append(reasons, reason)
		}
	}
	c.reason = strings.Join(reasons, "; ")
	return c
}

func kindOr(k spec.UpstreamKind) spec.UpstreamKind {
	if k == "" {
		return spec.UpstreamHTTP
	}
	return k
}

// hostDecision applies the label heuristic and denylist to host. An
// override with a matching pattern and a reason converts a refusal into an
// audited allow.
func hostDecision(host string, deny []denyPattern, ov *spec.GuardOverride, detail map[string]any) (*Refusal, string) {
	for _, p := range deny {
		if p.local && p.match(host) {
			detail["matched"] = RuleLocalDenyHost
			return &Refusal{Rule: RuleLocalDenyHost,
				Reason: fmt.Sprintf("host %s matches denyHosts pattern %q of this process's local policy, which no guardOverride lifts", host, p.pattern),
				Remedy: "point the item at a host the local policy allows, or change the policy on this machine"}, ""
		}
	}
	var rule, why string
	if net.ParseIP(host) == nil && !strings.HasPrefix(host, "/") {
		if lbl, ok := productionLabel(host); ok {
			rule, why = RuleHostLabel, fmt.Sprintf("host %s has the production-like label %q", host, lbl)
		}
	}
	if rule == "" {
		for _, p := range deny {
			if !p.local && p.match(host) {
				rule, why = RuleDenyHost, fmt.Sprintf("host %s matches denyHosts pattern %q from the %s", host, p.pattern, p.source)
				break
			}
		}
	}
	if rule == "" {
		return nil, ""
	}
	detail["matched"] = rule
	if ov == nil || strings.TrimSpace(ov.Pattern) == "" {
		return &Refusal{Rule: rule, Reason: why,
			Remedy: "if this host is not production, add guardOverride {pattern, reason} to the item; otherwise point it at a test system"}, ""
	}
	if !globMatch(strings.ToLower(strings.TrimSpace(ov.Pattern)), host) {
		return &Refusal{Rule: rule, Reason: why + fmt.Sprintf("; guardOverride pattern %q does not match the host", ov.Pattern),
			Remedy: "make the guardOverride pattern match the host exactly"}, ""
	}
	if strings.TrimSpace(ov.Reason) == "" {
		return &Refusal{Rule: RuleOverrideNoReason, Reason: why + "; the guardOverride gives no reason",
			Remedy: "state in guardOverride.reason why this host is not production (it is written to the audit log)"}, ""
	}
	detail["override"] = map[string]any{"pattern": ov.Pattern, "reason": ov.Reason}
	return nil, fmt.Sprintf("%s; allowed by guardOverride: %s", why, strings.TrimSpace(ov.Reason))
}

// productionLabel reports the first DNS label that looks like production.
func productionLabel(host string) (string, bool) {
	for _, l := range strings.Split(host, ".") {
		switch {
		case l == "prod" || l == "production" || l == "prd" || l == "live":
			return l, true
		case strings.HasPrefix(l, "prod-") || strings.HasSuffix(l, "-prod"):
			return l, true
		}
	}
	return "", false
}

type denyPattern struct {
	pattern string
	source  string
	// local patterns come from the guard's own configuration and cannot be
	// overridden by the documents being authorized.
	local bool
}

// match: '*' matches any run of characters including dots (a denylist errs
// towards refusing, so "*.example.com" also covers "a.b.example.com"), '?'
// one character, '[' is literal; comparison is case-insensitive (patterns
// and hosts are lower-cased) and hosts are compared without ports and
// without IPv6 brackets.
func (p denyPattern) match(host string) bool { return globMatch(p.pattern, host) }

func globMatch(pattern, host string) bool {
	// path.Match stops '*' at '/', which only occurs in socket paths; map it
	// away so '*' spans everything.
	const sep = "\x00"
	pat := strings.ReplaceAll(strings.ReplaceAll(pattern, "[", "\\["), "/", sep)
	ok, err := path.Match(pat, strings.ReplaceAll(host, "/", sep))
	return err == nil && ok
}

func denyPatterns(req core.GuardRequest, local []string) []denyPattern {
	var out []denyPattern
	for _, p := range local {
		if p = strings.ToLower(strings.TrimSpace(p)); p != "" {
			out = append(out, denyPattern{pattern: p, source: "local policy", local: true})
		}
	}
	if req.Project != nil {
		for _, p := range req.Project.Spec.Guard.DenyHosts {
			if p = strings.ToLower(strings.TrimSpace(p)); p != "" {
				out = append(out, denyPattern{pattern: p, source: "project"})
			}
		}
	}
	for _, p := range req.Env.Spec.Guard.DenyHosts {
		if p = strings.ToLower(strings.TrimSpace(p)); p != "" {
			out = append(out, denyPattern{pattern: p, source: "environment"})
		}
	}
	return out
}

// upstreamHost returns the normalized host of an upstream URL: lower case,
// no port, no IPv6 brackets, no trailing dot.
func upstreamHost(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid URL: %v", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	h := normalizeHost(u.Hostname())
	if h == "" {
		return "", fmt.Errorf("URL %s has no host", safeURL(raw))
	}
	return h, nil
}

func normalizeHost(h string) string {
	h = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(h)), ".")
	h = strings.TrimPrefix(strings.TrimSuffix(h, "]"), "[")
	if i := strings.IndexByte(h, '%'); i >= 0 && strings.Contains(h, ":") {
		h = h[:i] // IPv6 zone
	}
	return h
}

// dsnHosts returns every host a PostgreSQL connection string would make the
// driver contact, in the driver's order. Unix socket directories are
// returned as paths.
//
// The DSN is parsed by pgconn.ParseConfig, the parser the systems package
// connects with, because any second parser disagrees with it somewhere and
// every disagreement is a way past the guard: libpq rules allow whitespace
// around '=', quoted and escaped values, a host taken from PGHOST or from a
// service file (service=, PGSERVICE, PGSERVICEFILE) when the string names
// none, and a URL query host= that replaces the authority's hosts. The
// parse runs in this process's environment, which is the environment the
// driver connects from: the CLI for local runs, and each worker, which
// re-authorizes every task, in distributed runs. A DSN the parser rejects is
// an error, never "no host" (that is what let unparsed hosts through as
// localhost).
func dsnHosts(dsn string) ([]string, error) {
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New(dsnParseProblem(err))
	}
	raw := []string{cfg.Host}
	for _, fb := range cfg.Fallbacks {
		raw = append(raw, fb.Host)
	}
	// pgx does not connect by hostaddr (it would send it to the server as a
	// runtime parameter), but libpq does; checking it as well can only refuse
	// more, never less.
	if v := cfg.RuntimeParams["hostaddr"]; v != "" {
		raw = append(raw, strings.Split(v, ",")...)
	}
	seen := map[string]bool{}
	var out []string
	for _, h := range raw {
		h = normalizeHost(h)
		if h == "" || seen[h] {
			continue
		}
		seen[h] = true
		out = append(out, h)
	}
	if len(out) == 0 {
		// ParseConfig always yields a host (it falls back to the default
		// socket directory or localhost itself); refuse rather than guess if
		// a future version does not.
		return nil, errors.New("the driver resolved no host")
	}
	return out, nil
}

// dsnParseProblem describes a ParseConfig failure without quoting the
// connection string, which may carry a password. Syntax errors from the URL
// and keyword/value parsers quote the offending text, so only their category
// is kept; other causes (unreadable service file, CA file, invalid port) are
// file paths or fixed text and are kept whole.
func dsnParseProblem(err error) string {
	s := err.Error()
	for _, category := range []string{"failed to parse as URL", "failed to parse as keyword/value"} {
		if strings.Contains(s, category) {
			return category
		}
	}
	var pe *pgconn.ParseConfigError
	if errors.As(err, &pe) {
		if i := strings.LastIndex(s, "`: "); i >= 0 {
			return s[i+3:]
		}
		return "invalid connection string"
	}
	return s
}

func isLoopbackHost(h string) bool {
	h = normalizeHost(h)
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

// safeURL renders a URL for audit subjects without credentials.
func safeURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(unparsable URL)"
	}
	if u.User != nil {
		u.User = url.User("REDACTED")
	}
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
