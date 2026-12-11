package runner

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

// Audit action and binding names of the replay trust decision.
const (
	AuditActionReplayTarget = "replay-target"
	BindingLocal            = "local-environment"
	BindingRecorded         = "recorded"
)

// Trust model of replay. A run directory is self-contained and is meant to
// be copied: attached to a bug report, downloaded as a CI artifact. Its
// bundle is therefore untrusted input, and the parts of it that execute
// (the target: a command line, or a URL that receives resolved headers;
// the plugins; the variables the agent receives) or that read this
// machine's environment and files (secret references) must not be taken
// from it silently. A replay either binds them from a local environment
// file the operator chose (ReplayPlan.Environment), or runs the recorded
// ones after an explicit opt-in (ReplayPlan.TrustRecorded). Without either
// it is refused before anything runs, with the recorded commands and secret
// references in the error, and the decision is audited.
//
// Everything else comes from the recording, because it determines what the
// agent is answered and how the trial is judged: upstream declarations
// (names, base paths, designations), scenarios, redaction rules, variables.

// replayBinding is the environment a replay executes and the secret
// references its redactor may resolve.
type replayBinding struct {
	env *spec.Environment
	// redactRefs, when non-nil, is the set of references ("scheme:name")
	// the redactor may resolve; references outside it are not resolved.
	redactRefs map[string]bool
}

// bindReplay decides what a replay executes (see the trust model above)
// and audits the decision under the replay run id.
func (r *Runner) bindReplay(ctx context.Context, plan ReplayPlan, recorded *spec.Environment, scenarios []*spec.Scenario, run ids.RunID) (*replayBinding, error) {
	const op = "runner.replay"
	rec := model.AuditRecord{
		At: r.clock.Now().UTC(), Run: run, Actor: plan.Actor, Action: AuditActionReplayTarget,
		Subject: "target", Environment: recorded.Metadata.Name,
	}
	recordedLines := describeExecutables(recorded, scenarios)
	switch {
	case plan.Environment != nil && plan.TrustRecorded:
		return nil, errs.New(errs.KindUsage, op, "a replay binds its target either from a local environment or from the recording, not both")

	case plan.Environment != nil:
		env, err := bindLocalEnvironment(recorded, plan.Environment, scenarios)
		if err != nil {
			return nil, err
		}
		localLines := describeExecutables(env, scenarios)
		rec.Decision, rec.Reason = model.AuditAllow, "target, plugins and injected variables bound from local environment "+plan.Environment.Metadata.Name
		rec.Detail = map[string]any{"binding": BindingLocal, "localEnvironment": plan.Environment.Metadata.Name,
			"recorded": recordedLines, "local": localLines}
		if err := audit(ctx, plan.Store, rec); err != nil {
			return nil, err
		}
		if !slices.Equal(recordedLines, localLines) {
			r.log.Warn("replay: the local environment executes something other than the recording",
				"local_environment", plan.Environment.Metadata.Name, "recorded", recordedLines, "local", localLines)
		}
		return &replayBinding{env: env, redactRefs: executableRefs(env)}, nil

	case plan.TrustRecorded:
		rec.Decision, rec.Reason = model.AuditAllow, "operator trusted the target and plugins recorded in the bundle"
		rec.Detail = map[string]any{"binding": BindingRecorded, "recorded": recordedLines}
		if err := audit(ctx, plan.Store, rec); err != nil {
			return nil, err
		}
		r.log.Warn("replay runs the target and plugins recorded in the bundle", "recorded", recordedLines)
		return &replayBinding{env: recorded}, nil
	}

	rec.Decision = model.AuditRefuse
	rec.Reason = "the recorded target and plugins are not trusted and no local environment was given"
	rec.Detail = map[string]any{"recorded": recordedLines,
		"remedy": "bind the target from a local environment file, or trust the recorded one explicitly"}
	if err := audit(ctx, plan.Store, rec); err != nil {
		return nil, err
	}
	return nil, errs.Newf(errs.KindGuard, op,
		"replaying run %s would run what its bundle declares, with this machine's environment, files and credentials: %s",
		plan.RunID, strings.Join(recordedLines, "; ")).
		WithSubject("target").
		WithHint("a run directory can come from anyone. Bind the target and plugins from a local environment file " +
			"(crucible replay --env NAME), or review the commands and secret references above and pass --trust-recorded-target")
}

func audit(ctx context.Context, st store.Store, rec model.AuditRecord) error {
	if err := st.Audit(ctx, rec); err != nil {
		return errs.Wrap(errs.KindStore, "runner.replay", err,
			"cannot record the replay trust decision; refusing to proceed without an audit trail")
	}
	return nil
}

// bindLocalEnvironment returns a copy of the recorded environment whose
// target, plugins and upstream inject.env names come from local. Every
// upstream the scenarios use must be declared by local, since that is where
// the agent's base-URL variables come from.
func bindLocalEnvironment(recorded, local *spec.Environment, scenarios []*spec.Scenario) (*spec.Environment, error) {
	for _, sc := range scenarios {
		for _, name := range sc.Spec.Upstreams {
			if _, ok := local.Upstream(name); !ok {
				return nil, errs.Newf(errs.KindInvalidSpec, "runner.replay",
					"local environment %s does not declare upstream %q, which scenario %s uses", local.Metadata.Name, name, sc.Metadata.Name).
					WithHint("a replay takes the variables that carry upstream base URLs (inject.env) from the local environment; declare the upstream there")
			}
		}
	}
	env := *recorded
	env.Spec.Target = local.Spec.Target
	env.Spec.Plugins = slices.Clone(local.Spec.Plugins)
	env.Spec.Upstreams = slices.Clone(recorded.Spec.Upstreams)
	for i := range env.Spec.Upstreams {
		u := &env.Spec.Upstreams[i]
		u.Inject = spec.Inject{}
		if lu, ok := local.Upstream(u.Name); ok {
			u.Inject.Env = slices.Clone(lu.Inject.Env)
		}
	}
	return &env, nil
}

// describeExecutables lists, one line per item, what a replay with env
// would execute and which secret references it would resolve. The lines
// are deterministic so a recorded and a local binding can be compared.
func describeExecutables(env *spec.Environment, scenarios []*spec.Scenario) []string {
	var out []string
	switch t := env.Spec.Target; {
	case t.Subprocess != nil:
		out = append(out, fmt.Sprintf("target subprocess: command %q, dir %q, inherits %q, secret references %q",
			t.Subprocess.Command, t.Subprocess.Dir, t.Subprocess.InheritEnv, secretRefs(t.Subprocess.Env)))
	case t.HTTP != nil:
		out = append(out, fmt.Sprintf("target http: POST %s, secret references in headers %q", t.HTTP.URL, secretRefs(t.HTTP.Headers)))
	case t.Plugin != nil:
		out = append(out, fmt.Sprintf("target plugin %q", t.Plugin.Plugin))
	default:
		out = append(out, "target: none declared")
	}
	for _, p := range env.Spec.Plugins {
		out = append(out, fmt.Sprintf("plugin %s: command %q, dir %q, inherits %q, secret references %q",
			p.Name, p.Command, p.Dir, p.InheritEnv, secretRefs(p.Env)))
	}
	used := map[string]bool{}
	for _, sc := range scenarios {
		for _, u := range sc.Spec.Upstreams {
			used[u] = true
		}
	}
	for _, name := range sortedKeys(used) {
		if u, ok := env.Upstream(name); ok && len(u.Inject.Env) > 0 {
			out = append(out, fmt.Sprintf("upstream %s: base URL injected as %q", name, u.Inject.Env))
		}
	}
	return out
}

// executableRefs is the set of secret references of env's target and
// plugins ("scheme:name").
func executableRefs(env *spec.Environment) map[string]bool {
	var maps []map[string]string
	if t := env.Spec.Target.Subprocess; t != nil {
		maps = append(maps, t.Env)
	}
	if t := env.Spec.Target.HTTP; t != nil {
		maps = append(maps, t.Headers)
	}
	for _, p := range env.Spec.Plugins {
		maps = append(maps, p.Env)
	}
	out := map[string]bool{}
	for _, m := range maps {
		c := &refCollector{}
		for _, v := range m {
			_, _ = secret.Expand(context.Background(), c, v)
		}
		for _, r := range c.refs {
			out[r] = true
		}
	}
	return out
}

// secretRefs lists the distinct secret references in the values of m as
// "${scheme:name}", sorted.
func secretRefs(m map[string]string) []string {
	c := &refCollector{}
	for _, v := range m {
		_, _ = secret.Expand(context.Background(), c, v)
	}
	seen := map[string]bool{}
	out := []string{}
	for _, r := range c.refs {
		if !seen[r] {
			seen[r] = true
			out = append(out, "${"+r+"}")
		}
	}
	sort.Strings(out)
	return out
}

// refCollector is a secret.Provider that resolves nothing and records the
// references it is asked for, so references are found with the secret
// package's own syntax.
type refCollector struct{ refs []string }

func (c *refCollector) Resolve(_ context.Context, scheme, name string) (string, error) {
	c.refs = append(c.refs, scheme+":"+name)
	return "", nil
}

// allowedSecrets resolves only the references in allowed and records the
// others without reading them. It keeps a replay's redactor from reading
// environment variables and files named by an untrusted bundle.
type allowedSecrets struct {
	p       secret.Provider
	allowed map[string]bool
	skipped []string
}

func (a *allowedSecrets) Resolve(ctx context.Context, scheme, name string) (string, error) {
	if !a.allowed[scheme+":"+name] {
		a.skipped = append(a.skipped, scheme+":"+name)
		return "", nil
	}
	return a.p.Resolve(ctx, scheme, name)
}
