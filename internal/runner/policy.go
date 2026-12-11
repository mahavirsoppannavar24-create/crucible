package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/goccy/go-yaml"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

// WorkerPolicy bounds what a distributed task may do on the worker that
// executes it. It is loaded from the worker's own configuration, never from
// a bundle.
//
// Why it exists: a worker executes bundles submitted to the coordinator by
// anyone holding the client token. A bundle names the commands the worker
// starts (subprocess targets, plugins), the variables of the worker's
// environment those processes inherit, the ${env:} and ${file:} references
// the worker resolves and sends to hosts the bundle chooses, and the
// denyHosts the guard applies. Without a local policy the client token is
// therefore equivalent to shell access on every worker. With one, a task
// whose environment leaves the policy is refused (kind errs.KindGuard)
// before anything is started or resolved.
//
// Every list is an allow-list, except DenyHosts. An empty list allows
// nothing of its kind: a policy without commands accepts only HTTP targets.
type WorkerPolicy struct {
	// Commands are glob patterns (path.Match syntax: '*' does not cross
	// '/') for argv[0] of subprocess targets and plugins. A pattern with a
	// '/' matches an absolute command path; a pattern without one matches a
	// bare command name, which the worker looks up on its own PATH. A
	// relative command path ("./agent", "bin/agent") is always refused,
	// because it would be resolved against a directory the bundle chooses.
	// Allowing an interpreter (python3, uv, sh) allows any program it can
	// run; prefer a wrapper script at an absolute path.
	Commands []string `json:"commands,omitempty"`
	// InheritEnv are glob patterns for the names a subprocess target or
	// plugin may inherit from the worker's environment (inheritEnv).
	InheritEnv []string `json:"inheritEnv,omitempty"`
	// Secrets bounds the secret references the worker resolves.
	Secrets PolicySecrets `json:"secrets,omitempty"`
	// DenyHosts are host patterns refused for every upstream and database
	// on this worker, with the guard's denyHosts syntax. Unlike the
	// environment's and project's denyHosts, no guardOverride in a bundle
	// lifts them.
	DenyHosts []string `json:"denyHosts,omitempty"`
}

// PolicySecrets bounds ${env:NAME} and ${file:PATH} references.
type PolicySecrets struct {
	// Env are glob patterns for variable names.
	Env []string `json:"env,omitempty"`
	// Files are absolute directories (or files); a reference is allowed
	// when its cleaned absolute path is one of them or lies below one.
	Files []string `json:"files,omitempty"`
}

// LoadWorkerPolicy reads a policy file (YAML or JSON). Unknown fields are
// errors, so a misspelt list cannot silently allow nothing or everything.
func LoadWorkerPolicy(path string) (*WorkerPolicy, error) {
	const op = "runner.policy"
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errs.Wrap(errs.KindConfig, op, err, "read worker policy")
	}
	var p WorkerPolicy
	if err := yaml.UnmarshalWithOptions(data, &p, yaml.Strict()); err != nil {
		return nil, errs.Newf(errs.KindConfig, op, "worker policy %s: %v", path, err)
	}
	if err := p.validate(); err != nil {
		return nil, errs.Wrap(errs.KindConfig, op, err, "worker policy "+path)
	}
	return &p, nil
}

func (p *WorkerPolicy) validate() error {
	for _, set := range [][]string{p.Commands, p.InheritEnv, p.Secrets.Env} {
		for _, pat := range set {
			if _, err := filepath.Match(pat, ""); err != nil || strings.TrimSpace(pat) == "" {
				return fmt.Errorf("invalid pattern %q", pat)
			}
		}
	}
	for _, f := range p.Secrets.Files {
		if !filepath.IsAbs(f) {
			return fmt.Errorf("secrets.files entry %q is not an absolute path", f)
		}
	}
	for _, h := range p.DenyHosts {
		if strings.TrimSpace(h) == "" {
			return fmt.Errorf("empty denyHosts pattern")
		}
	}
	return nil
}

// check returns the policy violations of env, one line each, sorted.
func (p *WorkerPolicy) check(env *spec.Environment) []string {
	var out []string
	command := func(what string, argv []string) {
		if len(argv) == 0 {
			return
		}
		if why := p.commandRefusal(argv[0]); why != "" {
			out = append(out, fmt.Sprintf("%s command %q: %s", what, argv[0], why))
		}
	}
	inherit := func(what string, names []string) {
		for _, n := range names {
			if !matchAny(p.InheritEnv, n) {
				out = append(out, fmt.Sprintf("%s inherits %s, which policy inheritEnv does not allow", what, n))
			}
		}
	}
	refs := func(what string, values ...string) {
		c := &refCollector{}
		for _, v := range values {
			_, _ = secret.Expand(context.Background(), c, v)
		}
		for _, r := range c.refs {
			scheme, name, _ := strings.Cut(r, ":")
			if why := p.secretRefusal(scheme, name); why != "" {
				out = append(out, fmt.Sprintf("%s references ${%s}: %s", what, r, why))
			}
		}
	}

	t := env.Spec.Target
	if s := t.Subprocess; s != nil {
		command("target subprocess", s.Command)
		inherit("target subprocess", s.InheritEnv)
		refs("target subprocess env", mapValues(s.Env)...)
	}
	if h := t.HTTP; h != nil {
		refs("target http", append([]string{h.URL}, mapValues(h.Headers)...)...)
	}
	for _, pl := range env.Spec.Plugins {
		command("plugin "+pl.Name, pl.Command)
		inherit("plugin "+pl.Name, pl.InheritEnv)
		refs("plugin "+pl.Name+" env", mapValues(pl.Env)...)
	}
	for _, u := range env.Spec.Upstreams {
		refs("upstream "+u.Name+" headers", mapValues(u.Headers)...)
	}
	for _, d := range env.Spec.Databases {
		refs("database "+d.Name+" dsn", d.DSN)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (p *WorkerPolicy) commandRefusal(argv0 string) string {
	switch {
	case !strings.ContainsRune(argv0, '/'):
		for _, pat := range p.Commands {
			if !strings.ContainsRune(pat, '/') && matchGlob(pat, argv0) {
				return ""
			}
		}
	case filepath.IsAbs(argv0):
		clean := filepath.Clean(argv0)
		for _, pat := range p.Commands {
			if strings.ContainsRune(pat, '/') && matchGlob(pat, clean) {
				return ""
			}
		}
	default:
		return "relative command paths are resolved against a directory the bundle chooses; use an absolute path or a bare name looked up on this worker's PATH"
	}
	return "not allowed by policy commands"
}

func (p *WorkerPolicy) secretRefusal(scheme, name string) string {
	switch scheme {
	case "env":
		if matchAny(p.Secrets.Env, name) {
			return ""
		}
		return "not allowed by policy secrets.env"
	case "file":
		abs, err := filepath.Abs(name)
		if err != nil {
			return "path cannot be made absolute: " + err.Error()
		}
		for _, dir := range p.Secrets.Files {
			dir = filepath.Clean(dir)
			if abs == dir || strings.HasPrefix(abs, dir+string(filepath.Separator)) {
				return ""
			}
		}
		return "not below a policy secrets.files entry"
	}
	return "unknown secret scheme"
}

// Secrets wraps inner so that it resolves only references the policy
// allows. The task check refuses violating environments before anything
// is resolved; this keeps every other resolution path (the redactor,
// plugins started later) inside the policy as well.
func (p *WorkerPolicy) wrapSecrets(inner secret.Provider) secret.Provider {
	if inner == nil {
		return nil
	}
	return &policySecrets{p: p, inner: inner}
}

type policySecrets struct {
	p     *WorkerPolicy
	inner secret.Provider
}

func (s *policySecrets) Resolve(ctx context.Context, scheme, name string) (string, error) {
	if why := s.p.secretRefusal(scheme, name); why != "" {
		return "", errs.Newf(errs.KindGuard, "runner.policy", "secret reference ${%s:%s} refused by the worker policy: %s", scheme, name, why)
	}
	return s.inner.Resolve(ctx, scheme, name)
}

// authorizeTask refuses env when it leaves the worker policy.
func (p *WorkerPolicy) authorizeTask(env *spec.Environment) error {
	v := p.check(env)
	if len(v) == 0 {
		return nil
	}
	return errs.Newf(errs.KindGuard, "runner.policy",
		"task refused by this worker's policy: %s", strings.Join(v, "; ")).
		WithSubject("worker-policy").
		WithHint("a bundle cannot widen a worker's policy; extend the policy file on the worker if these are intended")
}

func matchAny(patterns []string, s string) bool {
	for _, p := range patterns {
		if matchGlob(p, s) {
			return true
		}
	}
	return false
}

func matchGlob(pattern, s string) bool {
	ok, err := filepath.Match(pattern, s)
	return err == nil && ok
}

func mapValues(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	return out
}
