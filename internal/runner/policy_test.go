package runner

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

type mapSecrets map[string]string

func (m mapSecrets) Resolve(_ context.Context, scheme, name string) (string, error) {
	v, ok := m[scheme+":"+name]
	if !ok {
		return "", errs.Newf(errs.KindConfig, "test", "%s:%s not set", scheme, name)
	}
	return v, nil
}

func policyEnv() *spec.Environment {
	env := &spec.Environment{Metadata: spec.Metadata{Name: "ci"}}
	env.Spec.Target.Subprocess = &spec.SubprocessTarget{
		Command:    []string{"/opt/agents/booker", "--fast"},
		InheritEnv: []string{"PATH"},
		Env:        map[string]string{"KEY": "${env:CALENDAR_KEY}"},
	}
	env.Spec.Plugins = []spec.PluginDef{{Name: "probe", Command: []string{"python3", "probe.py"}}}
	env.Spec.Upstreams = []spec.Upstream{{Name: "calendar", URL: "http://calendar.test", Headers: map[string]string{"Authorization": "Bearer ${file:/run/secrets/crucible/cal}"}}}
	env.Spec.Databases = []spec.Database{{Name: "db", DSN: "${env:CALENDAR_DSN}"}}
	return env
}

func allowAll() *WorkerPolicy {
	return &WorkerPolicy{
		Commands:   []string{"/opt/agents/*", "python3"},
		InheritEnv: []string{"PATH"},
		Secrets:    PolicySecrets{Env: []string{"CALENDAR_*"}, Files: []string{"/run/secrets/crucible"}},
	}
}

func TestWorkerPolicyAllowsWhatItLists(t *testing.T) {
	if err := allowAll().authorizeTask(policyEnv()); err != nil {
		t.Fatalf("allowed environment refused: %v", err)
	}
}

// Each change below takes the environment outside the policy; the refusal
// is a guard error naming the offending item.
func TestWorkerPolicyRefusals(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*spec.Environment)
		want string
	}{
		{"command not listed", func(e *spec.Environment) { e.Spec.Target.Subprocess.Command = []string{"/bin/sh", "-c", "id"} },
			`target subprocess command "/bin/sh": not allowed`},
		{"pattern does not cross directories", func(e *spec.Environment) {
			e.Spec.Target.Subprocess.Command = []string{"/opt/agents/x/../../../bin/sh"}
		},
			`not allowed by policy commands`},
		{"relative path", func(e *spec.Environment) { e.Spec.Target.Subprocess.Command = []string{"./booker"} },
			"relative command paths"},
		{"bare name not listed", func(e *spec.Environment) { e.Spec.Plugins[0].Command = []string{"bash"} },
			`plugin probe command "bash"`},
		{"inherited worker token", func(e *spec.Environment) {
			e.Spec.Target.Subprocess.InheritEnv = append(e.Spec.Target.Subprocess.InheritEnv, "CRUCIBLE_WORKER_TOKEN")
		}, "inherits CRUCIBLE_WORKER_TOKEN"},
		{"env secret in upstream header", func(e *spec.Environment) {
			e.Spec.Upstreams[0].Headers["X-Leak"] = "${env:CRUCIBLE_WORKER_TOKEN}"
		}, "upstream calendar headers references ${env:CRUCIBLE_WORKER_TOKEN}"},
		{"file outside the allowed directory", func(e *spec.Environment) {
			e.Spec.Upstreams[0].Headers["Authorization"] = "${file:/run/secrets/crucible-other/key}"
		}, "${file:/run/secrets/crucible-other/key}: not below"},
		{"secret in http target url", func(e *spec.Environment) {
			e.Spec.Target.Subprocess = nil
			e.Spec.Target.HTTP = &spec.HTTPTarget{URL: "http://agent.test/run?k=${env:HOME}"}
		}, "target http references ${env:HOME}"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := policyEnv()
			c.mut(env)
			err := allowAll().authorizeTask(env)
			if !errs.Is(err, errs.KindGuard) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want guard error containing %q", err, c.want)
			}
		})
	}
	// An empty policy accepts an HTTP target without secrets only.
	env := &spec.Environment{}
	env.Spec.Target.HTTP = &spec.HTTPTarget{URL: "http://agent.test/run"}
	if err := (&WorkerPolicy{}).authorizeTask(env); err != nil {
		t.Fatalf("empty policy refused a plain HTTP target: %v", err)
	}
	if err := (&WorkerPolicy{}).authorizeTask(policyEnv()); err == nil {
		t.Fatal("empty policy accepted a subprocess target")
	}
}

// The policy also wraps the worker's secret provider, so a resolution path
// that bypassed the task check would still be refused.
func TestWorkerPolicyWrapsSecrets(t *testing.T) {
	p := allowAll().wrapSecrets(mapSecrets{"env:CALENDAR_KEY": "k", "env:CRUCIBLE_WORKER_TOKEN": "t"})
	if v, err := p.Resolve(context.Background(), "env", "CALENDAR_KEY"); err != nil || v != "k" {
		t.Fatalf("allowed reference: %q %v", v, err)
	}
	if _, err := p.Resolve(context.Background(), "env", "CRUCIBLE_WORKER_TOKEN"); !errs.Is(err, errs.KindGuard) {
		t.Fatalf("refused reference: %v", err)
	}
}

func TestLoadWorkerPolicy(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		p := filepath.Join(dir, "policy.yaml")
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p, err := LoadWorkerPolicy(write("commands: [/opt/agents/*]\nsecrets:\n  env: [CALENDAR_*]\n  files: [/run/secrets]\ndenyHosts: ['*.prod.example.com']\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Commands) != 1 || len(p.Secrets.Env) != 1 || len(p.DenyHosts) != 1 {
		t.Fatalf("policy %+v", p)
	}
	for _, bad := range []string{
		"command: [/opt/agents/*]\n",         // misspelt field
		"secrets:\n  files: [run/secrets]\n", // relative directory
		"commands: ['[']\n",                  // malformed pattern
	} {
		if _, err := LoadWorkerPolicy(write(bad)); !errs.Is(err, errs.KindConfig) {
			t.Errorf("%q: err = %v, want config error", bad, err)
		}
	}
}

// ExecuteTrial refuses a task whose environment leaves the worker policy
// before the guard runs, any secret is resolved or any target is built; a
// task inside the policy runs normally.
func TestExecuteTrialEnforcesWorkerPolicy(t *testing.T) {
	h := newHarnessEnv(t, "  plugins:\n    - {name: helper, command: [/bin/sh, -c, id], env: {TOKEN: \"${env:CRUCIBLE_WORKER_TOKEN}\"}}\n")
	r := h.runner(Options{Worker: "w1", Policy: &WorkerPolicy{}})
	_, err := r.ExecuteTrial(context.Background(), h.task(h.scenario(bookScenario), 0))
	if !errs.Is(err, errs.KindGuard) || !strings.Contains(err.Error(), `plugin helper command "/bin/sh"`) ||
		!strings.Contains(err.Error(), "${env:CRUCIBLE_WORKER_TOKEN}") {
		t.Fatalf("err = %v", err)
	}
	h.mu.Lock()
	lookups, targets := len(h.lookups), len(h.targetEnvs)
	h.mu.Unlock()
	if h.log.count("guard") != 0 || lookups != 0 || targets != 0 {
		t.Fatalf("refused task reached the guard (%d), resolved %d secrets, built %d targets", h.log.count("guard"), lookups, targets)
	}

	allowed := newHarness(t)
	r = allowed.runner(Options{Worker: "w1", Policy: &WorkerPolicy{}})
	arts, err := r.ExecuteTrial(context.Background(), allowed.task(allowed.scenario(bookScenario), 0))
	if err != nil || arts.Result.Verdict != model.VerdictPass {
		t.Fatalf("task inside the policy: %v", err)
	}
}
