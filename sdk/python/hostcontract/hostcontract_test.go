package hostcontract

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/target"
	"github.com/crucible-verify/crucible/internal/testkit"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// requireUVEnv makes a missing uv a failure instead of a skip; CI sets it so
// that the contract cannot silently stop being checked.
const requireUVEnv = "CRUCIBLE_TEST_REQUIRE_UV"

// sdkPython returns the argv prefix that runs Python inside the SDK's locked
// project environment, after making sure that environment exists, so that
// syncing it does not count against the plugin start timeout.
func sdkPython(t *testing.T) []string {
	t.Helper()
	uv, err := exec.LookPath("uv")
	if err != nil {
		if os.Getenv(requireUVEnv) != "" {
			t.Fatalf("uv is not on PATH and %s is set", requireUVEnv)
		}
		t.Skip("uv is not on PATH; the Python SDK contract tests need it (set " + requireUVEnv + " to make this a failure)")
	}
	project, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	argv := []string{uv, "run", "--locked", "--quiet", "--project", project, "python"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	pre := exec.CommandContext(ctx, argv[0], append(argv[1:], "-c", "import crucible_sdk.plugin")...)
	if out, err := pre.CombinedOutput(); err != nil {
		t.Fatalf("preparing the SDK environment: %v\n%s", err, out)
	}
	return argv
}

type sink struct {
	mu     sync.Mutex
	claims []model.Claim
}

func (s *sink) Claim(_ context.Context, c model.Claim) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims = append(s.claims, c)
	return nil
}

func environment(t *testing.T, sessions int, ref string) *spec.Environment {
	t.Helper()
	script, err := filepath.Abs(filepath.Join("testdata", "contract_plugin.py"))
	if err != nil {
		t.Fatal(err)
	}
	command := append(sdkPython(t), script, fmt.Sprint(sessions), ref)
	return &spec.Environment{Spec: spec.EnvironmentSpec{
		Designation: spec.DesignationTest,
		Plugins: []spec.PluginDef{{
			Name:    "agent",
			Command: command,
			// uv locates its cache and managed interpreters through these.
			InheritEnv:   []string{"PATH", "HOME", "UV_CACHE_DIR", "UV_PYTHON_INSTALL_DIR", "XDG_CACHE_HOME", "XDG_DATA_HOME"},
			StartTimeout: "60s",
		}},
		Target: spec.Target{Plugin: &spec.PluginCall{
			Plugin: "agent",
			// Templated per trial, so each trial's sessions must see their
			// own trial's expansion.
			Config: map[string]any{"endpoint": "http://agent.test/${trial.index}"},
		}},
	}}
}

func trialEnv(env *spec.Environment, host core.PluginHost, index int) *core.TrialEnv {
	j := testkit.NewJournal()
	return &core.TrialEnv{
		Run:      "20261210T161900Z-7f3a9c21",
		Mode:     model.ModeLive,
		Scenario: &spec.Scenario{Metadata: spec.Metadata{Name: "booking"}},
		Env:      env,
		Index:    index,
		Attempt:  1,
		Seed:     7,
		Vars:     tmpl.Vars{"trial": {"index": fmt.Sprint(index)}},
		Journal:  j.Recorder,
		Blobs:    j.Blobs,
		Redactor: testkit.NopRedactor{},
		Secrets:  secret.Env{},
		Plugins:  host,
		Started:  testkit.Epoch,
	}
}

type trialRun struct {
	index   int
	outcome *model.SessionOutcome
	claims  []model.Claim
	err     error
}

// runConcurrentTrials prepares `trials` trials against one plugin process,
// as a run with trials.parallel > 1 (or a worker with --capacity > 1) does,
// and runs one "booker#0" session per trial, all at the same time.
func runConcurrentTrials(t *testing.T, trials int, ref string) []trialRun {
	t.Helper()
	env := environment(t, trials, ref)
	host, err := plugin.NewHost(env, secret.Env{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	defer func() {
		if err := host.Close(context.Background()); err != nil {
			t.Errorf("closing the plugin host: %v", err)
		}
	}()

	out := make([]trialRun, trials)
	var wg sync.WaitGroup
	for i := range trials {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i].index = i
			trial := trialEnv(env, host, i)
			tgt, err := target.New(ctx, trial)
			if err != nil {
				out[i].err = err
				return
			}
			defer tgt.Close(context.Background())
			s := &sink{}
			out[i].outcome, out[i].err = tgt.RunSession(ctx, &core.Session{
				Key: "booker#0", Name: "booker", Replica: 0,
				Input:    map[string]any{"trial": i},
				Seed:     42,
				Now:      time.Date(2026, 12, 10, 16, 19, 0, 0, time.UTC),
				Deadline: time.Now().Add(90 * time.Second),
				Claims:   s,
			})
			s.mu.Lock()
			out[i].claims = append([]model.Claim(nil), s.claims...)
			s.mu.Unlock()
		}()
	}
	wg.Wait()
	return out
}

// TestSDKClaimsAreAttributedAcrossConcurrentTrials is the regression test
// for claims sent under the session key: with two trials in flight, both
// have a "booker#0", and only the per-session id that the host sends in
// target/runSession (and the SDK echoes) attributes a claim correctly.
func TestSDKClaimsAreAttributedAcrossConcurrentTrials(t *testing.T) {
	const trials = 2
	for _, r := range runConcurrentTrials(t, trials, "id") {
		if r.err != nil {
			t.Fatalf("trial %d: %v", r.index, r.err)
		}
		if r.outcome.Status != model.SessionCompleted || r.outcome.Error != "" {
			t.Fatalf("trial %d: session %s (%s), want completed", r.index, r.outcome.Status, r.outcome.Error)
		}
		if len(r.claims) != 1 {
			t.Fatalf("trial %d: %d claims, want exactly its own one: %+v", r.index, len(r.claims), r.claims)
		}
		c := r.claims[0]
		wantEndpoint := fmt.Sprintf("http://agent.test/%d", r.index)
		if c.Summary != fmt.Sprintf("trial %d", r.index) || fmt.Sprint(c.Data["index"]) != fmt.Sprint(r.index) {
			t.Errorf("trial %d received another trial's claim: %+v", r.index, c)
		}
		if c.Session != "booker#0" || c.Source != "plugin" || !c.Final || c.Outcome != model.ClaimSuccess {
			t.Errorf("trial %d: claim %+v", r.index, c)
		}
		// Call.config in target/runSession is the trial's target/prepare
		// config, with that trial's templates expanded.
		cfg, _ := c.Data["config"].(map[string]any)
		if cfg["endpoint"] != wantEndpoint {
			t.Errorf("trial %d: session saw config %v, want endpoint %s", r.index, c.Data["config"], wantEndpoint)
		}
		if got := string(r.outcome.Output); !strings.Contains(got, wantEndpoint) {
			t.Errorf("trial %d: output %s does not carry the trial's config", r.index, got)
		}
	}
}

// TestBareSessionKeyIsRefusedWhileShared is the control for the test above:
// it shows that the host really does refuse a claim addressed by a key that
// two running sessions share, so the passing test is not passing by luck.
func TestBareSessionKeyIsRefusedWhileShared(t *testing.T) {
	for _, r := range runConcurrentTrials(t, 2, "key") {
		if r.err != nil {
			t.Fatalf("trial %d: %v", r.index, r.err)
		}
		if r.outcome.Status != model.SessionFailed || !strings.Contains(r.outcome.Error, "must echo the session id") {
			t.Errorf("trial %d: session %s (%q), want failed for an ambiguous claim", r.index, r.outcome.Status, r.outcome.Error)
		}
		if len(r.claims) != 0 {
			t.Errorf("trial %d: an ambiguous claim was attributed: %+v", r.index, r.claims)
		}
	}
}

// TestSDKProbeSeesThePerRequestConfig checks that Call.config in a probe is
// the config the host sends with probe/snapshot, not the (always empty)
// initialize config.
func TestSDKProbeSeesThePerRequestConfig(t *testing.T) {
	env := environment(t, 1, "id")
	host, err := plugin.NewHost(env, secret.Env{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	defer host.Close(context.Background())
	var res struct {
		Rows []map[string]any `json:"rows"`
	}
	err = host.Call(ctx, "agent", plugin.MethodProbeSnapshot, map[string]any{
		"probe":  "events",
		"phase":  "after",
		"config": map[string]any{"query": "select 1", "limit": 5},
		"trial":  plugin.TrialOf(trialEnv(env, host, 0)),
	}, &res)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("rows %v", res.Rows)
	}
	row := res.Rows[0]
	if row["probe"] != "events" || row["phase"] != "after" || row["query"] != "select 1" || fmt.Sprint(row["limit"]) != "5" {
		t.Errorf("probe row %v does not echo the request's config", row)
	}
}
