// Package e2e drives the real crucible binary against scripted agents with
// seeded defects (tests/e2e/targets) and an in-process calendar service
// (testkit.Calendar). Every analyzer and assertion class is shown to detect
// the failure it claims to detect (exit 1 with the expected finding) and to
// stay silent for a correct agent (exit 0). No credentials are needed;
// PostgreSQL-backed distributed tests run when CRUCIBLE_TEST_PG is set.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/report"
)

// Paths of the binaries built once in TestMain.
var (
	binDir   string
	crucible string
	repoRoot string
)

// targetNames are the scripted agents under targets/.
var targetNames = []string{"retrier", "reporter", "throttled", "twostep", "slotbooker", "syncer", "scheduler", "canceller"}

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	_, file, _, _ := runtime.Caller(0)
	repoRoot = filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	var err error
	binDir, err = os.MkdirTemp("", "crucible-e2e-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(binDir)
	crucible = filepath.Join(binDir, "crucible")
	// One go build invocation per binary; the build cache makes reruns fast.
	// The binaries are built without -race (and with CGO_ENABLED=0, as
	// released) even when the tests themselves run under the race detector.
	builds := [][]string{{"-o", crucible, "./cmd/crucible"}}
	for _, name := range targetNames {
		builds = append(builds, []string{"-o", filepath.Join(binDir, name), "./tests/e2e/targets/" + name})
	}
	builds = append(builds, []string{"-ldflags", "-X main.variant=perturbed", "-o", filepath.Join(binDir, "retrier-perturbed"), "./tests/e2e/targets/retrier"})
	for _, args := range builds {
		cmd := exec.Command("go", append([]string{"build"}, args...)...)
		cmd.Dir = repoRoot
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "go build %v: %v\n%s", args, err, out)
			return 1
		}
	}
	return m.Run()
}

// target returns the path of a built agent.
func target(name string) string { return filepath.Join(binDir, name) }

// scenarioFile returns a committed scenario fixture.
func scenarioFile(name string) string {
	return filepath.Join(repoRoot, "tests", "e2e", "testdata", "scenarios", name+".yaml")
}

// result is one crucible invocation.
type result struct {
	code   int
	stdout string
	stderr string
}

func (r result) String() string {
	return fmt.Sprintf("exit %d\n--- stdout\n%s--- stderr\n%s", r.code, r.stdout, r.stderr)
}

// workspace is a per-test directory: the crucible working directory, its
// run directory and generated environment files.
type workspace struct {
	t      *testing.T
	dir    string
	runDir string
	env    []string
}

func newWorkspace(t *testing.T) *workspace {
	t.Helper()
	dir := t.TempDir()
	w := &workspace{t: t, dir: dir, runDir: filepath.Join(dir, "runs")}
	for _, kv := range os.Environ() {
		// The binary must see only what the test gives it.
		if strings.HasPrefix(kv, "CRUCIBLE_") || strings.HasPrefix(kv, "OTEL_") {
			continue
		}
		w.env = append(w.env, kv)
	}
	w.env = append(w.env, "CRUCIBLE_RUN_DIR="+w.runDir, "NO_COLOR=1")
	return w
}

// crucible runs the binary to completion.
func (w *workspace) crucible(timeout time.Duration, args ...string) result {
	w.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, crucible, args...)
	cmd.Dir = w.dir
	cmd.Env = w.env
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	r := result{stdout: stdout.String(), stderr: stderr.String()}
	if ctx.Err() != nil {
		w.t.Fatalf("crucible %v timed out after %s\n%s", args, timeout, r)
	}
	if err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			w.t.Fatalf("crucible %v: %v", args, err)
		}
		r.code = ee.ExitCode()
	}
	return r
}

// envOptions describe a generated environment file.
type envOptions struct {
	name        string
	designation string
	calendarURL string
	command     []string
	vars        map[string]string // target environment variables
}

// writeEnv writes an environment file and returns its path.
func (w *workspace) writeEnv(o envOptions) string {
	w.t.Helper()
	if o.name == "" {
		o.name = "e2e"
	}
	if o.designation == "" {
		o.designation = "test"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "apiVersion: crucible/v1alpha1\nkind: Environment\nmetadata:\n  name: %s\nspec:\n  designation: %s\n", o.name, o.designation)
	fmt.Fprintf(&b, "  upstreams:\n    - name: calendar\n      url: %s\n      inject: {env: [CALENDAR_URL]}\n", o.calendarURL)
	fmt.Fprintf(&b, "  target:\n    subprocess:\n      command: %s\n", jsonList(o.command))
	if len(o.vars) > 0 {
		b.WriteString("      env:\n")
		for _, k := range sortedKeys(o.vars) {
			fmt.Fprintf(&b, "        %s: %q\n", k, o.vars[k])
		}
	}
	p := filepath.Join(w.dir, o.name+".yaml")
	if err := os.WriteFile(p, []byte(b.String()), 0o644); err != nil {
		w.t.Fatal(err)
	}
	return p
}

// writeWorkerPolicy writes a worker policy that allows exactly the given
// absolute commands and nothing else, and returns its path.
func (w *workspace) writeWorkerPolicy(commands ...string) string {
	w.t.Helper()
	p := filepath.Join(w.dir, "worker-policy.yaml")
	if err := os.WriteFile(p, []byte("commands: "+jsonList(commands)+"\n"), 0o600); err != nil {
		w.t.Fatal(err)
	}
	return p
}

func jsonList(s []string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

var runDirLine = regexp.MustCompile(`(?m)^run directory: (.+)$`)

// runDirOf extracts the run directory printed by run or replay.
func (w *workspace) runDirOf(r result) string {
	w.t.Helper()
	m := runDirLine.FindStringSubmatch(r.stdout)
	if m == nil {
		w.t.Fatalf("no run directory in output\n%s", r)
	}
	p := strings.TrimSpace(m[1])
	if !filepath.IsAbs(p) {
		p = filepath.Join(w.dir, p)
	}
	return p
}

// readReport reads the JSON report of a run directory.
func readReport(t *testing.T, dir string) *report.Report {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, "report.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r, err := report.ReadJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// scenarioReport returns the named scenario of a report.
func scenarioReport(t *testing.T, r *report.Report, name string) report.Scenario {
	t.Helper()
	for _, s := range r.Scenarios {
		if s.Name == name {
			return s
		}
	}
	t.Fatalf("report has no scenario %q", name)
	return report.Scenario{}
}

// trialResults reads every result.json of a scenario in a run directory,
// ordered by index.
func trialResults(t *testing.T, runDir, scenario string) []model.TrialResult {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(runDir, "scenarios", scenario, "trials", "*", "result.json"))
	if err != nil {
		t.Fatal(err)
	}
	out := make([]model.TrialResult, 0, len(files))
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var tr model.TrialResult
		if err := json.Unmarshal(data, &tr); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out = append(out, tr)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].Index < out[j-1].Index; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func signatureOf(t model.TrialResult) string { return strings.Join(t.FailureSignature(), " + ") }

// copyFile copies an executable.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatal(err)
	}
}
