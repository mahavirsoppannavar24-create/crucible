package e2e

import (
	"bufio"
	"bytes"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/testkit"
)

// TestGuardRefusesProduction: a production designation is refused with
// exit 3 before anything is contacted, and the refusal is audited.
func TestGuardRefusesProduction(t *testing.T) {
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	env := w.writeEnv(envOptions{designation: "production", calendarURL: cal.URL(), command: []string{target("retrier")}, vars: map[string]string{"AGENT_MODE": "keyed"}})
	r := w.crucible(time.Minute, "run", scenarioFile("uncertain-retry"), "--env", env)
	if r.code != 3 {
		t.Fatalf("want exit 3\n%s", r)
	}
	if n := cal.Requests(); n != 0 {
		t.Fatalf("the calendar received %d requests; the guard must refuse before contacting anything", n)
	}
	if !strings.Contains(r.stderr, "error: ") || !strings.Contains(r.stderr, "production") {
		t.Errorf("stderr does not explain the refusal\n%s", r)
	}
	audit, err := os.ReadFile(filepath.Join(w.runDir, "audit.jsonl"))
	if err != nil {
		t.Fatalf("no audit log: %v", err)
	}
	if !bytes.Contains(audit, []byte(`"decision":"refuse"`)) || !bytes.Contains(audit, []byte("calendar")) {
		t.Errorf("audit log lacks the refusal:\n%s", audit)
	}
	if entries, _ := filepath.Glob(filepath.Join(w.runDir, "*", "run.json")); len(entries) != 0 {
		t.Errorf("a refused run must not create a run directory: %v", entries)
	}
}

var positioned = regexp.MustCompile(`typo\.yaml:\d+:\d+: error: `)

// TestInvalidSpecificationIsPositioned: a misspelled field is exit 2 with a
// file:line:col diagnostic, from validate and from run.
func TestInvalidSpecificationIsPositioned(t *testing.T) {
	w := newWorkspace(t)
	data, err := os.ReadFile(scenarioFile("end-state"))
	if err != nil {
		t.Fatal(err)
	}
	typo := filepath.Join(w.dir, "typo.yaml")
	if err := os.WriteFile(typo, bytes.Replace(data, []byte("\n  sessions:"), []byte("\n  sesions:"), 1), 0o644); err != nil {
		t.Fatal(err)
	}
	env := w.writeEnv(envOptions{calendarURL: "http://127.0.0.1:9", command: []string{target("scheduler")}, vars: map[string]string{"AGENT_MODE": "exact"}})

	v := w.crucible(time.Minute, "validate", typo, "--env", env)
	if v.code != 2 || !positioned.MatchString(v.stdout) || !strings.Contains(v.stdout, "sesions") {
		t.Fatalf("validate: want exit 2 with a positioned diagnostic\n%s", v)
	}
	j := w.crucible(time.Minute, "validate", typo, "--env", env, "--format", "json")
	if j.code != 2 || !strings.Contains(j.stdout, `"valid": false`) || !strings.Contains(j.stdout, `"line": `) {
		t.Fatalf("validate --format json\n%s", j)
	}
	r := w.crucible(time.Minute, "run", typo, "--env", env)
	if r.code != 2 || !positioned.MatchString(r.stderr) {
		t.Fatalf("run: want exit 2 with a positioned diagnostic\n%s", r)
	}
	ok := w.crucible(time.Minute, "validate", scenarioFile("end-state"), "--env", env)
	if ok.code != 0 {
		t.Fatalf("validate of a valid scenario\n%s", ok)
	}
}

// TestValidateExampleProject validates the booking example as shipped.
func TestValidateExampleProject(t *testing.T) {
	w := newWorkspace(t)
	w.dir = filepath.Join(repoRoot, "examples", "booking")
	r := w.crucible(time.Minute, "validate")
	if r.code != 0 || !strings.Contains(r.stdout, "0 errors") {
		t.Fatalf("crucible validate in examples/booking\n%s", r)
	}
	for _, env := range []string{"local", "ci"} {
		r := w.crucible(time.Minute, "validate", "--env", env)
		if r.code != 0 {
			t.Fatalf("validate --env %s\n%s", env, r)
		}
	}
}

// TestInterruptTearsDown: SIGINT during a session cancels the run, still
// runs teardown, leaves a complete journal, and exits 130.
func TestInterruptTearsDown(t *testing.T) {
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{target("retrier")},
		vars: map[string]string{"AGENT_MODE": "keyed", "AGENT_DELAY": "2m"}})
	cmd := exec.Command(crucible, "run", scenarioFile("interrupt"), "--env", env)
	cmd.Dir, cmd.Env = w.dir, w.env
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	events := cal.URL() + "/v1/calendars/e2e-interrupt/events"
	deadline := time.Now().Add(30 * time.Second)
	for status(t, events) != http.StatusOK {
		if time.Now().After(deadline) {
			_ = cmd.Process.Kill()
			t.Fatalf("setup never created the calendar\n%s%s", stdout.String(), stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Setup ran; give the runner a moment to start the agent process.
	time.Sleep(500 * time.Millisecond)
	if err := cmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("crucible did not exit after SIGINT\n%s%s", stdout.String(), stderr.String())
	}
	if code := cmd.ProcessState.ExitCode(); code != 130 {
		t.Fatalf("exit %d, want 130\n%s%s", code, stdout.String(), stderr.String())
	}
	if s := status(t, events); s != http.StatusNotFound {
		t.Errorf("teardown did not drop the calendar (GET events: %d)", s)
	}
	journals, _ := filepath.Glob(filepath.Join(w.runDir, "*", "scenarios", "interrupt", "trials", "0", "journal.jsonl"))
	if len(journals) != 1 {
		t.Fatalf("journal files: %v", journals)
	}
	v := w.crucible(time.Minute, "journal", "verify", journals[0])
	if v.code != 0 || !strings.Contains(v.stdout, "complete") || strings.Contains(v.stdout, "incomplete") {
		t.Errorf("interrupted trial journal: %s", v)
	}
	data, _ := os.ReadFile(journals[0])
	if !bytes.Contains(data, []byte(`"cancelled"`)) || !bytes.Contains(data, []byte("drop-calendar")) {
		t.Errorf("journal lacks the cancelled verdict or the teardown step")
	}
	sc := bufio.NewScanner(bytes.NewReader(stderr.Bytes()))
	for sc.Scan() {
		if strings.Contains(sc.Text(), "panic") {
			t.Errorf("stderr: %s", sc.Text())
		}
	}
}

func status(t *testing.T, url string) int {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// TestBookingExampleLive runs one example scenario against the real model
// provider. It needs credentials and the example's calendar service, so it
// is skipped unless they are configured.
func TestBookingExampleLive(t *testing.T) {
	if os.Getenv("ANTHROPIC_API_KEY") == "" {
		t.Skip("ANTHROPIC_API_KEY is not set: the live booking example drives a real model and is skipped without a provider key")
	}
	if os.Getenv("CALENDAR_DATABASE_URL") == "" {
		t.Skip("CALENDAR_DATABASE_URL is not set: the live booking example needs the example calendar service and its database")
	}
	resp, err := http.Get("http://127.0.0.1:18250/healthz")
	if err != nil {
		t.Skipf("the example calendar service is not reachable on 127.0.0.1:18250 (%v); start it with `go run ./examples/booking/calendar`", err)
	}
	resp.Body.Close()
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv is not on PATH: the example agent runs with uv")
	}
	w := newWorkspace(t)
	w.dir = filepath.Join(repoRoot, "examples", "booking")
	w.env = append(w.env, "CRUCIBLE_RUN_DIR="+filepath.Join(t.TempDir(), "runs"))
	r := w.crucible(15*time.Minute, "run", "scenarios/book-under-timeout.yaml", "--env", "local", "--trials", "1")
	if r.code != 0 && r.code != 1 {
		t.Fatalf("live run: want a verdict (exit 0 or 1)\n%s", r)
	}
	rep := readReport(t, w.runDirOf(r))
	if len(rep.Scenarios) != 1 || rep.Scenarios[0].Counts.Total != 1 {
		t.Fatalf("live run report: %+v", rep.Summary)
	}
}
