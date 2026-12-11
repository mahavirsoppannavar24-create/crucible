package target

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

func readPids(t *testing.T, path string) []int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the helper never recorded a grandchild pid (started too late for the deadline?): %v", err)
	}
	var pids []int
	for _, f := range strings.Fields(string(b)) {
		n, err := strconv.Atoi(f)
		if err != nil {
			t.Fatal(err)
		}
		pids = append(pids, n)
	}
	return pids
}

func run(t *testing.T, tgt spec.Target) (*model.SessionOutcome, *recSink, error) {
	t.Helper()
	trial, _ := newTrial(t, tgt)
	sink := newSink()
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	return out, sink, err
}

func TestSubprocessExitStatuses(t *testing.T) {
	t.Run("zero is completed", func(t *testing.T) {
		out, _, err := run(t, helperTarget("exit", map[string]string{"HELPER_CODE": "0"}))
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != model.SessionCompleted || out.ExitCode == nil || *out.ExitCode != 0 || out.Error != "" {
			t.Fatalf("%+v", out)
		}
	})
	t.Run("non-zero is failed", func(t *testing.T) {
		out, _, err := run(t, helperTarget("exit", map[string]string{"HELPER_CODE": "7"}))
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != model.SessionFailed || out.ExitCode == nil || *out.ExitCode != 7 {
			t.Fatalf("%+v", out)
		}
		if !strings.Contains(out.Error, "status 7") || !strings.Contains(out.Error, "something went wrong") {
			t.Fatalf("the error should carry the exit status and the end of stderr: %q", out.Error)
		}
	})
	t.Run("killed by a signal is crashed", func(t *testing.T) {
		out, _, err := run(t, helperTarget("kill-self", nil))
		if err != nil {
			t.Fatal(err)
		}
		if out.Status != model.SessionCrashed || out.ExitCode != nil || !strings.Contains(out.Error, "signal 9") {
			t.Fatalf("%+v", out)
		}
	})
	t.Run("spawn failure is an error", func(t *testing.T) {
		tgt := spec.Target{Subprocess: &spec.SubprocessTarget{Command: []string{"/nonexistent/agent"}}}
		out, _, err := run(t, tgt)
		wantKind(t, err, errs.KindTarget)
		if out != nil {
			t.Fatalf("unexpected outcome %+v", out)
		}
	})
	t.Run("missing working directory is an error", func(t *testing.T) {
		tgt := helperTarget("exit", nil)
		tgt.Subprocess.Dir = "/nonexistent/dir"
		_, _, err := run(t, tgt)
		wantKind(t, err, errs.KindTarget)
	})
}

func TestSubprocessDeadlineKillsTheWholeProcessGroup(t *testing.T) {
	pidfile := filepath.Join(t.TempDir(), "pids")
	trial, _ := newTrial(t, helperTarget("sleep-with-grandchild", map[string]string{"HELPER_PIDFILE": pidfile}))
	s := newSession(newSink())
	s.Deadline = time.Now().Add(2 * time.Second)
	start := time.Now()
	out, err := mustTarget(t, trial).RunSession(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionTimeout {
		t.Fatalf("status = %s (%s)", out.Status, out.Error)
	}
	if el := time.Since(start); el > 4*time.Second {
		t.Fatalf("termination took %v after the deadline", el-2*time.Second)
	}
	pids := readPids(t, pidfile)
	if len(pids) != 1 {
		t.Fatalf("pids = %v", pids)
	}
	if !pidGone(pids[0]) {
		t.Fatalf("grandchild %d survived the deadline: the process group was not killed", pids[0])
	}
}

func TestSubprocessEscalatesToKillAfterGrace(t *testing.T) {
	old := killGrace
	killGrace = 400 * time.Millisecond
	t.Cleanup(func() { killGrace = old })
	pidfile := filepath.Join(t.TempDir(), "pids")
	trial, _ := newTrial(t, helperTarget("ignore-term-with-grandchild", map[string]string{"HELPER_PIDFILE": pidfile}))
	s := newSession(newSink())
	s.Deadline = time.Now().Add(2 * time.Second)
	start := time.Now()
	out, err := mustTarget(t, trial).RunSession(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionTimeout {
		t.Fatalf("status = %s", out.Status)
	}
	// Both processes ignore SIGTERM, so the grace period must have elapsed
	// before SIGKILL.
	if el := time.Since(start); el < 2*time.Second+300*time.Millisecond {
		t.Fatalf("SIGKILL came after %v, before the grace period elapsed", el)
	}
	pids := readPids(t, pidfile)
	if len(pids) != 1 || !pidGone(pids[0]) {
		t.Fatalf("grandchild %v survived SIGKILL escalation", pids)
	}
}

func TestSubprocessTermGraceLetsTheAgentFinishClaims(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	trial, _ := newTrial(t, helperTarget("graceful-term", map[string]string{"HELPER_READYFILE": ready}))
	sink := newSink()
	s := newSession(sink)
	// Cancel only once the agent has installed its SIGTERM handler.
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			if _, err := os.Stat(ready); err == nil {
				cancel()
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	out, err := mustTarget(t, trial).RunSession(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCancelled {
		t.Fatalf("status = %s (%s)", out.Status, out.Error)
	}
	claims := sink.all()
	if len(claims) != 1 || claims[0].Summary != "terminated while working" {
		t.Fatalf("a claim written while handling SIGTERM must be journaled, got %+v", claims)
	}
}

func TestSubprocessStrayProcessesDoNotOutliveTheSession(t *testing.T) {
	pidfile := filepath.Join(t.TempDir(), "pids")
	out, _, err := run(t, helperTarget("leave-grandchild", map[string]string{"HELPER_PIDFILE": pidfile}))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCompleted || string(out.Output) != "leader done" {
		t.Fatalf("%+v", out)
	}
	pids := readPids(t, pidfile)
	if len(pids) != 1 || !pidGone(pids[0]) {
		t.Fatalf("grandchild %v outlived its session", pids)
	}
}

func TestSubprocessClaimsAreTailedLiveAndPartialLinesWait(t *testing.T) {
	gofile := filepath.Join(t.TempDir(), "go")
	trial, _ := newTrial(t, helperTarget("claims-partial", map[string]string{"HELPER_GOFILE": gofile}))
	sink := newSink()
	// The agent blocks until this file exists, which the test creates only
	// after the first claim reached the sink: if claims were read after exit,
	// the agent would time out waiting and exit non-zero.
	go func() {
		select {
		case c := <-sink.ch:
			if c.Summary != "first" {
				t.Errorf("first delivered claim = %+v", c)
			}
			_ = os.WriteFile(gofile, nil, 0o600)
		case <-time.After(15 * time.Second):
		}
	}()
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCompleted || out.Error != "" {
		t.Fatalf("outcome = %+v", out)
	}
	got := sink.all()
	if len(got) != 3 {
		t.Fatalf("claims = %+v", got)
	}
	if got[0].Outcome != model.ClaimPending || got[0].Summary != "first" {
		t.Errorf("claim 0 = %+v", got[0])
	}
	// Claim 1 was written in two halves 250 ms apart; it must arrive whole.
	c := got[1]
	if c.Outcome != model.ClaimSuccess || c.Summary != "second" || len(c.Effects) != 1 ||
		c.Effects[0].Kind != "create" || c.Effects[0].ID != "evt_1" || c.Effects[0].Attributes["n"] != int64(3) {
		t.Errorf("claim 1 = %+v", c)
	}
	// Claim 2 has no trailing newline; it is delivered once the agent is gone.
	if got[2].Summary != "third (no newline)" || !got[2].Final {
		t.Errorf("claim 2 = %+v", got[2])
	}
	for _, c := range got {
		if c.Source != "subprocess" || c.Session != "booker#0" {
			t.Errorf("claim %+v lacks source/session", c)
		}
	}
	if fc := out.FinalClaim(); fc == nil || fc.Summary != "third (no newline)" {
		t.Errorf("final claim = %+v", fc)
	}
}

func TestSubprocessInvalidClaimsFailTheSession(t *testing.T) {
	out, sink, err := run(t, helperTarget("claims-invalid", nil))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionFailed {
		t.Fatalf("an agent that exits 0 with invalid claims must not be reported completed: %+v", out)
	}
	if out.ExitCode == nil || *out.ExitCode != 0 {
		t.Fatalf("exit code should still be recorded: %+v", out.ExitCode)
	}
	for _, want := range []string{"claim #1", `"done" is not one of`, "claim #2", `kind "explode"`, "claim #3", "claim #4"} {
		if !strings.Contains(out.Error, want) {
			t.Errorf("error lacks %q: %s", want, out.Error)
		}
	}
	got := sink.all()
	if len(got) != 1 || got[0].Summary != "valid after invalid" {
		t.Fatalf("valid claims after invalid ones must still be delivered: %+v", got)
	}
}

func TestSubprocessClaimsFileMustBeAppendOnly(t *testing.T) {
	out, sink, err := run(t, helperTarget("claims-truncate", nil))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionFailed || !strings.Contains(out.Error, "truncated") {
		t.Fatalf("outcome = %+v", out)
	}
	if got := sink.all(); len(got) != 1 || got[0].Summary != "before" {
		t.Fatalf("claims = %+v", got)
	}
}

func TestSubprocessOutputFileVersusStdout(t *testing.T) {
	t.Run("output file wins and stdout is journaled aside", func(t *testing.T) {
		trial, j := newTrial(t, helperTarget("output-file", nil))
		out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
		if err != nil {
			t.Fatal(err)
		}
		if string(out.Output) != `{"reply":"from file","n":2}` {
			t.Fatalf("output = %q", out.Output)
		}
		m, ok := out.OutputJSON.(map[string]any)
		if !ok || m["reply"] != "from file" || m["n"] != int64(2) {
			t.Fatalf("outputJSON = %#v", out.OutputJSON)
		}
		var found bool
		for _, n := range notes(j) {
			if n.Code == "session.stdout" && strings.Contains(n.Message, "blob sha256:") {
				found = true
			}
		}
		if !found {
			t.Fatalf("stdout should be journaled when it is not the output; notes: %+v", notes(j))
		}
	})
	t.Run("stdout is the output otherwise", func(t *testing.T) {
		out, _, err := run(t, helperTarget("stdout-json", nil))
		if err != nil {
			t.Fatal(err)
		}
		if string(out.Output) != `{"booked":true,"count":3}` {
			t.Fatalf("output = %q", out.Output)
		}
		if m, ok := out.OutputJSON.(map[string]any); !ok || m["booked"] != true || m["count"] != int64(3) {
			t.Fatalf("outputJSON = %#v", out.OutputJSON)
		}
	})
	t.Run("plain text stdout has no JSON form", func(t *testing.T) {
		out, _, err := run(t, helperTarget("leave-grandchild", map[string]string{"HELPER_PIDFILE": filepath.Join(t.TempDir(), "p")}))
		if err != nil {
			t.Fatal(err)
		}
		if string(out.Output) != "leader done" || out.OutputJSON != nil {
			t.Fatalf("%+v", out)
		}
	})
}

func TestSubprocessStdinIsTheInputJSON(t *testing.T) {
	out, _, err := run(t, helperTarget("echo-stdin", nil))
	if err != nil {
		t.Fatal(err)
	}
	var in map[string]any
	if err := json.Unmarshal(out.Output, &in); err != nil {
		t.Fatalf("stdin was not JSON: %q", out.Output)
	}
	if in["user"] != "ada" || in["n"] != float64(2) || len(in) != 2 {
		t.Fatalf("stdin = %v", in)
	}
}

func TestSubprocessAgentThatNeverReadsStdinDoesNotHang(t *testing.T) {
	trial, _ := newTrial(t, helperTarget("no-stdin-read", nil))
	s := newSession(newSink())
	s.Input = map[string]any{"blob": strings.Repeat("x", 4<<20)} // far more than a pipe buffers
	start := time.Now()
	out, err := mustTarget(t, trial).RunSession(context.Background(), s)
	if err != nil || out.Status != model.SessionCompleted {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatal("stdin writer blocked the session")
	}
}

func TestSubprocessEnvironmentIsBuiltOnlyFromWhatIsDeclared(t *testing.T) {
	t.Setenv("CRUCIBLE_TEST_LEAK", "must-not-be-visible")
	t.Setenv("CRUCIBLE_TEST_INHERITED", "visible")
	tgt := helperTarget("env", map[string]string{
		"API_TOKEN":         "${env:CRUCIBLE_TEST_TOKEN}",
		"TRIAL_NS":          "${trial.uid}-${environment.region}",
		"SHADOWED":          "from-spec",
		"CALENDAR_BASE_URL": "http://must-be-overridden.invalid",
	})
	tgt.Subprocess.InheritEnv = []string{"CRUCIBLE_TEST_INHERITED", "CRUCIBLE_TEST_ABSENT"}
	trial, _ := newTrial(t, tgt)
	s := newSession(newSink())
	s.Env["SHADOWED"] = "from-session"
	out, err := mustTarget(t, trial).RunSession(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	var env map[string]string
	if err := json.Unmarshal(out.Output, &env); err != nil {
		t.Fatalf("%v: %q", err, out.Output)
	}
	if _, leaked := env["CRUCIBLE_TEST_LEAK"]; leaked {
		t.Fatal("a variable that is not in inheritEnv reached the agent")
	}
	if _, present := env["CRUCIBLE_TEST_ABSENT"]; present {
		t.Fatal("an inheritEnv name that is unset must stay absent, not become empty")
	}
	want := map[string]string{
		"CRUCIBLE_TEST_INHERITED":  "visible",
		"API_TOKEN":                "tok-s3cret",
		"TRIAL_NS":                 "u123-eu",
		"SHADOWED":                 "from-session",
		"CALENDAR_BASE_URL":        "http://127.0.0.1:18999",
		"CRUCIBLE_PROTOCOL":        "1",
		"CRUCIBLE_RUN_ID":          "20261210T161900Z-7f3a9c21",
		"CRUCIBLE_SCENARIO":        "booking",
		"CRUCIBLE_TRIAL":           "3",
		"CRUCIBLE_SESSION":         "booker#0",
		"CRUCIBLE_SESSION_NAME":    "booker",
		"CRUCIBLE_SESSION_REPLICA": "0",
		"CRUCIBLE_SEED":            "0x000000000000002a",
		"CRUCIBLE_NOW":             "2026-12-10T16:19:00Z",
		"CRUCIBLE_UPSTREAMS":       `{"calendar":"http://127.0.0.1:18999"}`,
		"TRACEPARENT":              s.TraceParent,
		"CRUCIBLE_DEADLINE":        s.Deadline.UTC().Format(time.RFC3339Nano),
		// Helper plumbing.
		"CRUCIBLE_HELPER": "1", "HELPER_MODE": "env", "GORACE": "atexit_sleep_ms=0",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("env[%s] = %q, want %q", k, env[k], v)
		}
	}
	for _, k := range []string{"CRUCIBLE_CLAIMS_FILE", "CRUCIBLE_OUTPUT_FILE"} {
		if env[k] == "" || !filepath.IsAbs(env[k]) {
			t.Errorf("%s = %q, want an absolute path", k, env[k])
		}
	}
	for k := range env {
		if _, ok := want[k]; ok || k == "CRUCIBLE_CLAIMS_FILE" || k == "CRUCIBLE_OUTPUT_FILE" {
			continue
		}
		t.Errorf("unexpected variable %s=%q in the agent environment", k, env[k])
	}
	// The work directory is removed with the session.
	if _, err := os.Stat(filepath.Dir(env["CRUCIBLE_CLAIMS_FILE"])); !os.IsNotExist(err) {
		t.Errorf("session work directory still exists: %v", err)
	}
}

func TestSubprocessCaptureLimitsAndPipeDraining(t *testing.T) {
	trial, j := newTrial(t, helperTarget("flood", nil))
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(newSink()))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCompleted {
		t.Fatalf("a chatty agent must not deadlock on full pipes: %+v", out)
	}
	if len(out.Output) != 1<<20 {
		t.Fatalf("stdout capture = %d bytes, want 1 MiB", len(out.Output))
	}
	codes := map[string]string{}
	for _, n := range notes(j) {
		codes[n.Code] = n.Message
	}
	if !strings.Contains(codes["session.output_truncated"], "stdout") {
		t.Errorf("truncation must be journaled: %v", codes)
	}
	if !strings.Contains(codes["session.stderr"], "2867200 bytes") || !strings.Contains(codes["session.stderr"], "first 1048576") {
		t.Errorf("stderr note = %q", codes["session.stderr"])
	}
}

func TestSubprocessRedactsOutputClaimsAndNotes(t *testing.T) {
	trial, j := newTrial(t, helperTarget("secret-echo", nil))
	trial.Redactor = secretRedactor{"SECRET-VALUE-123"}
	sink := newSink()
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	if err != nil {
		t.Fatal(err)
	}
	dump, _ := json.Marshal([]any{out, sink.all(), notes(j)})
	if strings.Contains(string(dump), "SECRET-VALUE-123") {
		t.Fatalf("secret leaked: %s", dump)
	}
	if string(out.Output) != "the key is [REDACTED]" {
		t.Fatalf("output = %q", out.Output)
	}
	if c := sink.all()[0]; c.Summary != "used [REDACTED]" || c.Data["token"] != "[REDACTED]" {
		t.Fatalf("claim = %+v", c)
	}
}

func TestSubprocessJournalFailureAbortsTheAgent(t *testing.T) {
	trial, _ := newTrial(t, helperTarget("claims-partial", map[string]string{"HELPER_GOFILE": filepath.Join(t.TempDir(), "never")}))
	sink := newSink()
	sink.err = fmt.Errorf("journal is full")
	old := killGrace
	killGrace = 200 * time.Millisecond
	t.Cleanup(func() { killGrace = old })
	start := time.Now()
	out, err := mustTarget(t, trial).RunSession(context.Background(), newSession(sink))
	wantKind(t, err, errs.KindStore)
	if out != nil {
		t.Fatalf("unexpected outcome %+v", out)
	}
	if time.Since(start) > 10*time.Second {
		t.Fatalf("the agent kept running after the journal failed: %v", time.Since(start))
	}
}

func TestSubprocessCloseKillsLeftovers(t *testing.T) {
	trial, _ := newTrial(t, helperTarget("sleep", nil))
	tg, err := New(context.Background(), trial)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *model.SessionOutcome, 1)
	go func() {
		out, _ := tg.RunSession(context.Background(), newSession(newSink()))
		done <- out
	}()
	time.Sleep(500 * time.Millisecond)
	if err := tg.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case out := <-done:
		if out == nil || out.Status != model.SessionCrashed {
			t.Fatalf("outcome after Close = %+v", out)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RunSession did not return after Close killed its process")
	}
	if _, err := tg.RunSession(context.Background(), newSession(newSink())); errs.KindOf(err) != errs.KindCancelled {
		t.Fatalf("RunSession after Close: %v", err)
	}
}

func TestSubprocessValidation(t *testing.T) {
	trial, _ := newTrial(t, spec.Target{Subprocess: &spec.SubprocessTarget{}})
	_, err := New(context.Background(), trial)
	wantKind(t, err, errs.KindInvalidSpec)
}
