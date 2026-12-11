package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/report"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// replayRunDir finds the run directory of a replay: the run under runDir
// whose run.json names original as replayOf.
func latestReplay(t *testing.T, w *workspace, r result) string {
	t.Helper()
	dir := w.runDirOf(r)
	rep := readReport(t, dir)
	if rep.Run.Mode != model.ModeReplay || rep.Run.ReplayOf == "" {
		t.Fatalf("run %s is not a replay (mode %s)", rep.Run.ID, rep.Run.Mode)
	}
	return dir
}

// TestReplayReproducesRecordedFailure records a failing trial, replays it
// with the same agent (same verdict and signature, no divergence, nothing
// contacted), then with a perturbed build of the agent (exit 6 and a diff).
func TestReplayReproducesRecordedFailure(t *testing.T) {
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	agent := filepath.Join(w.dir, "agent")
	copyFile(t, target("retrier"), agent)
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{agent}, vars: map[string]string{"AGENT_MODE": "keyless"}})

	r := w.crucible(2*time.Minute, "run", scenarioFile("uncertain-retry"), "--env", env, "--trials", "1", "--seed", "7")
	if r.code != 1 {
		t.Fatalf("recording run: want exit 1\n%s", r)
	}
	recDir := w.runDirOf(r)
	recorded := trialResults(t, recDir, "uncertain-retry")
	if len(recorded) != 1 || recorded[0].Verdict != model.VerdictFail {
		t.Fatalf("recorded trials %+v", recorded)
	}
	before := cal.Requests()

	// A run directory is untrusted input: without a local environment or an
	// explicit opt-in, replay refuses before anything runs and names what
	// the bundle would have executed.
	t.Run("untrusted bundle", func(t *testing.T) {
		rr := w.crucible(2*time.Minute, "replay", filepath.Join(recDir, "uncertain-retry", "0"))
		if rr.code != 3 {
			t.Fatalf("replay without --env or --trust-recorded-target: want exit 3\n%s", rr)
		}
		out := rr.stdout + rr.stderr
		for _, s := range []string{agent, "--trust-recorded-target", "--env"} {
			if !strings.Contains(out, s) {
				t.Errorf("refusal does not mention %q\n%s", s, rr)
			}
		}
		if got := cal.Requests(); got != before {
			t.Errorf("refused replay contacted the calendar: %d requests, want %d", got, before)
		}
		both := w.crucible(time.Minute, "replay", filepath.Join(recDir, "uncertain-retry", "0"), "--env", env, "--trust-recorded-target")
		if both.code != 2 {
			t.Errorf("--env with --trust-recorded-target: want exit 2\n%s", both)
		}
	})

	t.Run("same agent", func(t *testing.T) {
		rr := w.crucible(2*time.Minute, "replay", filepath.Join(recDir, "uncertain-retry", "0"), "--env", env)
		if rr.code != 1 {
			t.Fatalf("replay: want exit 1 (the recorded failure reproduced)\n%s", rr)
		}
		if got := cal.Requests(); got != before {
			t.Errorf("replay contacted the calendar: %d requests, want %d", got, before)
		}
		dir := latestReplay(t, w, rr)
		replayed := trialResults(t, dir, "uncertain-retry")
		if len(replayed) != 1 {
			t.Fatalf("replayed %d trials", len(replayed))
		}
		got, want := replayed[0], recorded[0]
		if got.Verdict != model.VerdictFail || signatureOf(got) != signatureOf(want) {
			t.Errorf("replay verdict %s signature %q, recorded %s %q", got.Verdict, signatureOf(got), want.Verdict, signatureOf(want))
		}
		if got.Divergences != 0 {
			t.Errorf("replay reported %d divergences", got.Divergences)
		}
		if got.ReplayOf == nil || got.ReplayOf.String() != want.Key().String() {
			t.Errorf("replayOf = %v, want %s", got.ReplayOf, want.Key())
		}
		if !strings.Contains(rr.stdout, "reproduced") {
			t.Errorf("replay output does not say the failure reproduced\n%s", rr)
		}
	})

	t.Run("perturbed agent", func(t *testing.T) {
		copyFile(t, target("retrier-perturbed"), agent)
		rr := w.crucible(2*time.Minute, "replay", filepath.Join(recDir, "uncertain-retry"), "--env", env)
		if rr.code != 6 {
			t.Fatalf("replay with a perturbed agent: want exit 6\n%s", rr)
		}
		if got := cal.Requests(); got != before {
			t.Errorf("replay contacted the calendar: %d requests, want %d", got, before)
		}
		for _, s := range []string{"diverged", "divergence", "json:/summary", "Design review perturbed"} {
			if !strings.Contains(rr.stdout, s) {
				t.Errorf("replay output lacks %q\n%s", s, rr)
			}
		}
		dir := latestReplay(t, w, rr)
		rep := readReport(t, dir)
		if rep.Summary.Verdict != report.VerdictDiverged {
			t.Errorf("summary verdict %s, want diverged", rep.Summary.Verdict)
		}
		for _, tr := range trialResults(t, dir, "uncertain-retry") {
			if tr.Verdict != model.VerdictDiverged || tr.Divergences == 0 {
				t.Errorf("trial %d: verdict %s, %d divergences", tr.Index, tr.Verdict, tr.Divergences)
			}
		}
	})

	t.Run("journal verify", func(t *testing.T) {
		journal := filepath.Join(recDir, "scenarios", "uncertain-retry", "trials", "0", "journal.jsonl")
		ok := w.crucible(time.Minute, "journal", "verify", journal)
		if ok.code != 0 || !strings.Contains(ok.stdout, "valid") || !strings.Contains(ok.stdout, recorded[0].JournalHead) {
			t.Fatalf("verify intact journal: %s", ok)
		}
		data, err := os.ReadFile(journal)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.SplitAfter(string(data), "\n")
		if len(lines) < 4 {
			t.Fatalf("journal has %d lines", len(lines))
		}
		// Alter one byte of the third event's payload: the chain breaks there.
		lines[2] = strings.Replace(lines[2], `"seq":3`, `"seq":3 `, 1)
		bad := filepath.Join(w.dir, "tampered.jsonl")
		if err := os.WriteFile(bad, []byte(strings.Join(lines, "")), 0o644); err != nil {
			t.Fatal(err)
		}
		r := w.crucible(time.Minute, "journal", "verify", bad)
		if r.code != 1 || !strings.Contains(r.stdout, "line 3") {
			t.Fatalf("verify tampered journal: want exit 1 at line 3\n%s", r)
		}
	})
}

// TestConcurrencyBugReproducesFromSeed runs the double-booking scenario
// twice with one seed: PCT must find the bug, and the same seed must give
// the same schedules, verdicts and signatures. A failing trial then replays
// to the same signature.
func TestConcurrencyBugReproducesFromSeed(t *testing.T) {
	d := detections[indexOf("double-booking")]
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, d.calendar)
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{target(d.target)}, vars: map[string]string{"AGENT_MODE": d.defective}})

	type outcome struct {
		Verdict   model.Verdict
		Signature string
		Choices   []string
	}
	runOnce := func() (string, []outcome) {
		r := w.crucible(3*time.Minute, "run", scenarioFile(d.scenario), "--env", env, "--seed", d.seed)
		if r.code != 1 {
			t.Fatalf("want exit 1\n%s", r)
		}
		dir := w.runDirOf(r)
		var out []outcome
		for _, tr := range trialResults(t, dir, d.scenario) {
			if tr.Schedule == nil || tr.Schedule.Strategy != "pct" {
				t.Fatalf("trial %d has no pct schedule", tr.Index)
			}
			if !tr.Schedule.Reproducible {
				t.Errorf("trial %d schedule is not reproducible (a stall forced a decision)", tr.Index)
			}
			out = append(out, outcome{tr.Verdict, signatureOf(tr), tr.Schedule.Choices})
		}
		return dir, out
	}
	firstDir, first := runOnce()
	_, second := runOnce()
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("same seed, different outcomes:\nfirst  %+v\nsecond %+v", first, second)
	}
	failing := -1
	var passes int
	for i, o := range first {
		if o.Verdict == model.VerdictFail && failing < 0 {
			failing = i
		}
		if o.Verdict == model.VerdictPass {
			passes++
		}
	}
	if failing < 0 {
		t.Fatal("PCT found no double booking")
	}
	if passes == 0 {
		t.Log("every schedule double-booked; the bug is not schedule dependent under this seed")
	}

	rr := w.crucible(2*time.Minute, "replay", filepath.Join(firstDir, d.scenario, fmt.Sprint(failing)), "--env", env)
	if rr.code != 1 {
		t.Fatalf("replay of trial %d: want exit 1\n%s", failing, rr)
	}
	dir := latestReplay(t, w, rr)
	replayed := trialResults(t, dir, d.scenario)
	if len(replayed) != 1 || signatureOf(replayed[0]) != first[failing].Signature || replayed[0].Divergences != 0 {
		t.Fatalf("replay %+v does not reproduce signature %q", replayed, first[failing].Signature)
	}
	if !reflect.DeepEqual(replayed[0].Schedule.Choices, first[failing].Choices) {
		t.Errorf("replayed schedule %v, recorded %v", replayed[0].Schedule.Choices, first[failing].Choices)
	}
}

func indexOf(scenario string) int {
	for i, d := range detections {
		if d.scenario == scenario {
			return i
		}
	}
	panic("no detection " + scenario)
}
