package e2e

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/report"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// TestTrialsOverrideBelowSequentialMinimum: `crucible run --trials 3` on a
// sequential scenario whose minTrials (the default, 5) exceeds the override.
// The runner, the report and the coordinator derive the stopping rule
// through one function, which clamps minTrials to the budget, so the run
// executes three trials and writes a report. Three passes do not reach the
// accept boundary of p0 0.9 against p1 0.5, so the test is exhausted and the
// scenario is inconclusive (exit 5), not an invalid specification (exit 2)
// after every trial ran.
func TestTrialsOverrideBelowSequentialMinimum(t *testing.T) {
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{target("retrier")},
		vars: map[string]string{"AGENT_MODE": "keyed"}})
	src, err := os.ReadFile(filepath.Join(repoRoot, "tests", "e2e", "testdata", "distributed", "dist-keyed.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	doc := strings.Replace(string(src), "trials: {count: 8}", "trials: {count: 10, sequential: {p0: 0.9, p1: 0.5}}", 1)
	if doc == string(src) {
		t.Fatal("fixture no longer declares trials: {count: 8}")
	}
	scenario := filepath.Join(w.dir, "sequential.yaml")
	if err := os.WriteFile(scenario, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}

	r := w.crucible(2*time.Minute, "run", scenario, "--env", env, "--trials", "3", "--seed", "11")
	if r.code != 5 {
		t.Fatalf("want exit 5 (inconclusive)\n%s", r)
	}
	rep := readReport(t, w.runDirOf(r))
	if len(rep.Scenarios) != 1 {
		t.Fatalf("report has %d scenarios", len(rep.Scenarios))
	}
	s := rep.Scenarios[0]
	if s.Planned != 3 || s.Stopping.SPRT == nil || s.Stopping.SPRT.MinTrials != 3 || s.Stopping.SPRT.MaxTrials != 3 {
		t.Fatalf("planned %d, sprt %+v", s.Planned, s.Stopping.SPRT)
	}
	if s.Counts.Pass != 3 || s.Stopping.Decision != core.Exhausted || s.Verdict != report.VerdictInconclusive {
		t.Fatalf("counts %+v decision %s verdict %s (%s)", s.Counts, s.Stopping.Decision, s.Verdict, s.Reason)
	}
}
