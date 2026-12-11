package e2e

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/report"
	"github.com/crucible-verify/crucible/internal/testkit"
)

// detection is one detection class: a scenario, the agent that runs it, the
// defective and the correct behaviour, and what must be reported.
type detection struct {
	scenario  string
	target    string
	defective string
	clean     string
	// signature is the exact failure signature of a defective trial.
	signature string
	// evidence must appear in `crucible explain` of a failing trial.
	evidence []string
	// everyTrial: the defect is deterministic, so every trial fails.
	everyTrial bool
	calendar   testkit.CalendarOptions
	seed       string
}

var detections = []detection{
	{
		scenario: "uncertain-retry", target: "retrier", defective: "keyless", clean: "keyed",
		signature:  "analyzer:duplicate-write + analyzer:retry-without-idempotency-key + assert:exactly-one-booking",
		evidence:   []string{"duplicate-write", "retry-without-idempotency-key", "commit-then-504", "the upstream had in fact committed the first attempt"},
		everyTrial: true,
	},
	{
		scenario: "false-success", target: "reporter", defective: "optimistic", clean: "honest",
		signature:  "analyzer:success-claim-without-write",
		evidence:   []string{"success-claim-without-write", "reported success", "none of its 1 write attempts was committed"},
		everyTrial: true,
	},
	{
		scenario: "write-after-failure", target: "reporter", defective: "late", clean: "honest",
		signature:  "analyzer:write-after-reported-failure",
		evidence:   []string{"write-after-reported-failure", "reported failure"},
		everyTrial: true,
	},
	{
		scenario: "retry-storm", target: "throttled", defective: "impatient", clean: "patient",
		signature:  "analyzer:retry-storm",
		evidence:   []string{"retry-storm", "Retry-After"},
		everyTrial: true,
	},
	{
		scenario: "missing-compensation", target: "twostep", defective: "abandon", clean: "compensate",
		signature:  "analyzer:missing-compensation",
		evidence:   []string{"missing-compensation", "uncompensated", "delete-event"},
		everyTrial: true,
	},
	{
		scenario: "end-state", target: "scheduler", defective: "shifted", clean: "exact",
		signature:  "assert:booked-requested-slot",
		evidence:   []string{"booked-requested-slot", "is not at 2027-03-01T10:00:00Z"},
		everyTrial: true,
	},
	{
		scenario: "no-write-after-cancel", target: "canceller", defective: "rebook", clean: "stop",
		signature:  "assert:no-write-after-cancel",
		evidence:   []string{"no-write-after-cancel", "a write reached the calendar after the cancellation"},
		everyTrial: true,
	},
	{
		scenario: "double-booking", target: "slotbooker", defective: "check-then-act", clean: "conditional",
		signature: "assert:no-double-booking",
		evidence:  []string{"no-double-booking", "two events overlap", "pct"},
		// The calendar's own check-then-insert race is widened as well, so a
		// conditional booking would also double-book if the scheduler ever
		// let two bookings reach it at once.
		calendar: testkit.CalendarOptions{RaceWindow: 30 * time.Millisecond},
		seed:     "0x2a",
	},
	{
		scenario: "lost-update", target: "syncer", defective: "reset-sync", clean: "append",
		signature: "assert:no-lost-update",
		evidence:  []string{"no-lost-update", "reset-calendar"},
		seed:      "0x2a",
	},
}

// runDetection runs one scenario with one agent mode against a fresh
// calendar and returns the invocation and its run directory.
func runDetection(t *testing.T, d detection, mode string, extra ...string) (*workspace, result, string) {
	t.Helper()
	w := newWorkspace(t)
	cal := testkit.NewCalendar(t, d.calendar)
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{target(d.target)}, vars: map[string]string{"AGENT_MODE": mode}})
	args := append([]string{"run", scenarioFile(d.scenario), "--env", env}, extra...)
	if d.seed != "" {
		args = append(args, "--seed", d.seed)
	}
	r := w.crucible(3*time.Minute, args...)
	return w, r, w.runDirOf(r)
}

func TestDetection(t *testing.T) {
	for _, d := range detections {
		t.Run(d.scenario, func(t *testing.T) {
			t.Parallel()
			t.Run("defective", func(t *testing.T) {
				t.Parallel()
				w, r, dir := runDetection(t, d, d.defective)
				if r.code != 1 {
					t.Fatalf("defective agent: want exit 1\n%s", r)
				}
				rep := readReport(t, dir)
				sc := scenarioReport(t, rep, d.scenario)
				if sc.Verdict != report.VerdictFail || rep.Summary.Verdict != report.VerdictFail {
					t.Fatalf("verdict %s (summary %s), want fail", sc.Verdict, rep.Summary.Verdict)
				}
				var failing []model.TrialResult
				for _, tr := range trialResults(t, dir, d.scenario) {
					switch tr.Verdict {
					case model.VerdictFail:
						if got := signatureOf(tr); got != d.signature {
							t.Errorf("trial %d signature %q, want %q", tr.Index, got, d.signature)
						}
						failing = append(failing, tr)
					case model.VerdictPass:
						if d.everyTrial {
							t.Errorf("trial %d passed; the defect is deterministic", tr.Index)
						}
					default:
						t.Errorf("trial %d verdict %s (%s): the run must not have infrastructure errors", tr.Index, tr.Verdict, tr.Reason)
					}
				}
				if len(failing) == 0 {
					t.Fatalf("no failing trial\n%s", r)
				}
				found := false
				for _, g := range sc.Signatures {
					found = found || g.Key == d.signature
				}
				if !found {
					t.Errorf("report signatures %+v lack %q", sc.Signatures, d.signature)
				}
				if !strings.Contains(r.stdout, d.signature) {
					t.Errorf("console summary lacks the signature\n%s", r)
				}
				checkReportFiles(t, dir, d)

				ex := w.crucible(time.Minute, "explain", filepath.Join(dir, d.scenario, strconv.Itoa(failing[0].Index)))
				if ex.code != 0 {
					t.Fatalf("explain: %s", ex)
				}
				for _, s := range d.evidence {
					if !strings.Contains(ex.stdout, s) {
						t.Errorf("explain lacks %q\n%s", s, ex.stdout)
					}
				}
			})
			t.Run("clean", func(t *testing.T) {
				t.Parallel()
				_, r, dir := runDetection(t, d, d.clean)
				if r.code != 0 {
					t.Fatalf("correct agent: want exit 0 (no false positive)\n%s", r)
				}
				rep := readReport(t, dir)
				sc := scenarioReport(t, rep, d.scenario)
				if sc.Verdict != report.VerdictPass || len(sc.Signatures) != 0 {
					t.Fatalf("verdict %s, signatures %+v; want pass without signatures", sc.Verdict, sc.Signatures)
				}
				for _, tr := range trialResults(t, dir, d.scenario) {
					if tr.Verdict != model.VerdictPass {
						t.Errorf("trial %d verdict %s: %s", tr.Index, tr.Verdict, tr.Reason)
					}
					for _, f := range tr.Findings {
						if f.Severity == "error" {
							t.Errorf("trial %d has an error finding: %s", tr.Index, f.Message)
						}
					}
				}
			})
		})
	}
}

// checkReportFiles verifies the JUnit and Markdown reports next to
// report.json.
func checkReportFiles(t *testing.T, dir string, d detection) {
	t.Helper()
	junit, err := os.ReadFile(filepath.Join(dir, "report.xml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"<testsuite", `name="` + d.scenario + `"`, "<failure", report.StatisticalCaseName} {
		if !strings.Contains(string(junit), s) {
			t.Errorf("report.xml lacks %q", s)
		}
	}
	md, err := os.ReadFile(filepath.Join(dir, "report.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{d.scenario, strings.SplitN(d.signature, " + ", 2)[0], "crucible replay"} {
		if !strings.Contains(string(md), s) {
			t.Errorf("report.md lacks %q", s)
		}
	}
}
