package report

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
)

// JUnit XML as consumed by common CI systems (the Ant/Surefire dialect):
// <testsuites> of <testsuite>s of <testcase>s, each with at most one
// <failure>, <error> or <skipped> child.
type junitSuites struct {
	XMLName  xml.Name     `xml:"testsuites"`
	Name     string       `xml:"name,attr"`
	Tests    int          `xml:"tests,attr"`
	Failures int          `xml:"failures,attr"`
	Errors   int          `xml:"errors,attr"`
	Skipped  int          `xml:"skipped,attr"`
	Time     string       `xml:"time,attr"`
	Suites   []junitSuite `xml:"testsuite"`
}

type junitSuite struct {
	Name       string          `xml:"name,attr"`
	Tests      int             `xml:"tests,attr"`
	Failures   int             `xml:"failures,attr"`
	Errors     int             `xml:"errors,attr"`
	Skipped    int             `xml:"skipped,attr"`
	Time       string          `xml:"time,attr"`
	Timestamp  string          `xml:"timestamp,attr,omitempty"`
	Properties []junitProperty `xml:"properties>property"`
	Cases      []junitCase     `xml:"testcase"`
}

type junitProperty struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type junitCase struct {
	Name      string        `xml:"name,attr"`
	Classname string        `xml:"classname,attr"`
	Time      string        `xml:"time,attr"`
	Failure   *junitOutcome `xml:"failure"`
	Error     *junitOutcome `xml:"error"`
	Skipped   *junitSkipped `xml:"skipped"`
	SystemOut string        `xml:"system-out,omitempty"`
}

type junitOutcome struct {
	Message string `xml:"message,attr"`
	Type    string `xml:"type,attr"`
	Text    string `xml:",chardata"`
}

type junitSkipped struct {
	Message string `xml:"message,attr"`
}

// StatisticalCaseName names the scenario-level testcase that carries the
// statistical verdict.
const StatisticalCaseName = "statistical verdict"

// WriteJUnit writes r as JUnit XML: one testsuite per scenario, one
// testcase per recorded trial, plus one scenario-level testcase carrying
// the statistical verdict.
//
// Trial testcases report what happened to that trial: fail is a <failure>
// whose message is the reason and failure signature, error and diverged
// are <error>s, cancelled is <skipped>. Surplus and after-gap trials, which
// the verdict does not use, are <skipped> with their outcome in the
// message, so CI dashboards do not count a failure the statistics ignored.
// The statistical testcase is a <failure> for fail, an <error> for error
// and diverged, and <skipped> for inconclusive; the process exit code, not
// the XML, decides whether inconclusive breaks the build.
func WriteJUnit(w io.Writer, r *Report) error {
	if r == nil {
		return errs.New(errs.KindInternal, "report.junit", "nil report")
	}
	doc := junitSuites{Name: "crucible " + string(r.Run.ID)}
	var total time.Duration
	for i := range r.Scenarios {
		s := &r.Scenarios[i]
		suite := junitSuite{
			Name: s.Name,
			Properties: []junitProperty{
				{"run", string(r.Run.ID)}, {"seed", r.Run.Seed.String()}, {"environment", r.Run.Environment},
				{"mode", string(r.Run.Mode)}, {"verdict", string(s.Verdict)}, {"reason", s.Reason},
			},
		}
		if e := s.Exploration; e != nil {
			suite.Properties = append(suite.Properties,
				junitProperty{"exploration.explored", strconv.Itoa(e.Explored)}, junitProperty{"exploration.budget", strconv.Itoa(e.Budget)},
				junitProperty{"exploration.stop", e.Stop}, junitProperty{"exploration.complete", strconv.FormatBool(e.Complete)})
		}
		if r.Run.Started != nil {
			suite.Timestamp = r.Run.Started.UTC().Format("2006-01-02T15:04:05")
		}
		var suiteTime time.Duration
		for _, t := range s.Trials {
			c := junitCase{Name: fmt.Sprintf("trial %d", t.Index), Classname: s.Name, Time: seconds(t.DurationMS)}
			suiteTime += time.Duration(t.DurationMS) * time.Millisecond
			key := ids.TrialKey{Run: r.Run.ID, Scenario: s.Name, Index: t.Index}.String()
			c.SystemOut = trialSystemOut(t, key, r.Run.Environment)
			excluded := t.Stats == StatsSurplus || t.Stats == StatsAfterGap
			switch {
			case excluded:
				msg := "surplus trial after the stopping decision"
				if t.Stats == StatsAfterGap {
					msg = "trial after a missing lower trial index"
				}
				detail := t.Reason
				if len(t.Signature) > 0 {
					detail = trialMessage(t)
				}
				c.Skipped = &junitSkipped{Message: fmt.Sprintf("%s; excluded from statistics; verdict %s%s", msg, t.Verdict, suffix(detail))}
			case t.Verdict == model.VerdictFail:
				c.Failure = &junitOutcome{Message: trialMessage(t), Type: "fail", Text: failureText(t)}
			case t.Verdict == model.VerdictError:
				c.Error = &junitOutcome{Message: trialMessage(t), Type: "error", Text: failureText(t)}
			case t.Verdict == model.VerdictDiverged:
				c.Error = &junitOutcome{Message: trialMessage(t), Type: "diverged", Text: failureText(t)}
			case t.Verdict == model.VerdictCancelled:
				c.Skipped = &junitSkipped{Message: "cancelled" + suffix(t.Reason)}
			}
			suite.Cases = append(suite.Cases, c)
		}
		sc := junitCase{Name: StatisticalCaseName, Classname: s.Name, Time: seconds(suiteTime.Milliseconds()), SystemOut: scenarioSystemOut(s)}
		switch s.Verdict {
		case VerdictFail:
			sc.Failure = &junitOutcome{Message: s.Reason, Type: "fail", Text: signaturesText(s)}
		case VerdictError, VerdictDiverged:
			sc.Error = &junitOutcome{Message: s.Reason, Type: string(s.Verdict), Text: signaturesText(s)}
		case VerdictInconclusive:
			sc.Skipped = &junitSkipped{Message: "inconclusive: " + s.Reason}
		}
		suite.Cases = append(suite.Cases, sc)
		for _, c := range suite.Cases {
			suite.Tests++
			switch {
			case c.Failure != nil:
				suite.Failures++
			case c.Error != nil:
				suite.Errors++
			case c.Skipped != nil:
				suite.Skipped++
			}
		}
		suite.Time = seconds(suiteTime.Milliseconds())
		total += suiteTime
		doc.Tests += suite.Tests
		doc.Failures += suite.Failures
		doc.Errors += suite.Errors
		doc.Skipped += suite.Skipped
		doc.Suites = append(doc.Suites, suite)
	}
	doc.Time = seconds(total.Milliseconds())
	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	enc := xml.NewEncoder(&buf)
	enc.Indent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return errs.Wrap(errs.KindInternal, "report.junit", err, "encode junit")
	}
	buf.WriteByte('\n')
	if _, err := w.Write(buf.Bytes()); err != nil {
		return errs.Wrap(errs.KindStore, "report.junit", err, "write junit")
	}
	return nil
}

func seconds(ms int64) string { return strconv.FormatFloat(float64(ms)/1000, 'f', 3, 64) }

// trialMessage is the one-line failure message: reason plus signature.
func trialMessage(t Trial) string {
	msg := t.Reason
	if msg == "" {
		msg = t.Error
	}
	if msg == "" {
		msg = string(t.Verdict)
	}
	if len(t.Signature) > 0 {
		msg += " [" + strings.Join(t.Signature, ", ") + "]"
	}
	return msg
}

func failureText(t Trial) string {
	var b strings.Builder
	if t.Error != "" {
		fmt.Fprintf(&b, "error: %s\n", t.Error)
	}
	if len(t.Signature) > 0 {
		fmt.Fprintf(&b, "signature: %s\n", strings.Join(t.Signature, " + "))
	}
	if len(t.FaultsFired) > 0 {
		fmt.Fprintf(&b, "faults fired: %s\n", strings.Join(t.FaultsFired, ", "))
	}
	if t.Divergences > 0 {
		fmt.Fprintf(&b, "divergences: %d\n", t.Divergences)
	}
	return b.String()
}

func trialSystemOut(t Trial, key, environment string) string {
	out := fmt.Sprintf("trial %s seed %s attempt %d\nreplay: %s\nexplain: crucible explain %s\n",
		key, t.Seed, t.Attempt, ReplayCommand(key, environment), key)
	if t.ScheduleReproducible != nil && !*t.ScheduleReproducible {
		out += "schedule: decided after a scheduler stall; the seed does not reproduce it, replay does\n"
	}
	return out
}

func scenarioSystemOut(s *Scenario) string {
	var b strings.Builder
	fmt.Fprintf(&b, "verdict %s: %s\n", s.Verdict, s.Reason)
	fmt.Fprintf(&b, "valid %d, passes %d", s.Valid, s.Passes)
	if s.Interval != nil {
		fmt.Fprintf(&b, ", %s%% %s interval [%s, %s]", fmtFloat(s.Interval.Confidence*100), s.Interval.Method, fmtFloat(s.Interval.Low), fmtFloat(s.Interval.High))
	}
	fmt.Fprintf(&b, "\nstopping: %s rule, decision %s after %d trials\n", s.Stopping.Rule, s.Stopping.Decision, s.Stopping.TrialsUsed)
	if s.Unfinished > 0 {
		fmt.Fprintf(&b, "unfinished: %d\n", s.Unfinished)
	}
	if e := s.Exploration; e != nil {
		fmt.Fprintf(&b, "exploration: %d of at most %d schedules, stop %s, complete %t: %s\n", e.Explored, e.Budget, e.Stop, e.Complete, e.Reason)
	}
	return b.String()
}

func signaturesText(s *Scenario) string {
	var b strings.Builder
	for _, g := range s.Signatures {
		fmt.Fprintf(&b, "%d x %s (trials %s)\n", g.Count, g.Key, joinInts(g.Examples))
	}
	return b.String()
}

func suffix(s string) string {
	if s == "" {
		return ""
	}
	return ": " + s
}

func joinInts(v []int) string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = strconv.Itoa(x)
	}
	return strings.Join(parts, ", ")
}
