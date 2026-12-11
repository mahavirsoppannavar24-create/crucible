package report

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
)

// WriteMarkdown writes r as GitHub-flavoured Markdown for a pull-request
// comment: a summary table with failing scenarios first, then for each
// scenario that did not pass its failure signatures with example trials and
// the commands that reproduce them, fault attribution, and the regression
// table when the report carries a comparison.
func WriteMarkdown(w io.Writer, r *Report) error {
	if r == nil {
		return errs.New(errs.KindInternal, "report.markdown", "nil report")
	}
	var b bytes.Buffer
	run := r.Run
	fmt.Fprintf(&b, "## Crucible run `%s`\n\n", run.ID)
	meta := []string{fmt.Sprintf("environment `%s`", run.Environment), fmt.Sprintf("mode %s", run.Mode), fmt.Sprintf("seed `%s`", run.Seed)}
	if run.Label != "" {
		meta = append([]string{fmt.Sprintf("label `%s`", run.Label)}, meta...)
	}
	if run.ReplayOf != "" {
		meta = append(meta, fmt.Sprintf("replay of `%s`", run.ReplayOf))
	}
	if run.Version != "" {
		meta = append(meta, "crucible "+run.Version)
	}
	b.WriteString(strings.Join(meta, " · ") + "\n\n")
	sm := r.Summary
	fmt.Fprintf(&b, "**Result: %s.** %d %s, %d %s: %s.\n\n", sm.Verdict, sm.Scenarios, plural(sm.Scenarios, "scenario", "scenarios"),
		sm.Trials, plural(sm.Trials, "trial", "trials"), countsLine(sm))

	order := make([]int, len(r.Scenarios))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, c int) int {
		return severity(r.Scenarios[c].Verdict) - severity(r.Scenarios[a].Verdict)
	})

	header := fmt.Sprintf("| Scenario | Verdict | Passed / valid | Pass rate | %s%% interval (%s) | %s | Stopping | Flake |\n",
		fmtFloat(r.Settings.Confidence*100), r.Settings.Interval, passKHeader(r.Settings.PassK))
	b.WriteString(header)
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, i := range order {
		s := &r.Scenarios[i]
		fmt.Fprintf(&b, "| %s | %s | %d / %d | %s | %s | %s | %s | %s |\n",
			cell(s.Name), verdictCell(s.Verdict), s.Passes, s.Valid, optFloat(s.PassRate), intervalCell(s, r.Settings),
			passKCell(s.PassK), stoppingCell(s), cell(string(s.Flake)))
	}
	b.WriteString("\n")

	for _, i := range order {
		s := &r.Scenarios[i]
		if s.Verdict == VerdictPass {
			continue
		}
		writeScenarioDetail(&b, r, s)
	}
	if r.Comparison != nil {
		writeComparison(&b, r.Comparison)
	}
	if _, err := w.Write(b.Bytes()); err != nil {
		return errs.Wrap(errs.KindStore, "report.markdown", err, "write markdown")
	}
	return nil
}

func countsLine(sm Summary) string {
	var parts []string
	for _, p := range []struct {
		n    int
		name string
	}{{sm.Error, "error"}, {sm.Diverged, "diverged"}, {sm.Fail, "failed"}, {sm.Inconclusive, "inconclusive"}, {sm.Pass, "passed"}} {
		if p.n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", p.n, p.name))
		}
	}
	if len(parts) == 0 {
		return "nothing to report"
	}
	return strings.Join(parts, ", ")
}

func writeScenarioDetail(b *bytes.Buffer, r *Report, s *Scenario) {
	fmt.Fprintf(b, "### %s: %s\n\n", cell(s.Name), s.Verdict)
	fmt.Fprintf(b, "%s.\n\n", s.Reason)
	fmt.Fprintf(b, "Trials: %d pass, %d fail, %d error, %d diverged, %d cancelled", s.Counts.Pass, s.Counts.Fail, s.Counts.Error, s.Counts.Diverged, s.Counts.Cancelled)
	if n := len(s.Stopping.Surplus) + len(s.Stopping.AfterGap); n > 0 {
		fmt.Fprintf(b, " (%d excluded from statistics)", n)
	}
	b.WriteString(".\n\n")
	var examples []int
	if len(s.Signatures) > 0 {
		b.WriteString("| Failure signature | Trials | Examples |\n|---|---|---|\n")
		for _, g := range s.Signatures {
			fmt.Fprintf(b, "| %s | %d | %s |\n", cell(strings.Join(g.Signature, ", ")), g.Count, joinInts(g.Examples))
			examples = append(examples, g.Examples...)
		}
		b.WriteString("\n")
	}
	for _, t := range s.Trials {
		if (t.Verdict == model.VerdictError || t.Verdict == model.VerdictDiverged) && len(examples) < DefaultMaxExamples*2 {
			examples = append(examples, t.Index)
		}
	}
	if len(examples) > 0 {
		slices.Sort(examples)
		examples = slices.Compact(examples)
		b.WriteString("Reproduce:\n\n```sh\n")
		// A schedule decided after a scheduler stall depends on timing, so
		// re-running with the seed does not reproduce it; replay forces the
		// recorded release order.
		var unseeded []int
		for _, idx := range examples {
			key := ids.TrialKey{Run: r.Run.ID, Scenario: s.Name, Index: idx}
			fmt.Fprintln(b, ReplayCommand(key.String(), r.Run.Environment))
			if slices.Contains(s.NonReproducible, idx) {
				unseeded = append(unseeded, idx)
			}
		}
		if len(unseeded) < len(examples) {
			fmt.Fprintf(b, "crucible run %s--env %s --seed %s\n", sourceArg(s), r.Run.Environment, r.Run.Seed)
		}
		if len(unseeded) > 0 {
			fmt.Fprintf(b, "# --seed does not reproduce the %s of %s %s (scheduler stall); replay %s\n",
				plural(len(unseeded), "schedule", "schedules"), plural(len(unseeded), "trial", "trials"), joinInts(unseeded), plural(len(unseeded), "it", "them"))
		}
		b.WriteString("```\n\n")
	}
	var attr []string
	for _, a := range s.FaultAttribution {
		if !a.Testable {
			continue
		}
		attr = append(attr, fmt.Sprintf("| %s | %s | %d / %d | %d / %d | %s | %s | %s |", cell(a.Rule), a.Occurrence,
			a.FiredFailures, a.Fired, a.NotFiredFailures, a.NotFired, optFloat(a.PValue), optFloat(a.QValue), attributionCell(a.Significant, a.Interpretation)))
	}
	if len(attr) > 0 {
		b.WriteString("| Fault rule | Occurrence | Failed when fired | Failed otherwise | p | q | Attribution |\n|---|---|---|---|---|---|---|\n")
		b.WriteString(strings.Join(attr, "\n") + "\n\n")
	}
}

func writeComparison(b *bytes.Buffer, c *Comparison) {
	fmt.Fprintf(b, "### Regression check against `%s`\n\n", c.Baseline)
	criterion := fmt.Sprintf("Benjamini-Hochberg q <= %s", fmtFloat(c.FDR))
	if c.FDR == 0 {
		criterion = fmt.Sprintf("p <= %s per scenario", fmtFloat(c.Alpha))
	}
	fmt.Fprintf(b, "One-sided %s test of a lower candidate pass rate; regression when %s. %d %s.\n\n",
		testName(c.Test), criterion, c.Regressions, plural(c.Regressions, "regression", "regressions"))
	rows := slices.Clone(c.Scenarios)
	slices.SortStableFunc(rows, func(x, y ScenarioComparison) int {
		if x.Regression != y.Regression {
			if x.Regression {
				return -1
			}
			return 1
		}
		return 0
	})
	fmt.Fprintf(b, "| Scenario | Baseline | Candidate | Effect (%s%% CI) | p | q | Regression |\n|---|---|---|---|---|---|---|\n", fmtFloat(c.Confidence*100))
	for _, s := range rows {
		effect := "n/a"
		if s.Effect != nil && s.EffectInterval != nil {
			effect = fmt.Sprintf("%s [%s, %s]", signed(*s.Effect), signed(s.EffectInterval.Low), signed(s.EffectInterval.High))
		}
		reg := "no"
		if s.Regression {
			reg = "**yes**"
		} else if !s.Testable {
			reg = "not tested"
		}
		fmt.Fprintf(b, "| %s | %d / %d | %d / %d | %s | %s | %s | %s |\n", cell(s.Name), s.Baseline.Passes, s.Baseline.Valid,
			s.Candidate.Passes, s.Candidate.Valid, effect, optFloat(s.PValue), optFloat(s.QValue), reg)
	}
	b.WriteString("\n")
	if len(c.OnlyBaseline) > 0 {
		fmt.Fprintf(b, "Only in the baseline (not compared): %s.\n\n", codeList(c.OnlyBaseline))
	}
	if len(c.OnlyCandidate) > 0 {
		fmt.Fprintf(b, "Only in the candidate (not compared): %s.\n\n", codeList(c.OnlyCandidate))
	}
}

func testName(t string) string {
	if t == "fisher" {
		return "Fisher exact"
	}
	return "Barnard exact"
}

func sourceArg(s *Scenario) string {
	if s.Source == "" {
		return ""
	}
	return s.Source + " "
}

func verdictCell(v Verdict) string {
	if v == VerdictPass {
		return "pass"
	}
	return "**" + string(v) + "**"
}

func intervalCell(s *Scenario, st Settings) string {
	if s.Interval == nil {
		return "n/a"
	}
	iv := fmt.Sprintf("[%s, %s]", fmtFloat(s.Interval.Low), fmtFloat(s.Interval.High))
	if s.Interval.Method != st.Interval || s.Interval.Confidence != st.Confidence {
		iv += fmt.Sprintf(" (%s%% %s)", fmtFloat(s.Interval.Confidence*100), s.Interval.Method)
	}
	return iv
}

func passKHeader(ks []int) string {
	parts := make([]string, len(ks))
	for i, k := range ks {
		parts[i] = "pass^" + strconv.Itoa(k)
	}
	return strings.Join(parts, ", ")
}

func passKCell(pk []PassK) string {
	if len(pk) == 0 {
		return "n/a"
	}
	parts := make([]string, len(pk))
	for i, p := range pk {
		parts[i] = optFloat(p.Value)
	}
	return strings.Join(parts, ", ")
}

func stoppingCell(s *Scenario) string {
	c := fmt.Sprintf("%d of %d", s.Stopping.TrialsUsed, s.Planned)
	if s.Stopping.Rule == "sprt" {
		c = fmt.Sprintf("SPRT %s at %d", s.Stopping.Decision, s.Stopping.TrialsUsed)
	}
	if e := s.Exploration; e != nil {
		state := e.Stop
		if e.Stop == ExploreComplete && !e.Complete {
			state = "inexact"
		}
		c += fmt.Sprintf("; explored %d of at most %d schedules (%s)", e.Explored, e.Budget, state)
	}
	return c
}

func attributionCell(significant bool, interp string) string {
	if significant {
		return "**" + interp + "**"
	}
	return "not significant"
}

func optFloat(p *float64) string {
	if p == nil {
		return "n/a"
	}
	return fmtFloat(*p)
}

func signed(v float64) string {
	if v > 0 {
		return "+" + fmtFloat(v)
	}
	return fmtFloat(v)
}

// cell escapes text for a Markdown table cell.
func cell(s string) string {
	if s == "" {
		return " "
	}
	s = strings.ReplaceAll(s, "|", `\|`)
	return strings.ReplaceAll(s, "\n", " ")
}

func codeList(names []string) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = "`" + n + "`"
	}
	return strings.Join(parts, ", ")
}
