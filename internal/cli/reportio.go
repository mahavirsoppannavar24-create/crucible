package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/report"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

// runData is a run with its documents and results, as read from a store.
type runData struct {
	run       *model.Run
	scenarios []*spec.Scenario
	project   *spec.Project
	trials    map[string][]model.TrialResult
}

// readRun loads a run, its bundle and its trial results from r.
func readRun(ctx context.Context, r store.Reader, id ids.RunID) (*runData, error) {
	run, err := r.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	b, err := r.GetBundle(ctx, id)
	if err != nil {
		return nil, err
	}
	_, scs, project, err := b.Load()
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "cli.report", err, "the run's archived specification no longer loads")
	}
	byName := map[string]*spec.Scenario{}
	for _, sc := range scs {
		byName[sc.Metadata.Name] = sc
	}
	// Report order is the run's scenario order.
	var ordered []*spec.Scenario
	for _, ref := range run.Scenarios {
		if sc, ok := byName[ref.Name]; ok {
			ordered = append(ordered, sc)
		}
	}
	trials, err := r.ListTrials(ctx, id, "")
	if err != nil {
		return nil, err
	}
	m := map[string][]model.TrialResult{}
	for _, t := range trials {
		m[t.Scenario] = append(m[t.Scenario], t)
	}
	return &runData{run: run, scenarios: ordered, project: project, trials: m}, nil
}

// statistics returns the statistics settings a run's report is built with:
// the run's archived project when it had one, else the current settings.
func (a *app) statistics(d *runData) spec.Statistics {
	if d != nil && d.project != nil {
		return d.project.Spec.Statistics
	}
	return a.settings.Project.Spec.Statistics
}

func (a *app) buildReport(d *runData, allowInconclusive bool) (*report.Report, error) {
	return report.Build(*d.run, d.scenarios, d.trials, report.Options{
		Statistics: a.statistics(d), AllowInconclusive: allowInconclusive,
	})
}

// loadReport reads a report from a report.json file, or builds it from a
// run directory or a run id (local or on the coordinator).
func (a *app) loadReport(ctx context.Context, ref string) (*report.Report, error) {
	if st, err := os.Stat(ref); err == nil && !st.IsDir() {
		f, err := os.Open(ref)
		if err != nil {
			return nil, errs.Wrap(errs.KindUsage, "cli", err, "cannot open "+ref)
		}
		defer f.Close()
		r, err := report.ReadJSON(f)
		if err != nil {
			return nil, errs.Wrap(errs.KindUsage, "cli", err, ref+" is not a "+report.Schema+" report")
		}
		return r, nil
	} else if err == nil && st.IsDir() && !isRunDir(ref) {
		if p := filepath.Join(ref, "report.json"); fileExists(p) {
			return a.loadReport(ctx, p)
		}
	}
	src, err := a.resolveRun(ctx, ref, a.settings.CoordinatorURL)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	d, err := readRun(ctx, src.reader, src.id)
	if err != nil {
		return nil, err
	}
	return a.buildReport(d, false)
}

func fileExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && !st.IsDir()
}

// reportFiles maps format names to file names.
var reportFiles = map[string]string{
	spec.ReportJSON:     "report.json",
	spec.ReportJUnit:    "report.xml",
	spec.ReportMarkdown: "report.md",
}

// parseFormats validates a --report value or the project's formats.
func parseFormats(list []string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, f := range list {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if _, ok := reportFiles[f]; !ok {
			return nil, usageErr("report format %q is not one of json, junit, markdown", f)
		}
		if !seen[f] {
			seen[f] = true
			out = append(out, f)
		}
	}
	return out, nil
}

// writeReports writes every format into dir atomically and returns the
// paths written.
func writeReports(rep *report.Report, dir string, formats []string) ([]string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, errs.Wrap(errs.KindStore, "cli.report", err, "cannot create "+dir)
	}
	var paths []string
	for _, f := range formats {
		var buf bytes.Buffer
		var err error
		switch f {
		case spec.ReportJSON:
			err = report.WriteJSON(&buf, rep)
		case spec.ReportJUnit:
			err = report.WriteJUnit(&buf, rep)
		case spec.ReportMarkdown:
			err = report.WriteMarkdown(&buf, rep)
		}
		if err != nil {
			return paths, errs.Wrap(errs.KindInternal, "cli.report", err, "render "+f+" report")
		}
		p := filepath.Join(dir, reportFiles[f])
		if err := writeFileAtomic(p, buf.Bytes()); err != nil {
			return paths, err
		}
		paths = append(paths, p)
	}
	return paths, nil
}

func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return errs.Wrap(errs.KindStore, "cli.write", err, "cannot write "+path)
	}
	name := tmp.Name()
	_, werr := tmp.Write(data)
	if werr == nil {
		werr = tmp.Sync()
	}
	cerr := tmp.Close()
	if werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = os.Rename(name, path)
	}
	if werr != nil {
		_ = os.Remove(name)
		return errs.Wrap(errs.KindStore, "cli.write", werr, "cannot write "+path)
	}
	return nil
}

// verdictStyle colours a verdict word on terminals.
func (a *app) paint(v string) string {
	if !a.color {
		return v
	}
	switch v {
	case "pass":
		return "\x1b[32m" + v + "\x1b[0m"
	case "fail", "error", "diverged":
		return "\x1b[31m" + v + "\x1b[0m"
	case "inconclusive":
		return "\x1b[33m" + v + "\x1b[0m"
	}
	return v
}

// printSummary prints the console summary of a report.
func (a *app) printSummary(w io.Writer, rep *report.Report) {
	run := rep.Run
	fmt.Fprintf(w, "run %s  mode %s  seed %s  environment %s\n", run.ID, run.Mode, run.Seed, run.Environment)
	if run.ReplayOf != "" {
		fmt.Fprintf(w, "replay of %s\n", run.ReplayOf)
	}
	tw := newTable(w, "SCENARIO", "VERDICT", "PASS/VALID", "RATE", "INTERVAL", "TRIALS", "SIGNATURES")
	for _, sc := range rep.Scenarios {
		rate, iv := "-", "-"
		if sc.PassRate != nil {
			rate = fmt.Sprintf("%.3f", *sc.PassRate)
		}
		if sc.Interval != nil {
			iv = fmt.Sprintf("[%.3f, %.3f]", sc.Interval.Low, sc.Interval.High)
		}
		var sigs []string
		for _, g := range sc.Signatures {
			sigs = append(sigs, fmt.Sprintf("%s x%d", g.Key, g.Count))
		}
		sig := "-"
		if len(sigs) > 0 {
			sig = strings.Join(sigs, "; ")
		}
		trials := fmt.Sprintf("%d", sc.Counts.Total)
		if sc.Counts.Error > 0 || sc.Counts.Diverged > 0 {
			trials += fmt.Sprintf(" (%d error, %d diverged)", sc.Counts.Error, sc.Counts.Diverged)
		}
		tw.row(sc.Name, a.paint(string(sc.Verdict)), fmt.Sprintf("%d/%d", sc.Passes, sc.Valid), rate, iv, trials, sig)
	}
	tw.flush()
	if c := rep.Comparison; c != nil {
		fmt.Fprintf(w, "comparison with baseline %s (%s): %d %s\n", c.Baseline, c.Test, c.Regressions, plural(c.Regressions, "regression", "regressions"))
	}
	s := rep.Summary
	fmt.Fprintf(w, "verdict: %s (%d pass, %d fail, %d inconclusive, %d error, %d diverged)\n",
		a.paint(string(s.Verdict)), s.Pass, s.Fail, s.Inconclusive, s.Error, s.Diverged)
}

// table is a minimal column aligner (text/tabwriter pads colour escapes
// incorrectly, so widths are computed on the visible text).
type table struct {
	w    io.Writer
	rows [][]string
}

func newTable(w io.Writer, header ...string) *table {
	return &table{w: w, rows: [][]string{header}}
}

func (t *table) row(cells ...string) { t.rows = append(t.rows, cells) }

func visibleLen(s string) int {
	n, esc := 0, false
	for _, r := range s {
		switch {
		case r == '\x1b':
			esc = true
		case esc && r == 'm':
			esc = false
		case !esc:
			n++
		}
	}
	return n
}

func (t *table) flush() {
	var widths []int
	for _, r := range t.rows {
		for i, c := range r {
			if i >= len(widths) {
				widths = append(widths, 0)
			}
			widths[i] = max(widths[i], visibleLen(c))
		}
	}
	for _, r := range t.rows {
		var b strings.Builder
		for i, c := range r {
			b.WriteString(c)
			if i < len(r)-1 {
				b.WriteString(strings.Repeat(" ", widths[i]-visibleLen(c)+2))
			}
		}
		fmt.Fprintln(t.w, strings.TrimRight(b.String(), " "))
	}
	t.rows = nil
}

// sortedKeys returns the keys of m in order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
