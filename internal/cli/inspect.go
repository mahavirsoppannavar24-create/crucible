package cli

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/report"
	"github.com/crucible-verify/crucible/internal/spec"
)

func (a *app) explainCommand() *cobra.Command {
	var format string
	cmd := &cobra.Command{
		Use:   "explain <run>/<scenario>/<index>",
		Short: "Explain one trial as a timeline with its evidence",
		Long: `Explain reads one trial's journal and prints what happened in journal order:
setup, sessions, every exchange with its fault, delivery and commitment,
scheduling decisions, claims, probe snapshots and deltas, failed assertions
with the values of their operands, analyzer findings with their evidence
exchanges, and the commands that reproduce the trial.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error { return a.explain(cmd.Context(), args[0], format) },
	}
	cmd.Flags().StringVar(&format, "format", report.FormatText, "output format: text, markdown or json")
	return cmd
}

func (a *app) explain(ctx context.Context, arg, format string) error {
	switch format {
	case report.FormatText, report.FormatMarkdown, report.FormatJSON:
	default:
		return usageErr("--format %q is not one of text, markdown, json", format)
	}
	ref, err := a.parseTrialRef(arg, 2)
	if err != nil {
		return err
	}
	if ref.scenario == "" || ref.index < 0 {
		return errs.Newf(errs.KindUsage, "cli", "explain needs <run>/<scenario>/<index>, got %q", arg)
	}
	src, err := a.resolveRun(ctx, ref.run, a.settings.CoordinatorURL)
	if err != nil {
		return err
	}
	defer src.Close()
	b, err := src.reader.GetBundle(ctx, src.id)
	if err != nil {
		return err
	}
	doc, ok := b.Scenario(ref.scenario)
	if !ok {
		var names []string
		for _, d := range b.Scenarios {
			names = append(names, d.Name)
		}
		return errs.Newf(errs.KindNotFound, "cli", "run %s has no scenario %q (scenarios: %v)", src.id, ref.scenario, names)
	}
	env, _, project, err := b.Load()
	if err != nil {
		return errs.Wrap(errs.KindStore, "cli", err, "the run's archived specification no longer loads")
	}
	sc, err := spec.ParseScenario(doc.Path, doc.Bytes, project)
	if err != nil {
		return errs.Wrap(errs.KindStore, "cli", err, "the run's archived scenario no longer loads")
	}
	trials, err := src.reader.ListTrials(ctx, src.id, ref.scenario)
	if err != nil {
		return err
	}
	for _, t := range trials {
		if t.Index != ref.index {
			continue
		}
		tr, err := loadTrace(ctx, src.reader.Blobs(), t)
		if err != nil {
			return err
		}
		if err := tr.Classify(sc.Spec.Operations); err != nil {
			return errs.Wrap(errs.KindInvalidSpec, "cli", err, "classify exchanges")
		}
		out, err := report.Explain(t, tr, sc, env.Metadata.Name, format)
		if err != nil {
			return err
		}
		_, err = a.io.Stdout.Write(out)
		return err
	}
	return errs.Newf(errs.KindNotFound, "cli", "run %s has no recorded trial %s/%d", src.id, ref.scenario, ref.index).
		WithHint("`crucible runs show " + string(src.id) + "` lists the recorded trials")
}

type compareFlags struct {
	test   string
	alpha  float64
	fdr    float64
	format string
}

func (a *app) compareCommand() *cobra.Command {
	var f compareFlags
	cmd := &cobra.Command{
		Use:   "compare <baseline> <candidate>",
		Short: "Test a candidate run against a baseline for regressions",
		Long: `Compare tests every scenario present in both runs for a drop in pass rate with
a one-sided exact test (Barnard by default, or Fisher), reports the effect
size with Newcombe's interval, and controls the false discovery rate across
scenarios with Benjamini-Hochberg. Each argument is a run directory, a
report.json, or a run id (local or on the coordinator). Exit 1 when a
regression is detected.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.compare(cmd.Context(), f, args[0], args[1], cmd.Flags().Changed("alpha"), cmd.Flags().Changed("fdr"))
		},
	}
	fl := cmd.Flags()
	fl.StringVar(&f.test, "test", "", "barnard or fisher (default: the project's statistics.compare.test)")
	fl.Float64Var(&f.alpha, "alpha", 0, "per-scenario significance level, used when --fdr is 0")
	fl.Float64Var(&f.fdr, "fdr", 0, "Benjamini-Hochberg false discovery rate (default: the project's statistics.compare.fdr)")
	fl.StringVar(&f.format, "format", "text", "output format: text or json")
	return cmd
}

func (a *app) compare(ctx context.Context, f compareFlags, baseRef, candRef string, alphaSet, fdrSet bool) error {
	if f.format != "text" && f.format != "json" {
		return usageErr("--format %q is not one of text, json", f.format)
	}
	st := a.settings.Project.Spec.Statistics
	opts := report.CompareOptions{Test: st.Compare.Test, Alpha: st.Compare.Alpha, FDR: st.Compare.FDR, Confidence: st.Confidence}
	if f.test != "" {
		if f.test != "barnard" && f.test != "fisher" {
			return usageErr("--test %q is not one of barnard, fisher", f.test)
		}
		opts.Test = f.test
	}
	if alphaSet {
		if f.alpha <= 0 || f.alpha >= 1 {
			return usageErr("--alpha must be in (0, 1)")
		}
		opts.Alpha = f.alpha
	}
	if fdrSet {
		if f.fdr < 0 || f.fdr >= 1 {
			return usageErr("--fdr must be in [0, 1)")
		}
		opts.FDR = f.fdr
	}
	base, err := a.loadReport(ctx, baseRef)
	if err != nil {
		return err
	}
	cand, err := a.loadReport(ctx, candRef)
	if err != nil {
		return err
	}
	cmp, err := report.Compare(base, cand, opts)
	if err != nil {
		return err
	}
	if f.format == "json" {
		enc := json.NewEncoder(a.io.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(cmp); err != nil {
			return err
		}
	} else {
		a.printComparison(cmp)
	}
	return exitWith(report.ExitCode(nil, cmp, false), nil)
}

func (a *app) printComparison(c *report.Comparison) {
	w := a.io.Stdout
	fmt.Fprintf(w, "baseline %s  candidate %s  test %s  fdr %g  alpha %g\n", c.Baseline, c.Candidate, c.Test, c.FDR, c.Alpha)
	tw := newTable(w, "SCENARIO", "BASELINE", "CANDIDATE", "EFFECT", "INTERVAL", "P", "Q", "REGRESSION")
	num := func(p *float64, f string) string {
		if p == nil {
			return "-"
		}
		return fmt.Sprintf(f, *p)
	}
	for _, s := range c.Scenarios {
		iv := "-"
		if s.EffectInterval != nil {
			iv = fmt.Sprintf("[%+.3f, %+.3f]", s.EffectInterval.Low, s.EffectInterval.High)
		}
		reg := "no"
		if s.Regression {
			reg = "yes"
			if a.color {
				reg = "\x1b[31myes\x1b[0m"
			}
		} else if !s.Testable {
			reg = "untestable"
		}
		tw.row(s.Name, fmt.Sprintf("%d/%d", s.Baseline.Passes, s.Baseline.Valid), fmt.Sprintf("%d/%d", s.Candidate.Passes, s.Candidate.Valid),
			num(s.Effect, "%+.3f"), iv, num(s.PValue, "%.4f"), num(s.QValue, "%.4f"), reg)
	}
	tw.flush()
	for _, n := range c.OnlyBaseline {
		fmt.Fprintf(w, "only in baseline: %s\n", n)
	}
	for _, n := range c.OnlyCandidate {
		fmt.Fprintf(w, "only in candidate: %s\n", n)
	}
	fmt.Fprintf(w, "%d %s\n", c.Regressions, plural(c.Regressions, "regression", "regressions"))
}
