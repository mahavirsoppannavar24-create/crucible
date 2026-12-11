package cli

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/dist"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/report"
	"github.com/crucible-verify/crucible/internal/runner"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/store/rundir"
	"github.com/crucible-verify/crucible/internal/telemetry"
)

type runFlags struct {
	env               string
	seed              string
	trials            int
	parallel          int
	label             string
	reports           []string
	out               string
	coordinator       string
	baseline          string
	allowInconclusive bool
}

func (a *app) runCommand() *cobra.Command {
	var f runFlags
	cmd := &cobra.Command{
		Use:   "run [paths...]",
		Short: "Run scenarios against an environment and report verdicts",
		Long: `Run executes every scenario found in the given files, directories or globs
(default: the project's spec.scenarios) against one environment.

Locally the run is written to a run directory under the project's run
directory (CRUCIBLE_RUN_DIR, default .crucible/runs). With --coordinator (or
CRUCIBLE_COORDINATOR_URL) the run is submitted to a coordinator, executed by
its workers, and the report is built from the coordinator's results.

Reports (json, junit, markdown) are written into the run directory, or into
--out. The exit code reflects the verdicts: 0 pass, 1 fail or regression
against --baseline, 5 inconclusive (0 with --allow-inconclusive).`,
		RunE: func(cmd *cobra.Command, args []string) error { return a.run(cmd.Context(), f, args) },
	}
	fl := cmd.Flags()
	fl.StringVarP(&f.env, "env", "e", "", "environment name (in the project's environments directory) or file")
	fl.StringVar(&f.seed, "seed", "", "run seed, decimal or 0x-hex (default: random, recorded in the run)")
	fl.IntVar(&f.trials, "trials", 0, "override trials.count of every scenario")
	fl.IntVar(&f.parallel, "parallel", 0, "override trials.parallel of every scenario (local runs)")
	fl.StringVar(&f.label, "label", "", "label recorded with the run, for listing and comparison")
	fl.StringSliceVar(&f.reports, "report", nil, "report formats: json, junit, markdown (default: the project's reports.formats)")
	fl.StringVar(&f.out, "out", "", "directory for the reports (default: the run directory)")
	fl.StringVar(&f.coordinator, "coordinator", "", "coordinator URL for a distributed run (env CRUCIBLE_COORDINATOR_URL)")
	fl.StringVar(&f.baseline, "baseline", "", "baseline to compare with: a run directory, a report.json or a run id")
	fl.BoolVar(&f.allowInconclusive, "allow-inconclusive", false, "exit 0 instead of 5 when a scenario is inconclusive")
	return cmd
}

func (a *app) actor() string {
	u := a.io.Getenv("USER")
	if u == "" {
		u = a.io.Getenv("USERNAME")
	}
	if u == "" {
		return "cli"
	}
	return "cli:" + u
}

func (a *app) run(ctx context.Context, f runFlags, args []string) error {
	if f.trials < 0 || f.parallel < 0 {
		return usageErr("--trials and --parallel must not be negative")
	}
	var runSeed seed.Seed
	if f.seed != "" {
		s, err := seed.Parse(f.seed)
		if err != nil {
			return errs.Wrap(errs.KindUsage, "cli", err, "invalid --seed")
		}
		runSeed = s
	}
	formats := f.reports
	if len(formats) == 0 {
		formats = a.settings.Project.Spec.Reports.Formats
	}
	formats, err := parseFormats(formats)
	if err != nil {
		return err
	}
	l, err := a.loadSpecs(f.env, args)
	if err != nil {
		return err
	}
	a.printWarnings(l.warnings)

	// The baseline is read before anything runs, so a typo in --baseline
	// does not cost a whole run.
	var baseline *report.Report
	if f.baseline != "" {
		if baseline, err = a.loadReport(ctx, f.baseline); err != nil {
			return err
		}
	}

	shutdown, err := telemetry.Setup(ctx, buildinfo.Get().Version)
	if err != nil {
		return err
	}
	defer func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := shutdown(sctx); err != nil {
			a.log.Warn("telemetry shutdown", "err", err)
		}
	}()

	url := a.coordinatorURL(f.coordinator)
	if url != "" {
		return a.runDistributed(ctx, f, l, runSeed, url, formats, baseline)
	}
	return a.runLocal(ctx, f, l, runSeed, formats, baseline)
}

// trialSpans turns runner progress into OpenTelemetry trial spans under the
// run span.
type trialSpans struct {
	mu    sync.Mutex
	ctx   context.Context
	spans map[string]trace.Span
}

func (t *trialSpans) progress(p runner.Progress) {
	key := fmt.Sprintf("%s/%d", p.Scenario, p.Index)
	t.mu.Lock()
	defer t.mu.Unlock()
	switch p.Kind {
	case runner.ProgressTrialStarted:
		_, sp := telemetry.StartTrial(t.ctx, p.Scenario, p.Index, 1)
		t.spans[key] = sp
	case runner.ProgressTrialFinished:
		if sp, ok := t.spans[key]; ok {
			if p.Result != nil {
				sp.SetAttributes(attribute.String("crucible.trial.verdict", string(p.Result.Verdict)))
			}
			sp.End()
			delete(t.spans, key)
		}
	}
}

func (t *trialSpans) endAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k, sp := range t.spans {
		sp.End()
		delete(t.spans, k)
	}
}

// progressPrinter prints one line per finished trial and per decision.
func (a *app) progressPrinter(p runner.Progress) {
	w := a.io.Stderr
	switch p.Kind {
	case runner.ProgressTrialFinished:
		if p.Result == nil {
			return
		}
		r := p.Result
		line := fmt.Sprintf("  %s/%d  %s  %s", p.Scenario, p.Index, a.paint(string(r.Verdict)), r.Finished.Sub(r.Started).Round(time.Millisecond))
		if sig := r.FailureSignature(); len(sig) > 0 {
			line += "  " + strings.Join(sig, " + ")
		} else if r.Reason != "" && r.Verdict != model.VerdictPass {
			line += "  " + r.Reason
		}
		fmt.Fprintln(w, a.scrub(line))
	case runner.ProgressDecision:
		extra := ""
		if p.Inconclusive {
			extra = ", inconclusive (error budget exhausted)"
		}
		fmt.Fprintf(w, "  %s: %s after %d valid trials, %d errors%s\n", p.Scenario, p.Decision, p.Observed, p.Errors, extra)
	}
}

func (a *app) runLocal(ctx context.Context, f runFlags, l *loaded, runSeed seed.Seed, formats []string, baseline *report.Report) error {
	root := a.settings.RunDir
	st, err := rundir.OpenRoot(root)
	if err != nil {
		return err
	}
	defer st.Close()

	r, err := runner.New(components(st, a.secretsProvider()), runner.Options{Logger: a.log})
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_ = r.Close(cctx)
	}()

	rctx, runSpan := telemetry.StartRun(ctx, f.label)
	spans := &trialSpans{ctx: rctx, spans: map[string]trace.Span{}}
	fmt.Fprintf(a.io.Stderr, "running %d %s against environment %s\n", len(l.scenarios), plural(len(l.scenarios), "scenario", "scenarios"), l.env.Metadata.Name)
	out, runErr := r.Run(rctx, runner.Plan{
		Project: l.project, Env: l.env, Scenarios: l.scenarios, Bundle: l.bundle,
		Seed: runSeed, Label: f.label, TrialsOverride: f.trials, ParallelOverride: f.parallel,
		Store: st, Actor: a.actor(),
		Progress: func(p runner.Progress) {
			spans.progress(p)
			a.progressPrinter(p)
		},
	})
	spans.endAll()
	if out != nil && out.Run != nil {
		runSpan.SetAttributes(attribute.String("crucible.run.id", string(out.Run.ID)))
	}
	telemetry.End(runSpan, runErr)
	if out == nil || out.Run == nil {
		// Refused or failed before the run existed: nothing to report.
		if errs.Is(runErr, errs.KindGuard) {
			fmt.Fprintf(a.io.Stderr, "audit: %s\n", a.relPath(filepath.Join(root, rundir.AuditFile)))
		}
		return runErr
	}
	// Reports are built from the store, exactly as a later `crucible
	// compare` or a rebuild would see the run, even after an interruption.
	rctx2, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	d, err := readRun(rctx2, st, out.Run.ID)
	if err != nil {
		return worstErr(runErr, err)
	}
	return a.finishReport(rctx2, d, st.Dir(), f, formats, baseline, runErr)
}

// worstErr returns the error whose exit code takes precedence.
func worstErr(a, b error) error {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if worstExit(errs.ExitCodeFor(a), errs.ExitCodeFor(b)) == errs.ExitCodeFor(b) {
		return b
	}
	return a
}

// finishReport builds, compares, writes and prints the report of a run and
// returns the exit decision.
func (a *app) finishReport(ctx context.Context, d *runData, runDir string, f runFlags, formats []string, baseline *report.Report, runErr error) error {
	return a.finishReportWith(ctx, d, runDir, f, formats, baseline, runErr, nil)
}

// finishReportWith is finishReport with the verdict exit code computed by
// verdictCode instead of report.ExitCode when it is not nil.
func (a *app) finishReportWith(ctx context.Context, d *runData, runDir string, f runFlags, formats []string, baseline *report.Report, runErr error, verdictCode func() int) error {
	rep, err := a.buildReport(d, f.allowInconclusive)
	if err != nil {
		return worstErr(runErr, err)
	}
	var cmp *report.Comparison
	if baseline != nil {
		stats := a.statistics(d)
		cmp, err = report.Compare(baseline, rep, report.CompareOptions{
			Test: stats.Compare.Test, Alpha: stats.Compare.Alpha, FDR: stats.Compare.FDR, Confidence: stats.Confidence,
		})
		if err != nil {
			return worstErr(runErr, err)
		}
		rep.Comparison = cmp
	}
	dir := f.out
	if dir == "" {
		dir = runDir
	}
	paths, werr := writeReports(rep, dir, formats)
	a.printSummary(a.io.Stdout, rep)
	for _, p := range paths {
		fmt.Fprintf(a.io.Stdout, "report: %s\n", a.relPath(p))
	}
	if runDir != "" && isRunDir(runDir) {
		fmt.Fprintf(a.io.Stdout, "run directory: %s\n", a.relPath(runDir))
	}
	_ = ctx
	code := report.ExitCode(rep, cmp, f.allowInconclusive)
	if verdictCode != nil {
		code = verdictCode()
	}
	var errCode int
	if runErr != nil {
		errCode = errs.ExitCodeFor(runErr)
	}
	if werr != nil {
		errCode = worstExit(errCode, errs.ExitCodeFor(werr))
		runErr = worstErr(runErr, werr)
	}
	final := worstExit(code, errCode)
	if runErr != nil && final == errCode {
		return exitWith(final, runErr)
	}
	return exitWith(final, nil)
}

func (a *app) runDistributed(ctx context.Context, f runFlags, l *loaded, runSeed seed.Seed, url string, formats []string, baseline *report.Report) error {
	if f.parallel > 0 {
		fmt.Fprintln(a.io.Stderr, "warning: --parallel applies to local runs; distributed parallelism is the workers' capacity")
	}
	c, err := a.client(url)
	if err != nil {
		return err
	}
	defer c.CloseIdleConnections()
	req := &dist.SubmitRequest{Label: f.label, Trials: f.trials, Actor: a.actor(), Bundle: *l.bundle}
	if f.seed != "" {
		s := runSeed
		req.Seed = &s
	}
	st, err := c.Submit(ctx, req)
	if err != nil {
		return err
	}
	id := st.Run.ID
	fmt.Fprintf(a.io.Stderr, "submitted run %s to %s\n", id, url)

	last := map[string]string{}
	final, waitErr := c.Wait(ctx, id, func(s *dist.RunStatus) {
		for _, sc := range s.Scenarios {
			// One line per change of a scenario's done count or state.
			mark := fmt.Sprintf("%d/%s", sc.Done, sc.State)
			if last[sc.Name] == mark {
				continue
			}
			last[sc.Name] = mark
			fmt.Fprintf(a.io.Stderr, "  %s: %d/%d done, %d leased, %d pending (%s%s)\n", sc.Name, sc.Done, sc.Planned, sc.Leased, sc.Pending, sc.State, decisionSuffix(sc.Decision))
		}
	})
	var runErr error
	if waitErr != nil {
		runErr = waitErr
		if ctx.Err() != nil {
			// An operator interrupt cancels the remote run as well, so its
			// workers stop instead of finishing a run nobody is waiting for.
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			if _, err := c.Cancel(cctx, id); err != nil {
				a.log.Warn("cannot cancel the run on the coordinator", "run", string(id), "err", err)
			} else {
				fmt.Fprintf(a.io.Stderr, "cancelled run %s on the coordinator\n", id)
			}
			cancel()
			runErr = errs.Wrap(errs.KindCancelled, "cli.run", ctx.Err(), "interrupted")
		}
	} else if final.Run.State == model.RunFailed {
		runErr = errs.Newf(errs.KindUnavailable, "cli.run", "run %s failed on the coordinator: %s", id, final.Run.Error)
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	d, err := readRun(rctx, c, id)
	if err != nil {
		return worstErr(runErr, err)
	}
	dir := f.out
	if dir == "" {
		dir = filepath.Join(a.settings.RunDir, string(id))
	}
	f.out = dir
	return a.finishReport(rctx, d, "", f, formats, baseline, runErr)
}

func decisionSuffix(d string) string {
	if d == "" {
		return ""
	}
	return ", " + d
}
