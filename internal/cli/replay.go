package cli

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/runner"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
	"github.com/crucible-verify/crucible/internal/store/rundir"
	"github.com/crucible-verify/crucible/internal/trace"
)

type replayFlags struct {
	pacing        string
	reports       []string
	out           string
	env           string
	trustRecorded bool
}

func (a *app) replayCommand() *cobra.Command {
	var f replayFlags
	cmd := &cobra.Command{
		Use:   "replay <run>[/<scenario>[/<index>]]",
		Short: "Re-run recorded trials against their recordings",
		Long: `Replay re-executes recorded trials: the agent runs again, but every upstream
response, injected fault, interleaving decision and probe snapshot comes from
the recording. Setup and teardown do not run and no system of record is
contacted. A request that does not match the recording aborts the trial as
diverged and the command exits 6.

A run directory is untrusted input: replay runs the target and plugins of the
local environment given by --env (upstream declarations, scenarios and
redaction come from the recording), or, with --trust-recorded-target, the
ones recorded in the bundle, after you have reviewed them. Without either,
replay refuses (exit 3) and lists what the bundle would run. The decision is
written to the audit log (action replay-target).

Claims from llm and plugin extractors are taken from the recording; cel
claims are evaluated again.

<run> is a run directory path or a run id (under the local run directory, or
on the coordinator when CRUCIBLE_COORDINATOR_URL is set). Without a scenario
every completed trial of the run is replayed.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error { return a.replay(cmd.Context(), f, args[0]) },
	}
	fl := cmd.Flags()
	fl.StringVar(&f.pacing, "pacing", core.PacingOriginal, "streamed responses: original (recorded timing) or fast")
	fl.StringSliceVar(&f.reports, "report", nil, "report formats: json, junit, markdown (default: the project's reports.formats)")
	fl.StringVar(&f.out, "out", "", "directory for the reports (default: the replay's run directory)")
	fl.StringVarP(&f.env, "env", "e", "", "local environment (name in the project's environments directory, or file) that supplies the target and plugins")
	fl.BoolVar(&f.trustRecorded, "trust-recorded-target", false, "run the target and plugins recorded in the bundle (review them first)")
	return cmd
}

func (a *app) replay(ctx context.Context, f replayFlags, arg string) error {
	if f.pacing != core.PacingOriginal && f.pacing != core.PacingFast {
		return usageErr("--pacing %q is not one of original, fast", f.pacing)
	}
	if f.env != "" && f.trustRecorded {
		return usageErr("--env and --trust-recorded-target are exclusive: the target comes either from a local environment or from the recording")
	}
	// The project's defaultEnvironment is never used implicitly: which
	// target a replay executes must be the operator's explicit choice.
	var localEnv *spec.Environment
	if f.env != "" {
		path, err := a.settings.EnvironmentPath(f.env)
		if err != nil {
			return err
		}
		if localEnv, err = spec.LoadEnvironmentFile(path); err != nil {
			return err
		}
	}
	formats := f.reports
	if len(formats) == 0 {
		formats = a.settings.Project.Spec.Reports.Formats
	}
	formats, err := parseFormats(formats)
	if err != nil {
		return err
	}
	ref, err := a.parseTrialRef(arg, 2)
	if err != nil {
		return err
	}
	src, err := a.resolveRun(ctx, ref.run, a.settings.CoordinatorURL)
	if err != nil {
		return err
	}
	defer src.Close()

	st, err := rundir.OpenRoot(a.settings.RunDir)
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

	out, runErr := r.Replay(ctx, runner.ReplayPlan{
		Source: src.reader, RunID: src.id, Scenario: ref.scenario, Index: ref.index, Pacing: f.pacing,
		Environment: localEnv, TrustRecorded: f.trustRecorded,
		Store: st, Actor: a.actor(), Progress: a.progressPrinter,
	})
	if out == nil || out.Run == nil {
		return runErr
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	for _, k := range out.Skipped {
		fmt.Fprintf(a.io.Stderr, "skipped %s: its recording did not complete\n", k)
	}
	if err := a.printReplayComparison(rctx, src.reader, st, out); err != nil {
		a.log.Warn("cannot compare replay with the recording", "err", err)
	}
	d, err := readRun(rctx, st, out.Run.ID)
	if err != nil {
		return worstErr(runErr, err)
	}
	// A replay is judged trial by trial: it reproduces a selection of
	// recorded trials, often a single one, so the scenario statistics of
	// the replay run (which consume trials in index order from index 0) do
	// not describe it.
	return a.finishReportWith(rctx, d, st.Dir(), runFlags{reports: formats, out: f.out}, formats, nil, runErr,
		func() int { return replayExitCode(out) })
}

// replayExitCode maps replayed trial verdicts to the exit code with the
// documented precedence: error 4 > diverged 6 > fail 1 > pass 0. A replay
// that replayed nothing is a usage error.
func replayExitCode(out *runner.Outcome) int {
	code, n := errs.ExitOK, 0
	for _, ts := range out.Trials {
		for _, t := range ts {
			n++
			switch t.Verdict {
			case model.VerdictError:
				code = worstExit(code, errs.ExitInfrastructure)
			case model.VerdictDiverged:
				code = worstExit(code, errs.ExitDiverged)
			case model.VerdictFail:
				code = worstExit(code, errs.ExitVerificationFailed)
			case model.VerdictCancelled:
				code = worstExit(code, errs.ExitInterrupted)
			}
		}
	}
	if n == 0 {
		return errs.ExitUsage
	}
	return code
}

// printReplayComparison prints, per replayed trial, whether it reproduced
// the recorded verdict and failure signature, and the diffs of every
// divergence.
func (a *app) printReplayComparison(ctx context.Context, source store.Reader, replayed store.Reader, out *runner.Outcome) error {
	w := a.io.Stdout
	original := map[string]model.TrialResult{}
	for _, name := range sortedKeys(out.Trials) {
		for _, t := range out.Trials[name] {
			if t.ReplayOf == nil {
				continue
			}
			if _, ok := original[t.ReplayOf.String()]; !ok {
				ts, err := source.ListTrials(ctx, t.ReplayOf.Run, t.ReplayOf.Scenario)
				if err != nil {
					return err
				}
				for _, o := range ts {
					original[o.Key().String()] = o
				}
			}
		}
	}
	for _, name := range sortedKeys(out.Trials) {
		for _, t := range out.Trials[name] {
			if t.ReplayOf == nil {
				continue
			}
			o, ok := original[t.ReplayOf.String()]
			sig, osig := strings.Join(t.FailureSignature(), " + "), ""
			status := "reproduced"
			if ok {
				osig = strings.Join(o.FailureSignature(), " + ")
				if o.Verdict != t.Verdict || osig != sig {
					status = "different outcome"
				}
			}
			if t.Verdict == model.VerdictDiverged {
				status = "diverged"
			}
			fmt.Fprintf(w, "replay %s/%d of %s: %s, verdict %s (recorded %s), signature [%s] (recorded [%s]), %d divergences\n",
				t.Scenario, t.Index, t.ReplayOf, status, a.paint(string(t.Verdict)), o.Verdict, sig, osig, t.Divergences)
			if t.Divergences > 0 || t.Verdict == model.VerdictDiverged {
				a.printDivergences(ctx, replayed, t)
			}
		}
	}
	return nil
}

func (a *app) printDivergences(ctx context.Context, r store.Reader, t model.TrialResult) {
	w := a.io.Stdout
	tr, err := loadTrace(ctx, r.Blobs(), t)
	if err != nil {
		fmt.Fprintf(w, "  (divergence details unavailable: %v)\n", err)
		return
	}
	for _, d := range tr.Divergences {
		printDivergence(w, d)
	}
}

func printDivergence(w interface{ Write([]byte) (int, error) }, d journal.Divergence) {
	fmt.Fprintf(w, "  divergence %s: %s\n", d.Kind, d.Message)
	for _, fd := range d.Diffs {
		fmt.Fprintf(w, "    %s\n      - recorded: %s\n      + live:     %s\n", fd.Field, fd.Recorded, fd.Live)
	}
}

// loadTrace reads and verifies a trial's journal and builds its trace.
func loadTrace(ctx context.Context, blobs journal.BlobReader, t model.TrialResult) (*trace.Trace, error) {
	if t.JournalBlob == "" {
		return nil, errs.Newf(errs.KindNotFound, "cli", "trial %s has no stored journal", t.Key())
	}
	data, err := blobs.Get(ctx, t.JournalBlob)
	if err != nil {
		return nil, err
	}
	events, head, err := journal.ReadAll(bytes.NewReader(data))
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "cli", err, "journal of "+t.Key().String()+" is corrupt")
	}
	if t.JournalHead != "" && journal.HeadString(head) != t.JournalHead {
		return nil, errs.Newf(errs.KindStore, "cli", "journal of %s does not match the head recorded in its result", t.Key())
	}
	return trace.Build(ctx, events, blobs)
}
