// Package runner executes runs: it authorizes them, builds the per-run
// resources, drives every trial through its lifecycle (setup, probes,
// interposition, sessions, evaluation, verdict, teardown), schedules trials
// with index-ordered sequential stopping, explores schedules exhaustively,
// replays recorded trials, and executes single trials for distributed
// workers.
//
// The runner has no component behaviour of its own: guard, proxy, fault
// planning, scheduling, replay, targets, systems of record, plugins, claim
// extraction, assertions, analyzers, stopping rules and telemetry all arrive
// through core.Components. It depends only on the shared contract packages.
//
// Guarantees:
//
//   - Nothing is contacted and nothing is written before the guard has
//     authorized the run.
//   - Every trial journal starts with trial.started and ends with
//     trial.finished; teardown (live) runs and is journaled before
//     trial.finished on every path, including failure and cancellation.
//   - The journal file is flushed per event, so a crash leaves a verifiable
//     prefix; a trial is recorded only after its journal blob is stored.
//   - Stopping decisions consume outcomes in trial-index order, so they do
//     not depend on parallelism or completion order.
package runner

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

// Options configure a Runner.
type Options struct {
	// Logger receives structured logs (run, scenario and trial attributes).
	// Nil discards logs.
	Logger *slog.Logger
	// Clock stamps journals and results. Nil uses Components.Clock, then
	// the system clock. Timeouts always use real time.
	Clock journal.Clock
	// TempDir holds per-trial scratch files (claims and output files of
	// subprocess sessions, journals of stores without a run directory,
	// ExecuteTrial work directories). Empty means os.TempDir().
	TempDir string
	// IdleTimeout is how long ExecuteTrial keeps the resources of a run
	// that has no trial in flight (default 5m).
	IdleTimeout time.Duration
	// Worker is recorded in TrialResult.Worker by ExecuteTrial.
	Worker string
	// Actor is recorded with the guard decisions ExecuteTrial makes
	// (default "worker").
	Actor string
	// Policy, when set, bounds what ExecuteTrial may run, inherit and
	// resolve on this machine (see WorkerPolicy); every secret this runner
	// resolves goes through it. Nil leaves tasks unrestricted, which the
	// worker command allows only on an explicit request. Its DenyHosts must
	// also be given to the guard (guard.Options.LocalDenyHosts).
	Policy *WorkerPolicy
}

// Runner executes runs, replays and distributed trial tasks.
type Runner struct {
	c       core.Components
	log     *slog.Logger
	clock   journal.Clock
	tempDir string
	worker  string
	actor   string
	policy  *WorkerPolicy
	cache   *resourceCache
}

var _ core.TrialExecutor = (*Runner)(nil)

// New validates the components and returns a Runner. Every Components field
// is required except Telemetry and Clock.
func New(c core.Components, opts Options) (*Runner, error) {
	var missing []string
	for name, set := range map[string]bool{
		"Guard": c.Guard != nil, "Secrets": c.Secrets != nil, "Redactors": c.Redactors != nil,
		"Proxies": c.Proxies != nil, "Forwarders": c.Forwarders != nil, "Faults": c.Faults != nil,
		"Schedulers": c.Schedulers != nil, "Explore": c.Explore != nil, "Replays": c.Replays != nil,
		"Targets": c.Targets != nil, "Systems": c.Systems != nil, "Plugins": c.Plugins != nil,
		"Extractors": c.Extractors != nil, "Evaluators": c.Evaluators != nil, "Analyzers": c.Analyzers != nil,
		"StoppingRules": c.StoppingRules != nil,
	} {
		if !set {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, errs.Newf(errs.KindInternal, "runner.new", "components not set: %s", strings.Join(missing, ", "))
	}
	if opts.Policy != nil {
		if err := opts.Policy.validate(); err != nil {
			return nil, errs.Wrap(errs.KindConfig, "runner.new", err, "worker policy")
		}
		c.Secrets = opts.Policy.wrapSecrets(c.Secrets)
	}
	r := &Runner{c: c, log: opts.Logger, clock: opts.Clock, tempDir: opts.TempDir, worker: opts.Worker, actor: opts.Actor, policy: opts.Policy}
	if r.log == nil {
		r.log = slog.New(slog.DiscardHandler)
	}
	if r.clock == nil {
		r.clock = c.Clock
	}
	if r.clock == nil {
		r.clock = journal.SystemClock{}
	}
	if r.tempDir == "" {
		r.tempDir = os.TempDir()
	}
	if r.actor == "" {
		r.actor = "worker"
	}
	idle := opts.IdleTimeout
	if idle <= 0 {
		idle = 5 * time.Minute
	}
	r.cache = newResourceCache(r, idle)
	return r, nil
}

// Close releases the per-run resources cached for ExecuteTrial. Call it
// after every ExecuteTrial call has returned.
func (r *Runner) Close(ctx context.Context) error { return r.cache.close(ctx) }

// ProgressKind names a progress event.
type ProgressKind string

const (
	// ProgressTrialStarted: a trial was scheduled and is starting.
	ProgressTrialStarted ProgressKind = "trial.started"
	// ProgressTrialFinished: a trial finished and was recorded.
	ProgressTrialFinished ProgressKind = "trial.finished"
	// ProgressDecision: a scenario stopped scheduling trials (a stopping
	// decision, the trial budget, the error budget, or cancellation).
	ProgressDecision ProgressKind = "scenario.decision"
)

// Progress is one progress event. Callbacks are invoked one at a time.
type Progress struct {
	Kind     ProgressKind
	Run      ids.RunID
	Scenario string
	Index    int
	// Result is set for ProgressTrialFinished.
	Result *model.TrialResult
	// Decision, Observed, Errors and Inconclusive are set for
	// ProgressDecision.
	Decision     core.Decision
	Observed     int
	Errors       int
	Inconclusive bool
}

// Plan describes a live run.
type Plan struct {
	Project   *spec.Project // may be nil
	Env       *spec.Environment
	Scenarios []*spec.Scenario
	// Bundle is the archived form of Env, Scenarios and Project.
	Bundle *spec.Bundle
	// Seed is the run seed; 0 draws a random seed (recorded in the run).
	Seed  seed.Seed
	Label string
	// TrialsOverride and ParallelOverride replace trials.count and
	// trials.parallel of every scenario when positive.
	TrialsOverride   int
	ParallelOverride int
	Store            store.Store
	// Actor is recorded with guard decisions.
	Actor    string
	Progress func(Progress)
}

// ScenarioOutcome summarizes how a scenario's trial loop ended.
type ScenarioOutcome struct {
	// Decision is the stopping rule's decision when the loop ended;
	// Exhausted when every planned trial ran without a decision (the normal
	// end of a non-sequential scenario) or when the error budget ran out.
	Decision core.Decision
	// Observed is the number of valid outcomes fed to the stopping rule.
	Observed int
	// Errors is the number of error trials met in index order before the
	// loop stopped.
	Errors int
	// Executed is the number of trials run; Surplus of them completed after
	// the decision point and were not fed to the stopping rule.
	Executed int
	Surplus  int
	// Inconclusive is set when error trials exceeded trials.maxErrors.
	Inconclusive bool
	// Reason explains why the loop stopped.
	Reason string
}

// Outcome is the result of a run or replay.
type Outcome struct {
	Run *model.Run
	// Trials maps scenario name to its recorded trials, by index.
	Trials map[string][]model.TrialResult
	// Decisions maps scenario name to its stopping decision (live runs).
	Decisions map[string]core.Decision
	// Scenarios carries the full loop summary per scenario (live runs).
	Scenarios map[string]*ScenarioOutcome
	// Skipped lists trial keys a replay did not replay because their
	// recording did not complete (verdict error or cancelled).
	Skipped []string
}

func newOutcome(run *model.Run) *Outcome {
	return &Outcome{Run: run, Trials: map[string][]model.TrialResult{}, Decisions: map[string]core.Decision{}, Scenarios: map[string]*ScenarioOutcome{}}
}

func (o *Outcome) add(res *model.TrialResult) {
	o.Trials[res.Scenario] = append(o.Trials[res.Scenario], *res)
}

func (o *Outcome) sort() {
	for _, ts := range o.Trials {
		sort.Slice(ts, func(i, j int) bool { return ts[i].Index < ts[j].Index })
	}
}

// progressFunc serializes progress callbacks.
type progressFunc struct {
	mu sync.Mutex
	fn func(Progress)
}

func (p *progressFunc) emit(ev Progress) {
	if p == nil || p.fn == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fn(ev)
}

// Run executes a live run.
func (r *Runner) Run(ctx context.Context, plan Plan) (*Outcome, error) {
	if err := validatePlan(&plan); err != nil {
		return nil, err
	}
	runSeed := plan.Seed
	if runSeed == 0 {
		runSeed = seed.Random()
	}
	created := r.clock.Now().UTC()
	id, err := ids.NewRunID(created, rand.Reader)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, "runner.run", err, "generate run id")
	}
	log := r.log.With("run", string(id))

	// The guard decides before anything is contacted or written.
	if err := r.c.Guard.Authorize(ctx, core.GuardRequest{
		Run: id, Actor: plan.Actor, Env: plan.Env, Project: plan.Project, Scenarios: plan.Scenarios, Mode: model.ModeLive,
	}); err != nil {
		log.Error("guard refused run", "err", err)
		return nil, err
	}

	runKey, err := newRunKey()
	if err != nil {
		return nil, err
	}
	scenarios := make([]*spec.Scenario, len(plan.Scenarios))
	for i, sc := range plan.Scenarios {
		scenarios[i] = applyOverrides(sc, plan.TrialsOverride, plan.ParallelOverride)
	}
	rr, err := r.buildResources(ctx, resourceSpec{
		id: id, mode: model.ModeLive, seed: runSeed, label: plan.Label,
		env: plan.Env, project: plan.Project, scenarios: scenarios, runKey: runKey,
	})
	if err != nil {
		return nil, err
	}
	defer r.closeResources(rr, log)

	run := &model.Run{
		ID: id, Label: plan.Label, Seed: runSeed, Mode: model.ModeLive,
		Environment: plan.Env.Metadata.Name, EnvironmentDigest: plan.Bundle.Environment.Digest,
		BundleDigest: plan.Bundle.Digest(), State: model.RunRunning, Created: created,
		Started: &created, Version: buildinfo.Get().Version,
	}
	for _, sc := range scenarios {
		run.Scenarios = append(run.Scenarios, model.ScenarioRef{Name: sc.Metadata.Name, SpecDigest: specDigest(sc), Trials: sc.Spec.Trials.Count})
	}
	if err := plan.Store.CreateRun(ctx, run, plan.Bundle); err != nil {
		return nil, errs.Wrap(errs.KindStore, "runner.run", err, "create run")
	}
	log.Info("run started", "seed", runSeed.String(), "scenarios", len(scenarios), "environment", run.Environment)

	out := newOutcome(run)
	prog := &progressFunc{fn: plan.Progress}
	var runErr error
	for _, sc := range scenarios {
		if ctx.Err() != nil {
			break
		}
		so, err := r.runScenario(ctx, rr, rr.scenarios[sc.Metadata.Name], plan.Store, out, prog)
		out.Scenarios[sc.Metadata.Name] = so
		out.Decisions[sc.Metadata.Name] = so.Decision
		if err != nil {
			runErr = err
			break
		}
	}
	out.sort()
	return out, r.finishRun(ctx, plan.Store, run, runErr, log)
}

// finishRun records the terminal run state and returns the error the
// caller should see.
func (r *Runner) finishRun(ctx context.Context, st store.Store, run *model.Run, runErr error, log *slog.Logger) error {
	state, msg := model.RunCompleted, ""
	switch {
	case runErr != nil:
		state, msg = model.RunFailed, runErr.Error()
	case ctx.Err() != nil:
		state = model.RunCancelled
		runErr = errs.Wrap(errs.KindCancelled, "runner.run", ctx.Err(), "run cancelled")
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := st.SetRunState(sctx, run.ID, state, msg); err != nil {
		log.Error("cannot record run state", "state", state, "err", err)
		if runErr == nil {
			runErr = errs.Wrap(errs.KindStore, "runner.run", err, "record run state")
		}
	} else {
		run.State, run.Error = state, msg
		now := r.clock.Now().UTC()
		run.Finished = &now
	}
	log.Info("run finished", "state", state)
	return runErr
}

func validatePlan(p *Plan) error {
	const op = "runner.plan"
	switch {
	case p.Env == nil:
		return errs.New(errs.KindUsage, op, "no environment")
	case len(p.Scenarios) == 0:
		return errs.New(errs.KindUsage, op, "no scenarios")
	case p.Bundle == nil:
		return errs.New(errs.KindInternal, op, "no bundle")
	case p.Store == nil:
		return errs.New(errs.KindInternal, op, "no store")
	case p.TrialsOverride < 0 || p.ParallelOverride < 0:
		return errs.New(errs.KindUsage, op, "trial and parallel overrides must not be negative")
	}
	if p.Env.Metadata.Name != p.Bundle.Environment.Name {
		return errs.Newf(errs.KindInternal, op, "environment %q is not the bundle's environment %q", p.Env.Metadata.Name, p.Bundle.Environment.Name)
	}
	seen := map[string]bool{}
	for _, sc := range p.Scenarios {
		name := sc.Metadata.Name
		if seen[name] {
			return errs.Newf(errs.KindInvalidSpec, op, "scenario %q is listed twice", name)
		}
		seen[name] = true
		doc, ok := p.Bundle.Scenario(name)
		if !ok {
			return errs.Newf(errs.KindInternal, op, "scenario %q is not in the bundle", name)
		}
		if sc.Source != nil && sc.Source.Digest != doc.Digest {
			return errs.Newf(errs.KindInternal, op, "scenario %q differs from its bundle document", name)
		}
	}
	return nil
}

// applyOverrides returns the scenario with command-line trial overrides
// applied. A sequential minimum larger than an overridden count is clamped:
// the count is the budget the operator asked for.
func applyOverrides(sc *spec.Scenario, trials, parallel int) *spec.Scenario {
	if trials <= 0 && parallel <= 0 {
		return sc
	}
	c := *sc
	t := sc.Spec.Trials.WithCount(trials)
	if parallel > 0 {
		t.Parallel = parallel
	}
	c.Spec.Trials = t
	return &c
}

func specDigest(sc *spec.Scenario) string {
	if sc.Source != nil {
		return sc.Source.Digest
	}
	return ""
}

// newRunKey returns the per-run redaction key.
func newRunKey() ([]byte, error) {
	k := make([]byte, 32)
	if _, err := rand.Read(k); err != nil {
		return nil, errs.Wrap(errs.KindInternal, "runner.run", err, "generate run key")
	}
	return k, nil
}

// scenarioSeed is the run seed a scenario's trials derive from: the
// scenario's own trials.seed when it pins one, else the run seed.
func scenarioSeed(run seed.Seed, sc *spec.Scenario) (seed.Seed, error) {
	s, err := sc.Spec.Trials.BaseSeed(run)
	if err != nil {
		return 0, errs.Wrap(errs.KindInvalidSpec, "runner.seed", err, fmt.Sprintf("scenario %s trials.seed", sc.Metadata.Name))
	}
	return s, nil
}
