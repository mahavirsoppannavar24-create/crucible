package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

// ReplayPlan selects recorded trials to replay.
type ReplayPlan struct {
	// Source reads the recorded run (a run directory or a coordinator).
	Source store.Reader
	RunID  ids.RunID
	// Scenario selects one scenario; empty means every scenario of the run.
	Scenario string
	// Index selects one trial; -1 means every replayable trial of the
	// selected scenarios. Trials whose recording did not complete (verdict
	// error or cancelled) are skipped unless selected by index.
	Index int
	// Pacing is core.PacingOriginal (default) or core.PacingFast.
	Pacing string
	// Environment, when set, is a local environment file that supplies
	// what the replay executes: the target, the plugins and the variables
	// that carry upstream base URLs (inject.env). Everything else comes
	// from the recording. Only the secret references of the local target
	// and plugins are resolved.
	Environment *spec.Environment
	// TrustRecorded runs the target and plugins recorded in the bundle and
	// resolves the bundle's secret references on this machine. A run
	// directory can come from anyone, so this is an explicit opt-in; with
	// neither Environment nor TrustRecorded the replay is refused (kind
	// errs.KindGuard) before anything runs. See replay_trust.go.
	TrustRecorded bool
	// Store receives the replay run.
	Store    store.Store
	Actor    string
	Progress func(Progress)
}

type replayItem struct {
	sc  *spec.Scenario
	res model.TrialResult
}

// Replay re-executes recorded trials against their recordings: forwarding,
// fault actions, the schedule and probe snapshots all come from the
// recording, and setup and teardown do not run, so nothing outside the
// agent is contacted. The agent sees the recorded run identity, seeds and
// logical time. The result is a new run (mode replay) whose trials carry
// ReplayOf; a mismatch makes a trial diverged. The recorded bundle is
// untrusted: the target and plugins come from plan.Environment, or from the
// bundle only when plan.TrustRecorded is set (replay_trust.go). Claims of
// llm and plugin extractors come from the recording (replay_claims.go).
func (r *Runner) Replay(ctx context.Context, plan ReplayPlan) (*Outcome, error) {
	const op = "runner.replay"
	if plan.Source == nil || plan.Store == nil {
		return nil, errs.New(errs.KindInternal, op, "source and store are required")
	}
	if plan.Index < -1 {
		return nil, errs.Newf(errs.KindUsage, op, "invalid trial index %d", plan.Index)
	}
	switch plan.Pacing {
	case "", core.PacingOriginal, core.PacingFast:
	default:
		return nil, errs.Newf(errs.KindUsage, op, "pacing %q is not original or fast", plan.Pacing)
	}
	src, err := plan.Source.GetRun(ctx, plan.RunID)
	if err != nil {
		return nil, err
	}
	bundle, err := plan.Source.GetBundle(ctx, plan.RunID)
	if err != nil {
		return nil, err
	}
	env, scenarios, project, err := bundle.Load()
	if err != nil {
		return nil, wrapKind(errs.KindInvalidSpec, op, err, "load the recorded bundle")
	}
	items, selected, skipped, err := selectReplay(ctx, plan, scenarios)
	if err != nil {
		return nil, err
	}

	created := r.clock.Now().UTC()
	id, err := ids.NewRunID(created, rand.Reader)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, op, err, "generate run id")
	}
	log := r.log.With("run", string(id), "replay_of", string(src.ID))
	// The bundle is untrusted input: what the replay executes comes from a
	// local environment or from an explicit opt-in (replay_trust.go).
	bind, err := r.bindReplay(ctx, plan, env, selected, id)
	if err != nil {
		log.Error("replay refused", "err", err)
		return nil, err
	}
	env = bind.env
	// Nothing is contacted in a replay, but recordings must not be
	// laundered into use against undeclared or production targets.
	if err := r.c.Guard.Authorize(ctx, core.GuardRequest{
		Run: id, Actor: plan.Actor, Env: env, Project: project, Scenarios: selected, Mode: model.ModeReplay,
	}); err != nil {
		log.Error("guard refused replay", "err", err)
		return nil, err
	}
	runKey, err := newRunKey()
	if err != nil {
		return nil, err
	}
	rr, err := r.buildResources(ctx, resourceSpec{
		id: id, mode: model.ModeReplay, seed: src.Seed, label: src.Label, env: env, project: project,
		scenarios: selected, runKey: runKey, redactRefs: bind.redactRefs, agentRun: src.ID, agentSeed: src.Seed, agentLabel: src.Label,
	})
	if err != nil {
		return nil, err
	}
	defer r.closeResources(rr, log)

	run := &model.Run{
		ID: id, Label: src.Label, Seed: src.Seed, Mode: model.ModeReplay, ReplayOf: src.ID,
		Environment: src.Environment, EnvironmentDigest: src.EnvironmentDigest, BundleDigest: bundle.Digest(),
		State: model.RunRunning, Created: created, Started: &created, Version: buildinfo.Get().Version,
	}
	counts := map[string]int{}
	for _, it := range items {
		counts[it.sc.Metadata.Name]++
	}
	for _, sc := range selected {
		run.Scenarios = append(run.Scenarios, model.ScenarioRef{Name: sc.Metadata.Name, SpecDigest: specDigest(sc), Trials: counts[sc.Metadata.Name]})
	}
	if err := plan.Store.CreateRun(ctx, run, bundle); err != nil {
		return nil, wrapKind(errs.KindStore, op, err, "create replay run")
	}
	log.Info("replay started", "trials", len(items), "skipped", len(skipped))

	out := newOutcome(run)
	out.Skipped = skipped
	prog := &progressFunc{fn: plan.Progress}
	var runErr error
	for _, it := range items {
		if ctx.Err() != nil {
			break
		}
		name := it.sc.Metadata.Name
		prog.emit(Progress{Kind: ProgressTrialStarted, Run: id, Scenario: name, Index: it.res.Index})
		res, err := r.replayTrial(ctx, rr, rr.scenarios[name], plan, it.res)
		if err != nil {
			runErr = err
			break
		}
		out.add(res)
		prog.emit(Progress{Kind: ProgressTrialFinished, Run: id, Scenario: name, Index: res.Index, Result: res})
	}
	out.sort()
	return out, r.finishRun(ctx, plan.Store, run, runErr, log)
}

func selectReplay(ctx context.Context, plan ReplayPlan, scenarios []*spec.Scenario) (items []replayItem, selected []*spec.Scenario, skipped []string, err error) {
	const op = "runner.replay"
	for _, sc := range scenarios {
		if plan.Scenario != "" && sc.Metadata.Name != plan.Scenario {
			continue
		}
		results, err := plan.Source.ListTrials(ctx, plan.RunID, sc.Metadata.Name)
		if err != nil {
			return nil, nil, nil, err
		}
		n := 0
		for _, res := range results {
			switch {
			case plan.Index >= 0 && res.Index != plan.Index:
				continue
			case res.JournalBlob == "":
				return nil, nil, nil, errs.Newf(errs.KindStore, op, "trial %s has no journal", res.Key())
			case plan.Index < 0 && (res.Verdict == model.VerdictError || res.Verdict == model.VerdictCancelled):
				skipped = append(skipped, res.Key().String())
				continue
			}
			items = append(items, replayItem{sc: sc, res: res})
			n++
		}
		if n > 0 {
			selected = append(selected, sc)
		}
	}
	if plan.Scenario != "" && selected == nil && !hasScenario(scenarios, plan.Scenario) {
		return nil, nil, nil, errs.Newf(errs.KindNotFound, op, "run %s has no scenario %q", plan.RunID, plan.Scenario)
	}
	if len(items) == 0 {
		what := fmt.Sprintf("run %s", plan.RunID)
		if plan.Scenario != "" {
			what += "/" + plan.Scenario
		}
		if plan.Index >= 0 {
			what += fmt.Sprintf("/%d", plan.Index)
		}
		return nil, nil, nil, errs.Newf(errs.KindNotFound, op, "%s has no recorded trial to replay", what)
	}
	return items, selected, skipped, nil
}

func hasScenario(scs []*spec.Scenario, name string) bool {
	for _, sc := range scs {
		if sc.Metadata.Name == name {
			return true
		}
	}
	return false
}

// replayTrial loads and verifies one recording, replays it and records the
// result.
func (r *Runner) replayTrial(ctx context.Context, rr *runRes, sr *scenRes, plan ReplayPlan, orig model.TrialResult) (*model.TrialResult, error) {
	const op = "runner.replay"
	blobs := plan.Source.Blobs()
	data, err := blobs.Get(ctx, orig.JournalBlob)
	if err != nil {
		return nil, wrapKind(errs.KindStore, op, err, "read the journal of "+orig.Key().String())
	}
	events, head, err := journal.ReadAll(bytes.NewReader(data))
	if err != nil {
		return nil, wrapKind(errs.KindStore, op, err, "verify the journal of "+orig.Key().String())
	}
	if h := journal.HeadString(head); h != orig.JournalHead {
		return nil, errs.Newf(errs.KindStore, op, "journal of %s has head %s, but the result records %s", orig.Key(), h, orig.JournalHead)
	}
	key := orig.Key()
	name := sr.sc.Metadata.Name
	path, cleanup, err := trialJournalPath(plan.Store, r.tempDir, name, orig.Index)
	if err != nil {
		return nil, wrapKind(errs.KindStore, op, err, "allocate journal")
	}
	defer cleanup()
	o, err := r.runTrial(ctx, &trialSpec{
		rr: rr, sr: sr, index: orig.Index, attempt: 1, seed: orig.Seed,
		rec:      &core.Recording{Result: orig, Events: events, Blobs: blobs, Pacing: plan.Pacing},
		replayOf: &key, journalPath: path, blobs: plan.Store.BlobStore(),
	})
	if err != nil {
		return nil, err
	}
	if err := recordTrial(ctx, plan.Store, o.result); err != nil {
		return nil, err
	}
	return o.result, nil
}
