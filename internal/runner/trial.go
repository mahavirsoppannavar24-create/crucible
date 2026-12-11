package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/tmpl"
	"github.com/crucible-verify/crucible/internal/trace"
)

// Journal note codes written by the runner.
const (
	NoteQuiesceTimeout = "quiesce_timeout"
	NoteTeardownFailed = "teardown_failed"
	NoteTargetClose    = "target_close_failed"
)

// trialSpec describes one trial to execute.
type trialSpec struct {
	rr      *runRes
	sr      *scenRes
	index   int
	attempt int
	seed    seed.Seed
	// forced is the scheduling prefix of an exhaustive exploration trial.
	forced []string
	// rec is the recording of a replayed trial (nil for live trials).
	rec      *core.Recording
	replayOf *ids.TrialKey
	// journalPath is where the journal file is written; blobs receives
	// every blob, including the journal itself.
	journalPath string
	blobs       journal.BlobStore
}

// trialOutput is an executed trial.
type trialOutput struct {
	result  *model.TrialResult
	events  []journal.Event
	journal []byte
}

var errDiverged = errors.New("replay diverged from the recording")

// trial is the state of one executing trial.
type trial struct {
	r      *Runner
	ts     *trialSpec
	sc     *spec.Scenario
	log    *slog.Logger
	rec    *journal.Recorder
	env    *core.TrialEnv
	runCtx context.Context
	ctx    context.Context
	vars   tmpl.Vars

	set      interpose.Set
	sched    interpose.Scheduler
	target   core.Target
	replayer core.Replayer
	sessions []*sessionRun
	unroute  []func()
	tmpDir   string

	mu         sync.Mutex
	errReason  string
	errDetail  string
	journalErr error

	diverged    atomic.Bool
	divergences int
	divReason   string

	assertions []model.AssertionResult
	findings   []model.Finding
}

// sessionRun is one session of a trial.
type sessionRun struct {
	key, name   string
	replica     int
	spec        *spec.SessionSpec
	input       map[string]any
	seed        seed.Seed
	traceParent string
	traceID     string
	baseURLs    map[string]string
	claimsFile  string
	outputFile  string

	started   bool
	startedAt time.Time
	now       time.Time
	ended     time.Time
	outcome   *model.SessionOutcome

	mu     sync.Mutex
	claims []model.Claim  // journaled claims, with Seq
	sinked map[string]int // canonical claim -> count received through the sink
}

// runTrial executes one trial and stores its journal as a blob. It returns
// an error only when the trial cannot be executed at all (the journal file
// cannot be created or stored); every other failure is a verdict.
func (r *Runner) runTrial(ctx context.Context, ts *trialSpec) (*trialOutput, error) {
	const op = "runner.trial"
	sc := ts.sr.sc
	log := r.log.With("run", string(ts.rr.id), "scenario", sc.Metadata.Name, "trial", ts.index)
	f, err := os.OpenFile(ts.journalPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "create journal")
	}
	started := r.clock.Now()
	t := &trial{r: r, ts: ts, sc: sc, log: log, runCtx: ctx}
	t.rec = journal.NewRecorder(journal.NewWriter(f), r.clock, started)
	log.Debug("trial started", "seed", ts.seed.String(), "attempt", ts.attempt)

	verdict, reason := t.execute()

	head, cerr := t.rec.Close()
	if err := f.Sync(); err != nil && cerr == nil {
		cerr = err
	}
	if err := f.Close(); err != nil && cerr == nil {
		cerr = err
	}
	if cerr != nil && (verdict == model.VerdictPass || verdict == model.VerdictFail) {
		verdict, reason = model.VerdictError, "journal could not be written: "+cerr.Error()
	}
	data, err := os.ReadFile(ts.journalPath)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "read journal")
	}
	if cerr == nil {
		// The bytes on disk must be exactly the chain the recorder built.
		_, h, err := journal.ReadAll(bytes.NewReader(data))
		if err != nil || journal.HeadString(h) != head {
			return nil, errs.Newf(errs.KindInternal, op, "journal %s does not verify against its recorded head: %v", ts.journalPath, err)
		}
	}
	digest, err := ts.blobs.Put(context.WithoutCancel(ctx), data)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, op, err, "store journal blob")
	}
	events := t.rec.Events()
	res := &model.TrialResult{
		Run: ts.rr.id, Scenario: sc.Metadata.Name, Index: ts.index, Attempt: ts.attempt, Seed: ts.seed,
		Verdict: verdict, Reason: reason, Started: started.UTC(), Finished: r.clock.Now().UTC(),
		Sessions: t.summaries(), Assertions: t.assertions, Findings: t.findings,
		FaultsFired: faultsFired(events), JournalHead: head, JournalBlob: digest,
		Divergences: t.divergences, ReplayOf: ts.replayOf,
	}
	if res.Assertions == nil {
		res.Assertions = []model.AssertionResult{}
	}
	if res.Findings == nil {
		res.Findings = []model.Finding{}
	}
	if verdict == model.VerdictError {
		res.Error = t.errDetail
	}
	if t.sched != nil {
		res.Schedule = t.sched.Info()
	}
	log.Info("trial finished", "verdict", verdict, "reason", reason, "journal_head", head)
	return &trialOutput{result: res, events: events, journal: data}, nil
}

// execute runs the trial lifecycle and returns the verdict: setup, before
// probes, interposition, sessions, quiesce, after probes, evaluation,
// teardown. A failed phase skips the phases that depend on it, but the
// verdict, teardown (live only) and trial.finished are reached on every
// path, cancellation included.
func (t *trial) execute() (model.Verdict, string) {
	sc := t.sc
	cctx, cancelCause := context.WithCancelCause(t.runCtx)
	defer cancelCause(nil)
	tctx, cancel := context.WithTimeout(cctx, sc.Spec.Timeouts.Trial.Or(spec.DefaultTrialTimeout.Std()))
	defer cancel()
	t.ctx = tctx
	cancelTrial := func() { cancelCause(errDiverged) }

	t.start()
	if t.ok() && t.ts.rec != nil {
		// Replay: the replayer answers probes (both phases), forwarding,
		// fault planning and the forced schedule.
		var err error
		if t.replayer, err = t.r.c.Replays(t.ctx, t.env, t.ts.rec); err != nil {
			t.fail("prepare replay", err)
		}
	}
	if t.ok() {
		t.setup()
	}
	if t.ok() {
		t.probes(state.Before)
	}
	if t.ok() {
		t.interpose(cancelTrial)
	}
	if t.ok() {
		t.runSessions()
	}
	t.closeInterposition()
	if t.replayer != nil && t.runCtx.Err() == nil && (t.ok() || t.diverged.Load()) {
		t.finishReplay()
	}
	if t.ok() {
		t.probes(state.After)
	}
	if t.ok() {
		t.evaluate()
	}
	verdict, reason := t.verdict()
	t.teardown()
	t.append(journal.Event{Kind: journal.KindTrialFinished, TrialEnd: &journal.TrialEnd{Verdict: verdict, Reason: reason}})
	if t.tmpDir != "" {
		os.RemoveAll(t.tmpDir)
	}
	return verdict, reason
}

// ok reports whether the trial should continue to its next phase.
func (t *trial) ok() bool {
	if t.runCtx.Err() != nil || t.diverged.Load() {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.errReason == ""
}

// fail records the first reason the trial cannot be evaluated (verdict
// error). Later failures are logged only.
func (t *trial) fail(reason string, err error) {
	detail := reason
	if err != nil {
		detail = reason + ": " + t.redactText(err.Error())
	}
	t.mu.Lock()
	first := t.errReason == ""
	if first {
		t.errReason, t.errDetail = detail, detail
	}
	t.mu.Unlock()
	if first {
		t.log.Warn("trial error", "reason", detail)
	}
}

func (t *trial) redactText(s string) string {
	if t.env != nil && t.env.Redactor != nil {
		return t.env.Redactor.Text(s)
	}
	return s
}

// append journals e; a failure latches the trial into verdict error.
func (t *trial) append(e journal.Event) (journal.Event, bool) {
	ev, err := t.rec.Append(context.Background(), e)
	if err != nil {
		t.mu.Lock()
		first := t.journalErr == nil
		if first {
			t.journalErr = err
		}
		t.mu.Unlock()
		if first {
			t.fail("journal write failed", err)
		}
		return ev, false
	}
	return ev, true
}

func (t *trial) note(code, msg string) {
	t.append(journal.Event{Kind: journal.KindNote, Note: &journal.Note{Code: code, Message: t.redactText(msg)}})
}

// putBlob stores data and returns its reference, or nil after failing the
// trial.
func (t *trial) putBlob(contentType string, data []byte, redacted bool) *journal.Body {
	d, err := t.ts.blobs.Put(context.WithoutCancel(t.ctx), data)
	if err != nil {
		t.fail("store blob", err)
		return nil
	}
	return &journal.Body{Digest: d, Size: int64(len(data)), ContentType: contentType, Redacted: redacted}
}

func (t *trial) start() {
	ts, rr, sc := t.ts, t.ts.rr, t.sc
	start := &journal.TrialStart{
		Run: string(rr.id), Scenario: sc.Metadata.Name, Index: ts.index, Attempt: ts.attempt, Seed: ts.seed,
		SpecDigest: specDigest(sc), Mode: rr.mode, Sessions: sc.SessionKeys(), Version: buildinfo.Get().Version,
	}
	if ts.replayOf != nil {
		start.ReplayOf = ts.replayOf.String()
	}
	if sc.Spec.Concurrency != nil {
		start.Strategy = sc.Spec.Concurrency.Strategy
	}
	ev, ok := t.append(journal.Event{Kind: journal.KindTrialStarted, Trial: start})
	if !ok {
		return
	}
	vars, err := tmpl.ResolveScenarioVars(trialVars(rr, sc, ts.index, ts.seed), sc.Spec.Vars)
	if err != nil {
		t.fail("resolve scenario vars", err)
	}
	t.vars = vars
	t.env = &core.TrialEnv{
		Run: rr.id, Mode: rr.mode, Scenario: sc, Env: rr.env, Index: ts.index, Attempt: ts.attempt, Seed: ts.seed,
		Vars: vars, Journal: t.rec, Blobs: ts.blobs, Redactor: rr.redactor, Secrets: rr.secrets, Plugins: rr.plugins,
		Started: ev.Wall,
	}
}

func (t *trial) setup() {
	if t.ts.rec != nil || len(t.sc.Spec.Setup) == 0 {
		// Replay never touches systems of record.
		return
	}
	ctx, cancel := context.WithTimeout(t.ctx, t.sc.Spec.Timeouts.Setup.Or(spec.DefaultSetupTimeout.Std()))
	defer cancel()
	steps := t.ts.rr.systems.Steps()
	for i := range t.sc.Spec.Setup {
		st := &t.sc.Spec.Setup[i]
		if err := steps.Run(ctx, t.env, "setup", st); err != nil {
			t.fail(fmt.Sprintf("setup step %s failed", st.Name), err)
			return
		}
	}
}

func (t *trial) teardown() {
	if t.ts.rec != nil || len(t.sc.Spec.Teardown) == 0 || t.env == nil {
		return
	}
	// Teardown runs on every path, cancellation included, under a fresh
	// bounded context; its failures never change the verdict.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.runCtx), t.sc.Spec.Timeouts.Setup.Or(spec.DefaultSetupTimeout.Std()))
	defer cancel()
	steps := t.ts.rr.systems.Steps()
	for i := range t.sc.Spec.Teardown {
		st := &t.sc.Spec.Teardown[i]
		if err := steps.Run(ctx, t.env, "teardown", st); err != nil {
			t.note(NoteTeardownFailed, fmt.Sprintf("teardown step %s failed: %v", st.Name, err))
			t.log.Warn("teardown step failed", "step", st.Name, "err", t.redactText(err.Error()))
		}
	}
}

func (t *trial) probes(phase state.Phase) {
	ctx, cancel := context.WithTimeout(t.ctx, t.sc.Spec.Timeouts.Probe.Or(spec.DefaultProbeTimeout.Std()))
	defer cancel()
	for i := range t.sc.Spec.Probes {
		p := &t.sc.Spec.Probes[i]
		if !slices.Contains(p.When, spec.Phase(phase)) {
			continue
		}
		var (
			snap state.Snapshot
			err  error
		)
		if t.replayer != nil {
			var ok bool
			snap, ok = t.replayer.Snapshot(p.Name, phase)
			if !ok {
				err = errs.Newf(errs.KindProbe, "runner.probe", "the recording has no %s snapshot of probe %s", phase, p.Name)
			}
		} else {
			snap, err = t.ts.sr.probers[p.Name].Snapshot(ctx, t.env, phase)
		}
		if err != nil {
			msg := t.redactText(err.Error())
			t.append(journal.Event{Kind: journal.KindSnapshot, Snapshot: &journal.Snapshot{Probe: p.Name, Phase: phase, Key: p.Key, Error: msg}})
			t.fail(fmt.Sprintf("probe %s (%s) failed", p.Name, phase), err)
			return
		}
		rows := t.env.Redactor.Rows(state.NormalizeRows(snap.Rows))
		if rows == nil {
			rows = []state.Row{}
		}
		data, err := json.Marshal(rows)
		if err != nil {
			t.fail(fmt.Sprintf("probe %s (%s): encode rows", p.Name, phase), err)
			return
		}
		key := p.Key
		if len(key) == 0 {
			key = snap.Key
		}
		body := t.putBlob("application/json", data, false)
		if body == nil {
			return
		}
		t.append(journal.Event{Kind: journal.KindSnapshot, Snapshot: &journal.Snapshot{Probe: p.Name, Phase: phase, Key: key, Rows: body, RowCount: len(rows)}})
	}
}

func (t *trial) interpose(cancelTrial func()) {
	c, rr, sc := t.r.c, t.ts.rr, t.sc
	var (
		faults interpose.FaultPlanner
		forced []string
		err    error
	)
	forwarder := func(name string) interpose.Forwarder { return rr.forwarders[name] }
	if t.replayer != nil {
		faults, forced = t.replayer.Faults(), t.replayer.Schedule()
		forwarder = t.replayer.Forwarder
	} else {
		if faults, err = c.Faults(t.env); err != nil {
			t.fail("build fault planner", err)
			return
		}
		forced = t.ts.forced
	}
	if t.sched, err = c.Schedulers(t.env, forced); err != nil {
		t.fail("build scheduler", err)
		return
	}
	cfg := interpose.SetConfig{
		Sessions: sc.SessionKeys(), Proxy: rr.env.Spec.Proxy, Operations: sc.Spec.Operations,
		Journal: t.rec, Blobs: t.ts.blobs, Redactor: rr.redactor, Faults: faults, Scheduler: t.sched,
		OnDivergence: func(err error) {
			if t.diverged.CompareAndSwap(false, true) {
				t.mu.Lock()
				t.divReason = t.redactText(err.Error())
				t.mu.Unlock()
				t.log.Warn("replay diverged; aborting trial", "err", t.redactText(err.Error()))
			}
			cancelTrial()
		},
	}
	for _, name := range sc.Spec.Upstreams {
		up, _ := rr.env.Upstream(name)
		fw := forwarder(name)
		if fw == nil {
			t.fail("interpose", errs.Newf(errs.KindInternal, "runner.interpose", "no forwarder for upstream %s", name))
			return
		}
		cfg.Upstreams = append(cfg.Upstreams, interpose.UpstreamBinding{Spec: up, Headers: rr.headers[name].Clone(), Forwarder: fw})
	}
	if t.set, err = c.Proxies(t.ctx, cfg); err != nil {
		t.fail("start proxies", err)
		return
	}
	if t.target, err = c.Targets(t.ctx, t.env); err != nil {
		t.fail("prepare target", err)
		return
	}
}

// closeInterposition ends the interposition plane on every path: it waits
// for in-flight exchanges (bounded by timeouts.quiesce), closes the proxy
// set (late or held exchanges are journaled by the proxy), closes the
// target, waits timeouts.settle and stops routing telemetry.
func (t *trial) closeInterposition() {
	fresh := func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(context.WithoutCancel(t.runCtx), 10*time.Second)
	}
	if t.set != nil {
		if t.ok() {
			q := t.sc.Spec.Timeouts.Quiesce.Or(spec.DefaultQuiesceTimeout.Std())
			qctx, cancel := context.WithTimeout(t.ctx, q)
			if err := t.set.Quiesce(qctx); err != nil {
				t.note(NoteQuiesceTimeout, fmt.Sprintf("%d exchanges still in flight after %s; they are aborted", t.set.InFlight(), q))
			}
			cancel()
		}
		ctx, cancel := fresh()
		if err := t.set.Close(ctx); err != nil {
			t.log.Warn("closing proxies failed", "err", err)
		}
		cancel()
	}
	if t.target != nil {
		ctx, cancel := fresh()
		if err := t.target.Close(ctx); err != nil {
			t.note(NoteTargetClose, fmt.Sprintf("closing the target failed: %v", err))
		}
		cancel()
	}
	if d := t.sc.Spec.Timeouts.Settle.Std(); d > 0 && t.ok() {
		sleep(t.ctx, d)
	}
	for _, f := range t.unroute {
		f()
	}
	t.unroute = nil
}

func (t *trial) finishReplay() {
	divs, err := t.replayer.Finish(t.ctx)
	if err != nil && !t.diverged.Load() {
		t.fail("finish replay", err)
	}
	n := len(divs)
	if n == 0 && t.diverged.Load() {
		n = 1
	}
	t.divergences = n
	if len(divs) > 0 {
		t.mu.Lock()
		if t.divReason == "" {
			t.divReason = divs[0].Message
		}
		t.mu.Unlock()
		t.diverged.Store(true)
	}
}

func (t *trial) evaluate() {
	rr, sr, sc := t.ts.rr, t.ts.sr, t.sc
	tr, err := trace.Build(t.ctx, t.rec.Events(), t.ts.blobs)
	if err != nil {
		t.fail("build trace", err)
		return
	}
	if err := tr.Classify(sc.Spec.Operations); err != nil {
		t.fail("classify trace", err)
		return
	}
	deltas, err := tr.Deltas()
	if err != nil {
		t.fail("compute state deltas", err)
		return
	}
	in := &core.EvalInput{
		Scenario: sc, Env: rr.env, Trace: tr, Deltas: deltas, Vars: t.vars["vars"], EnvVars: rr.env.Spec.Vars,
		Run: rr.id, Index: t.ts.index, Seed: t.ts.seed, Mode: rr.mode,
	}
	as, err := sr.evaluator.Evaluate(t.ctx, in)
	if err != nil {
		t.fail("evaluate assertions", err)
		return
	}
	t.assertions = as
	for _, a := range sr.analyzers {
		fs, err := a.Analyze(t.ctx, in)
		if err != nil {
			t.fail("analyzer "+a.Name(), err)
			return
		}
		t.findings = append(t.findings, fs...)
	}
}

// verdict applies the verdict rules in precedence order: cancelled (the
// run was cancelled), diverged (replay saw an unexpected request), error
// (setup, probe, target, extraction, evaluation or journal failure), fail
// (an error-severity assertion or finding, or a session that timed out or
// crashed), pass. Warnings never change the verdict.
func (t *trial) verdict() (model.Verdict, string) {
	if t.runCtx.Err() != nil {
		return model.VerdictCancelled, "run cancelled"
	}
	t.mu.Lock()
	errReason, divReason := t.errReason, t.divReason
	t.mu.Unlock()
	if t.diverged.Load() {
		return model.VerdictDiverged, "replay diverged: " + divReason
	}
	if errReason != "" {
		if errors.Is(t.ctx.Err(), context.DeadlineExceeded) {
			errReason = fmt.Sprintf("trial exceeded timeouts.trial (%s): %s", t.sc.Spec.Timeouts.Trial.Or(spec.DefaultTrialTimeout.Std()), errReason)
		}
		return model.VerdictError, errReason
	}
	var reasons []string
	for _, a := range t.assertions {
		if a.Severity != spec.SeverityError || (a.Passed && a.Error == "") {
			continue
		}
		r := "assertion " + a.Name
		if a.Session != "" {
			r += " (" + a.Session + ")"
		}
		switch {
		case a.Error != "":
			r += " errored: " + a.Error
		case a.Message != "":
			r += " failed: " + a.Message
		default:
			r += " failed"
		}
		reasons = append(reasons, r)
	}
	for _, f := range t.findings {
		if f.Severity == spec.SeverityError {
			reasons = append(reasons, "analyzer "+f.Analyzer+": "+f.Message)
		}
	}
	for _, s := range t.sessions {
		if s.outcome == nil {
			continue
		}
		switch s.outcome.Status {
		case model.SessionTimeout:
			reasons = append(reasons, "session "+s.key+" timed out")
		case model.SessionCrashed:
			reasons = append(reasons, "session "+s.key+" crashed")
		}
	}
	if len(reasons) == 0 {
		return model.VerdictPass, ""
	}
	r := reasons[0]
	if len(reasons) > 1 {
		r += fmt.Sprintf(" (and %d more)", len(reasons)-1)
	}
	return model.VerdictFail, r
}

func (t *trial) summaries() []model.SessionSummary {
	out := []model.SessionSummary{}
	for _, s := range t.sessions {
		if !s.started {
			continue
		}
		sum := model.SessionSummary{Session: s.key}
		if s.outcome != nil {
			sum.Status, sum.Error = s.outcome.Status, s.outcome.Error
		}
		s.mu.Lock()
		if c := finalClaim(s.claims); c != nil {
			cc := *c
			sum.FinalClaim = &cc
		}
		s.mu.Unlock()
		if !s.ended.IsZero() {
			sum.DurationMS = s.ended.Sub(s.startedAt).Milliseconds()
		}
		out = append(out, sum)
	}
	return out
}

func finalClaim(cs []model.Claim) *model.Claim {
	o := model.SessionOutcome{Claims: cs}
	return o.FinalClaim()
}

func faultsFired(events []journal.Event) []string {
	seen := map[string]bool{}
	for i := range events {
		if events[i].Kind == journal.KindFault {
			seen[events[i].Fault.Rule] = true
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for r := range seen {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// sleep waits d or until ctx is done.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	tm := time.NewTimer(d)
	defer tm.Stop()
	select {
	case <-tm.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// tempPaths allocates the per-session scratch paths inside the trial's
// temporary directory. Files are named by session position, which is
// collision-free whatever the session names are.
func (t *trial) tempPaths(i int) (claims, output string, err error) {
	if t.tmpDir == "" {
		if t.tmpDir, err = os.MkdirTemp(t.r.tempDir, "crucible-trial-"); err != nil {
			return "", "", err
		}
	}
	return filepath.Join(t.tmpDir, fmt.Sprintf("session-%d.claims.jsonl", i)),
		filepath.Join(t.tmpDir, fmt.Sprintf("session-%d.output", i)), nil
}
