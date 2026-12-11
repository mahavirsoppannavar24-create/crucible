package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// runSessions prepares, starts and drives every session of the trial.
func (t *trial) runSessions() {
	sc, rr := t.sc, t.ts.rr
	i := 0
	for si := range sc.Spec.Sessions {
		ss := &sc.Spec.Sessions[si]
		for rep := 0; rep < ss.Replicas; rep++ {
			s, err := t.prepareSession(ss, rep, i)
			if err != nil {
				t.fail("prepare session "+s.key, err)
				return
			}
			t.sessions = append(t.sessions, s)
			i++
		}
	}
	if rr.telemetry != nil {
		for _, s := range t.sessions {
			t.unroute = append(t.unroute, rr.telemetry.Route(s.traceID, s.key, t.rec, rr.redactor))
		}
	}
	for _, s := range t.sessions {
		t.set.RegisterTrace(s.key, s.traceID)
	}
	// Sessions without a start delay are announced, in declaration order,
	// before any of them runs: the scheduler must know every live session
	// before the first request reaches the boundary, otherwise its first
	// decision would depend on goroutine start-up timing.
	for _, s := range t.sessions {
		if s.spec.StartDelay.Std() == 0 && !t.startSession(s) {
			return
		}
	}
	var wg sync.WaitGroup
	for _, s := range t.sessions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !s.started {
				if !sleep(t.ctx, s.spec.StartDelay.Std()) || !t.ok() || !t.startSession(s) {
					return
				}
			}
			t.driveSession(s)
		}()
	}
	wg.Wait()
}

func (t *trial) prepareSession(ss *spec.SessionSpec, replica, pos int) (*sessionRun, error) {
	key := ss.Name + "#" + fmt.Sprint(replica)
	s := &sessionRun{key: key, name: ss.Name, replica: replica, spec: ss, sinked: map[string]int{}}
	s.seed = seed.Session(t.ts.seed, key)
	s.traceParent, s.traceID = traceParent(s.seed)
	if ss.Input != nil {
		in, err := tmpl.ExpandAny(ss.Input, sessionVars(t.vars, key, ss.Name, replica))
		if err != nil {
			return s, errs.Wrap(errs.KindInvalidSpec, "runner.session", err, "template session input")
		}
		s.input = in.(map[string]any)
	}
	s.baseURLs = map[string]string{}
	for _, up := range t.sc.Spec.Upstreams {
		u, err := t.set.BaseURL(key, up)
		if err != nil {
			return s, err
		}
		s.baseURLs[up] = u
	}
	var err error
	if s.claimsFile, s.outputFile, err = t.tempPaths(pos); err != nil {
		return s, errs.Wrap(errs.KindInternal, "runner.session", err, "allocate session files")
	}
	return s, nil
}

// startSession journals session.started and registers the session with the
// scheduler. The logical "now" handed to the agent is the second-truncated
// wall time of that event, so a replay hands the agent the recorded value.
func (t *trial) startSession(s *sessionRun) bool {
	start := &journal.SessionStart{Name: s.name, Replica: s.replica, Upstreams: s.baseURLs, Seed: s.seed, TraceParent: s.traceParent}
	if s.input != nil {
		raw, err := json.Marshal(s.input)
		if err != nil {
			t.fail("encode input of session "+s.key, err)
			return false
		}
		red, changed := t.env.Redactor.Body("application/json", raw)
		if start.Input = t.putBlob("application/json", red, changed); start.Input == nil {
			return false
		}
	}
	ev, ok := t.append(journal.Event{Kind: journal.KindSessionStarted, Session: s.key, SessionStart: start})
	if !ok {
		return false
	}
	s.started, s.startedAt = true, t.r.clock.Now()
	s.now = ev.Wall.Truncate(time.Second)
	if t.ts.rec != nil {
		if w, ok := recordedSessionStart(t.ts.rec, s.key); ok {
			s.now = w.Truncate(time.Second)
		}
	}
	if t.sched != nil {
		t.sched.SessionStarted(s.key)
	}
	return true
}

func recordedSessionStart(rec *core.Recording, key string) (time.Time, bool) {
	for i := range rec.Events {
		if e := &rec.Events[i]; e.Kind == journal.KindSessionStarted && e.Session == key {
			return e.Wall, true
		}
	}
	return time.Time{}, false
}

// driveSession runs one started session to completion: RunSession under the
// session deadline, SessionFinished, adapter claims, session.finished, then
// claim extraction.
func (t *trial) driveSession(s *sessionRun) {
	rr := t.ts.rr
	timeout := s.spec.Timeout.Or(spec.DefaultSessionTimeout.Std())
	sctx, cancel := context.WithTimeout(t.ctx, timeout)
	defer cancel()
	deadline, _ := sctx.Deadline()
	otlp := ""
	if rr.telemetry != nil {
		otlp = rr.telemetry.Endpoint()
	}
	env, err := sessionEnv(sessionEnvSpec{
		env: rr.env, upstreams: t.sc.Spec.Upstreams, baseURLs: s.baseURLs, run: rr.agentRun,
		scenario: t.sc.Metadata.Name, index: t.ts.index, key: s.key, name: s.name, replica: s.replica,
		seed: s.seed, now: s.now, deadline: deadline, claimsFile: s.claimsFile, outputFile: s.outputFile,
		traceParent: s.traceParent, otlp: otlp,
	})
	if err != nil {
		if t.sched != nil {
			t.sched.SessionFinished(s.key)
		}
		t.fail("build environment of session "+s.key, err)
		return
	}
	sess := &core.Session{
		Key: s.key, Name: s.name, Replica: s.replica, Input: s.input, Upstreams: s.baseURLs, Env: env,
		Seed: s.seed, Now: s.now, TraceParent: s.traceParent, Deadline: deadline, Claims: claimSink{t: t, s: s},
	}
	out, err := t.target.RunSession(sctx, sess)
	// The scheduler must stop waiting for this session before anything
	// else, or the remaining sessions could stall at the barrier.
	if t.sched != nil {
		t.sched.SessionFinished(s.key)
	}
	s.ended = t.r.clock.Now()
	interrupted := t.runCtx.Err() != nil || t.diverged.Load()
	switch {
	case err != nil:
		status := model.SessionFailed
		if interrupted {
			status = model.SessionCancelled
		} else {
			t.fail("target could not drive session "+s.key, err)
		}
		out = &model.SessionOutcome{Session: s.key, Status: status, Error: t.redactText(err.Error())}
	case out == nil:
		t.fail("target returned no outcome for session "+s.key, nil)
		out = &model.SessionOutcome{Session: s.key, Status: model.SessionFailed, Error: "target returned no outcome"}
	}
	switch out.Status {
	case model.SessionCompleted, model.SessionFailed, model.SessionTimeout, model.SessionCrashed, model.SessionCancelled:
	default:
		t.fail(fmt.Sprintf("target reported unknown status %q for session %s", out.Status, s.key), nil)
	}
	if out.Status == model.SessionCancelled && !interrupted && errors.Is(sctx.Err(), context.DeadlineExceeded) && t.ctx.Err() == nil {
		// The session deadline, not a cancellation, ended the session.
		out.Status = model.SessionTimeout
	}
	out.Session = s.key
	t.journalAdapterClaims(s, out.Claims)

	end := &journal.SessionEnd{Status: out.Status, ExitCode: out.ExitCode, Error: t.redactText(out.Error)}
	if len(out.Output) > 0 {
		ct := "text/plain; charset=utf-8"
		if json.Valid(out.Output) {
			ct = "application/json"
		}
		if end.Output = t.putBlob(ct, out.Output, false); end.Output == nil {
			return
		}
	}
	if _, ok := t.append(journal.Event{Kind: journal.KindSessionFinished, Session: s.key, SessionEnd: end}); !ok {
		return
	}
	s.mu.Lock()
	out.Claims = append([]model.Claim(nil), s.claims...)
	s.mu.Unlock()
	s.outcome = out

	if t.ts.rec != nil && claimsFromRecording(t.sc.Spec.Claims) {
		if t.ok() && out.Status != model.SessionCancelled {
			t.replayRecordedClaims(s, end)
		}
		return
	}
	ex := t.ts.sr.extractor
	if ex == nil || !t.ok() || out.Status == model.SessionCancelled {
		return
	}
	claims, err := ex.Extract(t.ctx, t.env, out)
	if err != nil {
		if !t.diverged.Load() && t.runCtx.Err() == nil {
			t.fail(extractionFailedPrefix(s.key), err)
		}
		return
	}
	src := string(t.sc.Spec.Claims.Source)
	for _, c := range claims {
		if err := t.journalClaim(s, c, src, false); err != nil {
			t.fail(extractionFailedPrefix(s.key), err)
			return
		}
	}
}

// claimSink journals claims reported while a session runs.
type claimSink struct {
	t *trial
	s *sessionRun
}

func (k claimSink) Claim(_ context.Context, c model.Claim) error {
	return k.t.journalClaim(k.s, c, k.t.ts.rr.claimSource, true)
}

// journalAdapterClaims journals the claims an adapter returned with the
// session outcome that it did not already report through the sink. Adapters
// may use either channel (or both for the same claim); matching on the
// claim's content keeps each claim journaled exactly once.
func (t *trial) journalAdapterClaims(s *sessionRun, claims []model.Claim) {
	for _, c := range claims {
		c = normalizeClaim(s.key, c, t.ts.rr.claimSource)
		k := claimIdentity(c)
		s.mu.Lock()
		seen := s.sinked[k] > 0
		if seen {
			s.sinked[k]--
		}
		s.mu.Unlock()
		if seen {
			continue
		}
		if err := t.journalClaim(s, c, t.ts.rr.claimSource, false); err != nil {
			t.fail("invalid claim from session "+s.key, err)
			return
		}
	}
}

func normalizeClaim(session string, c model.Claim, source string) model.Claim {
	c.Session, c.Seq = session, 0
	if c.Source == "" {
		c.Source = source
	}
	if c.Outcome == "" {
		c.Outcome = model.ClaimUnknown
	}
	return c
}

func claimIdentity(c model.Claim) string {
	b, _ := json.Marshal(c)
	return string(b)
}

// journalClaim validates, redacts and journals one claim; its Seq orders it
// relative to the exchanges of the trial.
func (t *trial) journalClaim(s *sessionRun, c model.Claim, source string, viaSink bool) error {
	c = normalizeClaim(s.key, c, source)
	if !c.Outcome.Valid() {
		return errs.Newf(errs.KindTarget, "runner.claim", "claim outcome %q is not one of success, failure, partial, pending, unknown", c.Outcome)
	}
	id := claimIdentity(c)
	raw, err := json.Marshal(c)
	if err != nil {
		return errs.Wrap(errs.KindTarget, "runner.claim", err, "encode claim")
	}
	red := c
	if b, changed := t.env.Redactor.Body("application/json", raw); changed {
		red = model.Claim{}
		if err := json.Unmarshal(b, &red); err != nil {
			return errs.Wrap(errs.KindInternal, "runner.claim", err, "redacted claim is not valid JSON")
		}
	}
	ev, ok := t.append(journal.Event{Kind: journal.KindClaim, Session: s.key, Claim: &red})
	if !ok {
		return errs.New(errs.KindStore, "runner.claim", "journal is not writable")
	}
	red.Seq = ev.Seq
	s.mu.Lock()
	s.claims = append(s.claims, red)
	if viaSink {
		s.sinked[id]++
	}
	s.mu.Unlock()
	return nil
}
