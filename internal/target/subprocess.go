package target

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/target/proc"
)

// Tunables that tests shorten; the defaults are the documented behaviour.
var (
	// killGrace is how long the process group gets after SIGTERM before
	// SIGKILL.
	killGrace = 5 * time.Second
	// claimPoll is the claims file polling interval.
	claimPoll = 50 * time.Millisecond
)

const (
	// maxCapture bounds captured stdout and stderr each.
	maxCapture = 1 << 20
	// maxOutputFile bounds CRUCIBLE_OUTPUT_FILE.
	maxOutputFile = 16 << 20
	// maxClaimLine bounds one claims-file line.
	maxClaimLine = 16 << 20
	// maxClaimsBytes bounds the claims file as a whole.
	maxClaimsBytes = 64 << 20
	// drainWait bounds how long output readers may take to see EOF after
	// the process group was killed (a descendant that left the group could
	// hold the pipes open indefinitely).
	drainWait = 3 * time.Second
)

// subprocessTarget starts one process per session. The child's environment
// contains exactly: the inheritEnv variables present in Crucible's own
// environment, the configured env (templated, secrets resolved), the
// CRUCIBLE_* protocol variables, and the session's injected variables.
type subprocessTarget struct {
	trial   *core.TrialEnv
	argv    []string
	dir     string
	env     map[string]string
	inherit []string

	mu     sync.Mutex
	active map[*proc.Process]struct{}
	closed bool
}

func newSubprocess(ctx context.Context, trial *core.TrialEnv, cfg *spec.SubprocessTarget) (core.Target, error) {
	if len(cfg.Command) == 0 || cfg.Command[0] == "" {
		return nil, errs.New(errs.KindInvalidSpec, "target.new", "target.subprocess.command must contain at least the executable")
	}
	env, err := expandStrings(ctx, trial, "subprocess.env", cfg.Env)
	if err != nil {
		return nil, err
	}
	return &subprocessTarget{
		trial:   trial,
		argv:    append([]string(nil), cfg.Command...),
		dir:     cfg.Dir,
		env:     env,
		inherit: append([]string(nil), cfg.InheritEnv...),
		active:  map[*proc.Process]struct{}{},
	}, nil
}

// Termination reasons decided by the supervisor.
const (
	reasonNone      = ""
	reasonTimeout   = "timeout"
	reasonCancelled = "cancelled"
	reasonJournal   = "journal"
)

// RunSession implements core.Target.
func (t *subprocessTarget) RunSession(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
	if s.Claims == nil {
		return nil, errs.New(errs.KindInternal, "target.subprocess", "session has no claim sink")
	}
	red := t.trial.Redactor
	out := &model.SessionOutcome{Session: s.Key, Started: time.Now().UTC()}
	defer func() { out.Finished = time.Now().UTC() }()

	workDir, err := os.MkdirTemp("", "crucible-session-")
	if err != nil {
		return nil, errs.Wrap(errs.KindUnavailable, "target.subprocess", err, "cannot create the session work directory")
	}
	defer os.RemoveAll(workDir)
	claimsPath := filepath.Join(workDir, "claims.jsonl")
	outputPath := filepath.Join(workDir, "output")
	// The claims file exists before the agent starts so that it can append
	// without creating it, and so that the tailer can open it immediately.
	if err := os.WriteFile(claimsPath, nil, 0o600); err != nil {
		return nil, errs.Wrap(errs.KindUnavailable, "target.subprocess", err, "cannot create the claims file")
	}
	input := []byte("{}\n")
	if s.Input != nil {
		b, err := json.Marshal(s.Input)
		if err != nil {
			return nil, errs.Wrap(errs.KindInvalidSpec, "target.subprocess", err, "session input cannot be encoded as JSON")
		}
		input = append(b, '\n')
	}
	envList, err := t.buildEnv(s, claimsPath, outputPath)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "target.subprocess", err, "invalid target environment")
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, errs.New(errs.KindCancelled, "target.subprocess", "target is closed")
	}
	p, err := proc.Start(proc.Spec{Path: t.argv[0], Args: t.argv[1:], Dir: t.dir, Env: envList})
	if err != nil {
		t.mu.Unlock()
		return nil, (&errs.Error{Kind: errs.KindTarget, Op: "target.subprocess", Subject: t.argv[0], Msg: "cannot start the agent process", Err: err,
			Hint: "check target.subprocess.command and dir in the environment file; the executable is looked up on Crucible's PATH, not the agent's"})
	}
	t.active[p] = struct{}{}
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		delete(t.active, p)
		t.mu.Unlock()
	}()

	stdout, stderr := &proc.Capped{Limit: maxCapture}, &proc.Capped{Limit: maxCapture}
	var readers sync.WaitGroup
	readers.Add(2)
	go func() { defer readers.Done(); _, _ = io.Copy(stdout, p.Stdout) }()
	go func() { defer readers.Done(); _, _ = io.Copy(stderr, p.Stderr) }()
	go func() {
		// An agent that never reads its stdin must not block here forever:
		// Reap closes the pipe and the write fails.
		_, _ = p.Stdin.Write(input)
		p.CloseStdin()
	}()

	pump := newClaimPump(ctx, s.Claims, red, s.Key, "subprocess")
	tl := newTailer(claimsPath, pump)
	go tl.run()

	reason := t.supervise(ctx, s, p, pump)

	// The leader is gone. Nothing it started may outlive the session: a
	// stray helper would keep acting on the systems of record.
	if p.GroupAlive() {
		slog.Debug("killing processes that outlived the agent", "session", s.Key, "pgid", p.Pid())
	}
	p.Reap()
	if !waitTimeout(&readers, drainWait) {
		_ = p.Stdout.Close()
		_ = p.Stderr.Close()
		readers.Wait()
	}
	tl.stop() // final drain after the process is gone, including an unterminated last line
	pump.close()
	p.Close()

	claims, invalid, sinkErr := pump.result()
	if sinkErr != nil {
		return nil, errs.Wrap(errs.KindStore, "target.subprocess", sinkErr, "journaling a claim failed")
	}
	out.Claims = claims
	exit, _ := p.Exit()
	switch {
	case reason == reasonTimeout:
		out.Status = model.SessionTimeout
		out.Error = "session deadline exceeded; the agent's process group was terminated"
	case reason == reasonCancelled:
		out.Status = model.SessionCancelled
		out.Error = "session cancelled; the agent's process group was terminated"
	case exit.Signaled:
		out.Status = model.SessionCrashed
		out.Error = "agent process " + exit.String()
	case exit.Code == 0:
		out.Status = model.SessionCompleted
		code := 0
		out.ExitCode = &code
	default:
		out.Status = model.SessionFailed
		code := exit.Code
		out.ExitCode = &code
		out.Error = "agent process exited with status " + strconv.Itoa(code)
	}
	if out.Status == model.SessionFailed || out.Status == model.SessionCrashed {
		if tail := snippet(red, stderr.Tail(1024), 1024, true); tail != "" {
			out.Error += "; stderr ends: " + tail
		}
	}
	failOnInvalidClaims(out, invalid)

	// Output: the output file if the agent wrote one, else stdout.
	raw, truncated, fromFile := stdout.Bytes(), stdout.Truncated(), false
	if data, trunc, ok := readOutputFile(outputPath); ok {
		raw, truncated, fromFile = data, trunc, true
	}
	finishOutput(red, raw, out)
	jctx := context.WithoutCancel(ctx)
	if truncated {
		which := "stdout"
		if fromFile {
			which = "CRUCIBLE_OUTPUT_FILE"
		}
		t.note(jctx, s, "session.output_truncated", fmt.Sprintf("the session output (%s) exceeded its capture limit and was truncated", which))
	}
	t.captureNote(jctx, s, "stderr", stderr)
	if fromFile {
		t.captureNote(jctx, s, "stdout", stdout)
	}
	return out, nil
}

// buildEnv assembles the child environment. Later layers win: configured env
// < protocol defaults < the session's injected variables < variables owned
// by this adapter. Injected upstream base URLs therefore cannot be shadowed
// by a configured env entry.
func (t *subprocessTarget) buildEnv(s *core.Session, claimsPath, outputPath string) ([]string, error) {
	upstreams := "{}"
	if len(s.Upstreams) > 0 {
		b, err := json.Marshal(s.Upstreams)
		if err != nil {
			return nil, err
		}
		upstreams = string(b)
	}
	scenario := ""
	if t.trial.Scenario != nil {
		scenario = t.trial.Scenario.Metadata.Name
	}
	defaults := map[string]string{
		"CRUCIBLE_PROTOCOL":        ProtocolVersion,
		"CRUCIBLE_RUN_ID":          string(t.trial.Run),
		"CRUCIBLE_SCENARIO":        scenario,
		"CRUCIBLE_TRIAL":           strconv.Itoa(t.trial.Index),
		"CRUCIBLE_SESSION":         s.Key,
		"CRUCIBLE_SESSION_NAME":    s.Name,
		"CRUCIBLE_SESSION_REPLICA": strconv.Itoa(s.Replica),
		"CRUCIBLE_SEED":            s.Seed.String(),
		"CRUCIBLE_NOW":             s.Now.UTC().Format(time.RFC3339Nano),
		"CRUCIBLE_UPSTREAMS":       upstreams,
	}
	if !s.Deadline.IsZero() {
		defaults["CRUCIBLE_DEADLINE"] = s.Deadline.UTC().Format(time.RFC3339Nano)
	}
	if s.TraceParent != "" {
		defaults["TRACEPARENT"] = s.TraceParent
	}
	layer := map[string]string{}
	for k, v := range defaults {
		if _, set := s.Env[k]; !set {
			layer[k] = v
		}
	}
	adapter := map[string]string{
		"CRUCIBLE_CLAIMS_FILE": claimsPath,
		"CRUCIBLE_OUTPUT_FILE": outputPath,
	}
	return proc.BuildEnv(lookupEnv, t.inherit, t.env, layer, s.Env, adapter)
}

// supervise waits for the process to end on its own or decides why it must be
// stopped, and stops it: SIGTERM to the whole group, a grace period, then
// SIGKILL.
func (t *subprocessTarget) supervise(ctx context.Context, s *core.Session, p *proc.Process, pump *claimPump) string {
	var timerC <-chan time.Time
	if !s.Deadline.IsZero() {
		tm := time.NewTimer(time.Until(s.Deadline))
		defer tm.Stop()
		timerC = tm.C
	}
	exitedFirst := func() bool {
		select {
		case <-p.Done():
			return true
		default:
			return false
		}
	}
	select {
	case <-p.Done():
		return reasonNone
	case <-timerC:
		if exitedFirst() {
			return reasonNone
		}
		p.Terminate(killGrace)
		return reasonTimeout
	case <-ctx.Done():
		if exitedFirst() {
			return reasonNone
		}
		p.Terminate(killGrace)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return reasonTimeout
		}
		return reasonCancelled
	case <-pump.fatal:
		p.Terminate(killGrace)
		return reasonJournal
	}
}

func waitTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

func readOutputFile(path string) (data []byte, truncated, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, false
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxOutputFile+1))
	if err != nil {
		return nil, false, false
	}
	if len(b) > maxOutputFile {
		return b[:maxOutputFile], true, true
	}
	return b, false, true
}

// captureNote journals a captured stream that the session outcome does not
// carry (the outcome has a single Output). The bytes go to the blob store,
// redacted, and a note names the blob, so the stream is part of the trial's
// record without being re-interpreted anywhere.
func (t *subprocessTarget) captureNote(ctx context.Context, s *core.Session, name string, c *proc.Capped) {
	if c.Total() == 0 {
		return
	}
	data, _ := t.trial.Redactor.Body("text/plain", c.Bytes())
	msg := fmt.Sprintf("%s of session %s: %d bytes", name, s.Key, c.Total())
	if c.Truncated() {
		msg += fmt.Sprintf(" (first %d bytes kept)", len(data))
	}
	if t.trial.Blobs != nil {
		d, err := t.trial.Blobs.Put(ctx, data)
		if err != nil {
			slog.Warn("cannot store captured stream", "session", s.Key, "stream", name, "error", err)
			return
		}
		msg += "; blob " + d
	} else {
		if len(data) > 2048 {
			data = data[len(data)-2048:]
		}
		msg += "; tail: " + string(data)
	}
	t.note(ctx, s, "session."+name, msg)
}

func (t *subprocessTarget) note(ctx context.Context, s *core.Session, code, msg string) {
	_, err := t.trial.Journal.Append(ctx, journal.Event{Kind: journal.KindNote, Session: s.Key, Note: &journal.Note{Code: code, Message: msg}})
	if err != nil {
		slog.Warn("cannot journal session note", "session", s.Key, "code", code, "error", err)
	}
}

// Close implements core.Target. Sessions have ended by now; any process still
// registered belongs to a session whose caller gave up, and is killed.
func (t *subprocessTarget) Close(context.Context) error {
	t.mu.Lock()
	t.closed = true
	live := make([]*proc.Process, 0, len(t.active))
	for p := range t.active {
		live = append(live, p)
	}
	t.mu.Unlock()
	for _, p := range live {
		p.Kill()
	}
	return nil
}
