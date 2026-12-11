package runner

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/seed"
)

// ExecuteTrial implements core.TrialExecutor for distributed workers. The
// trial runs in a temporary work directory; the returned artifacts hold the
// result and, in memory, every blob the journal references plus the journal
// itself, so the work directory is gone when ExecuteTrial returns. The
// result is not recorded: the coordinator records it under its fence.
//
// Per-run resources (forwarders, systems of record, plugin host, compiled
// assertions) are built once per run and cached until the run has had no
// trial in flight for Options.IdleTimeout. The guard authorizes each run on
// this worker before its resources are built, because the worker is the
// process that contacts the declared targets.
func (r *Runner) ExecuteTrial(ctx context.Context, task *core.TrialTask) (*core.TrialArtifacts, error) {
	const op = "runner.execute"
	if task == nil || task.Bundle == nil {
		return nil, errs.New(errs.KindInternal, op, "task and bundle are required")
	}
	if task.Run.Mode == model.ModeReplay {
		return nil, errs.New(errs.KindUsage, op, "replays execute locally, not on distributed workers")
	}
	if task.Index < 0 || task.Attempt < 1 {
		return nil, errs.Newf(errs.KindInternal, op, "invalid task index %d attempt %d", task.Index, task.Attempt)
	}
	rr, release, err := r.cache.acquire(ctx, task)
	if err != nil {
		return nil, err
	}
	defer release()
	sr, ok := rr.scenarios[task.Scenario]
	if !ok {
		return nil, errs.Newf(errs.KindNotFound, op, "run %s has no scenario %q", task.Run.ID, task.Scenario)
	}
	work, err := os.MkdirTemp(r.tempDir, "crucible-task-")
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, op, err, "create work directory")
	}
	defer os.RemoveAll(work)
	blobs := journal.FileBlobs{Dir: filepath.Join(work, "blobs")}
	o, err := r.runTrial(ctx, &trialSpec{
		rr: rr, sr: sr, index: task.Index, attempt: task.Attempt,
		seed:   seed.Trial(sr.seed, task.Scenario, task.Index),
		forced: task.SchedulePrefix, journalPath: filepath.Join(work, "journal.jsonl"), blobs: blobs,
	})
	if err != nil {
		return nil, err
	}
	o.result.Worker = r.worker
	digests := referencedDigests(o.events)
	digests = append(digests, o.result.JournalBlob)
	mem := memBlobs{}
	for _, d := range digests {
		if _, done := mem[d]; done {
			continue
		}
		data, err := blobs.Get(context.WithoutCancel(ctx), d)
		if err != nil {
			return nil, errs.Wrap(errs.KindInternal, op, err, fmt.Sprintf("journal of %s references blob %s that was not stored", o.result.Key(), d))
		}
		mem[d] = data
	}
	out := make([]string, 0, len(mem))
	for d := range mem {
		out = append(out, d)
	}
	sort.Strings(out)
	return &core.TrialArtifacts{Result: *o.result, Blobs: mem, BlobDigests: out}, nil
}

// referencedDigests returns every blob digest referenced by journal events.
func referencedDigests(events []journal.Event) []string {
	var out []string
	add := func(b *journal.Body) {
		if b != nil && b.Digest != "" {
			out = append(out, b.Digest)
		}
	}
	for i := range events {
		e := &events[i]
		if s := e.SessionStart; s != nil {
			add(s.Input)
		}
		if s := e.SessionEnd; s != nil {
			add(s.Output)
			add(s.Stdout)
			add(s.Stderr)
		}
		if q := e.Request; q != nil {
			add(q.Body)
		}
		if p := e.Response; p != nil {
			add(p.UpstreamBody)
			add(p.ClientBody)
		}
		if s := e.Snapshot; s != nil {
			add(s.Rows)
		}
	}
	return out
}

// memBlobs is an immutable in-memory blob reader.
type memBlobs map[string][]byte

func (m memBlobs) Get(_ context.Context, d string) ([]byte, error) {
	b, ok := m[d]
	if !ok {
		return nil, fmt.Errorf("runner: blob %s: %w", d, fs.ErrNotExist)
	}
	return append([]byte(nil), b...), nil
}

// resourceCache keeps per-run resources for ExecuteTrial.
type resourceCache struct {
	r    *Runner
	idle time.Duration

	mu      sync.Mutex
	entries map[ids.RunID]*cacheEntry
	closed  bool
	stop    chan struct{}
	done    chan struct{}
}

type cacheEntry struct {
	bundleDigest string
	ready        chan struct{}
	rr           *runRes
	err          error
	refs         int
	lastUsed     time.Time
}

func newResourceCache(r *Runner, idle time.Duration) *resourceCache {
	return &resourceCache{r: r, idle: idle, entries: map[ids.RunID]*cacheEntry{}}
}

// acquire returns the resources of the task's run, building them on first
// use; concurrent first uses share one build. release must be called when
// the trial is done.
func (c *resourceCache) acquire(ctx context.Context, task *core.TrialTask) (*runRes, func(), error) {
	id := task.Run.ID
	digest := task.Bundle.Digest()
	if task.Run.BundleDigest != "" && task.Run.BundleDigest != digest {
		return nil, nil, errs.Newf(errs.KindInternal, "runner.execute", "task bundle digest %s does not match run %s (%s)", digest, id, task.Run.BundleDigest)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, errs.New(errs.KindUnavailable, "runner.execute", "runner is closed")
	}
	if c.stop == nil {
		c.stop, c.done = make(chan struct{}), make(chan struct{})
		go c.janitor()
	}
	e, ok := c.entries[id]
	if ok && e.bundleDigest != digest {
		c.mu.Unlock()
		return nil, nil, errs.Newf(errs.KindConflict, "runner.execute", "run %s was seen with a different bundle", id)
	}
	build := !ok
	if build {
		e = &cacheEntry{bundleDigest: digest, ready: make(chan struct{})}
		c.entries[id] = e
	}
	e.refs++
	c.mu.Unlock()

	if build {
		e.rr, e.err = c.r.buildTaskResources(context.WithoutCancel(ctx), task)
		close(e.ready)
	} else {
		select {
		case <-e.ready:
		case <-ctx.Done():
			c.release(id, e)
			return nil, nil, ctx.Err()
		}
	}
	if e.err != nil {
		c.mu.Lock()
		if c.entries[id] == e {
			// Do not cache failures: the next task retries the build.
			delete(c.entries, id)
		}
		e.refs--
		c.mu.Unlock()
		return nil, nil, e.err
	}
	return e.rr, func() { c.release(id, e) }, nil
}

func (c *resourceCache) release(_ ids.RunID, e *cacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e.refs--
	e.lastUsed = time.Now()
}

func (c *resourceCache) janitor() {
	defer close(c.done)
	tick := max(c.idle/4, 10*time.Millisecond)
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			c.evict(time.Now(), false)
		}
	}
}

// evict closes idle entries (all unused entries when all is set).
func (c *resourceCache) evict(now time.Time, all bool) {
	var victims []*cacheEntry
	c.mu.Lock()
	for id, e := range c.entries {
		select {
		case <-e.ready:
		default:
			continue
		}
		if e.refs == 0 && e.err == nil && (all || now.Sub(e.lastUsed) >= c.idle) {
			victims = append(victims, e)
			delete(c.entries, id)
		}
	}
	c.mu.Unlock()
	for _, e := range victims {
		c.r.log.Debug("releasing idle run resources", "run", string(e.rr.id))
		c.r.closeResources(e.rr, c.r.log)
	}
}

func (c *resourceCache) close(_ context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	stop, done := c.stop, c.done
	c.mu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
	c.evict(time.Now(), true)
	c.mu.Lock()
	busy := len(c.entries)
	c.mu.Unlock()
	if busy > 0 {
		return errs.Newf(errs.KindInternal, "runner.close", "%d runs still have trials in flight", busy)
	}
	return nil
}

// buildTaskResources loads a task's bundle, authorizes the run on this
// worker and builds its resources.
func (r *Runner) buildTaskResources(ctx context.Context, task *core.TrialTask) (*runRes, error) {
	env, scenarios, project, err := task.Bundle.Load()
	if err != nil {
		return nil, wrapKind(errs.KindInvalidSpec, "runner.execute", err, "load bundle")
	}
	if r.policy != nil {
		if err := r.policy.authorizeTask(env); err != nil {
			r.log.Warn("task refused by the worker policy", "run", string(task.Run.ID), "err", err)
			return nil, err
		}
	}
	if err := r.c.Guard.Authorize(ctx, core.GuardRequest{
		Run: task.Run.ID, Actor: r.actor, Env: env, Project: project, Scenarios: scenarios, Mode: model.ModeLive,
	}); err != nil {
		return nil, err
	}
	runKey, err := newRunKey()
	if err != nil {
		return nil, err
	}
	return r.buildResources(ctx, resourceSpec{
		id: task.Run.ID, mode: model.ModeLive, seed: task.Run.Seed, label: task.Run.Label,
		env: env, project: project, scenarios: scenarios, runKey: runKey,
	})
}
