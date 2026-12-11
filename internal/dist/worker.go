package dist

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// Defaults for WorkerConfig.
const (
	DefaultShutdownGrace = 30 * time.Second
	DefaultLeaseWait     = 20 * time.Second
	DefaultDelivery      = 5 * time.Minute
)

// WorkerConfig configures a Worker. Client, Executor and ID are required.
type WorkerConfig struct {
	Client   *Client
	Executor core.TrialExecutor
	// Capacity is the number of trials executed concurrently (default 1).
	Capacity int
	ID       ids.WorkerID
	Logger   *slog.Logger
	// Hostname and Labels are reported at registration.
	Hostname string
	Labels   map[string]string
	// ShutdownGrace is how long running trials may continue after the
	// worker's context is cancelled before they are aborted and reported
	// as retryable failures. Zero means DefaultShutdownGrace; a negative
	// value aborts immediately.
	ShutdownGrace time.Duration
	// LeaseWait is the long-poll duration of lease requests (default 20s).
	LeaseWait time.Duration
	// DeliveryTimeout bounds uploading a finished trial's blobs and
	// completing it, including retries of transient failures (default
	// 5m). The heartbeat keeps the lease alive meanwhile, so without a
	// bound a coordinator that keeps failing would pin the task forever;
	// on expiry the attempt is reported as a retryable failure.
	DeliveryTimeout time.Duration
}

// Worker leases trials from a coordinator and executes them.
type Worker struct {
	cfg     WorkerConfig
	log     *slog.Logger
	bundles *bundleCache
}

// NewWorker validates cfg and applies defaults.
func NewWorker(cfg WorkerConfig) (*Worker, error) {
	const op = "worker.new"
	switch {
	case cfg.Client == nil:
		return nil, errs.New(errs.KindConfig, op, "a coordinator client is required").WithHint("set CRUCIBLE_COORDINATOR_URL")
	case cfg.Executor == nil:
		return nil, errs.New(errs.KindConfig, op, "a trial executor is required")
	case cfg.ID == "":
		return nil, errs.New(errs.KindConfig, op, "a worker id is required")
	}
	if cfg.Capacity <= 0 {
		cfg.Capacity = 1
	}
	if cfg.Capacity > maxLeaseBatch {
		return nil, errs.Newf(errs.KindConfig, op, "capacity %d exceeds %d", cfg.Capacity, maxLeaseBatch)
	}
	if cfg.ShutdownGrace == 0 {
		cfg.ShutdownGrace = DefaultShutdownGrace
	}
	if cfg.LeaseWait <= 0 {
		cfg.LeaseWait = DefaultLeaseWait
	}
	if cfg.DeliveryTimeout <= 0 {
		cfg.DeliveryTimeout = DefaultDelivery
	}
	if cfg.Hostname == "" {
		h, err := os.Hostname()
		if err != nil || h == "" {
			h = "unknown-host"
		}
		cfg.Hostname = h
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Worker{cfg: cfg, log: cfg.Logger.With("worker", string(cfg.ID)), bundles: &bundleCache{m: map[ids.RunID]*spec.Bundle{}}}, nil
}

// Causes with which a trial's context is cancelled.
var (
	errLeaseLost       = errors.New("lease lost")
	errCancelRequested = errors.New("cancellation requested by the coordinator")
	errShutdown        = errors.New("worker shutting down")
)

// Run registers the worker and executes leased trials until ctx is
// cancelled. Shutdown is graceful: leasing stops at once, running trials
// get ShutdownGrace to finish and upload, and trials still running after
// that are aborted and reported as retryable failures so another worker
// picks them up without waiting for lease expiry. Run returns nil after a
// clean shutdown and an error only for unrecoverable configuration problems
// (rejected credentials, invalid registration).
func (w *Worker) Run(ctx context.Context) error {
	if err := w.register(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	w.log.Info("worker started", "capacity", w.cfg.Capacity)

	// Trials run under their own root context so that cancelling ctx stops
	// leasing without killing trials that are still within the grace
	// period.
	execCtx, abort := context.WithCancelCause(context.Background())
	defer abort(nil)
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		running int
		freed   = make(chan struct{}, w.cfg.Capacity)
	)
	bo := newBackoff(100*time.Millisecond, 10*time.Second)
	var runErr error
loop:
	for ctx.Err() == nil {
		mu.Lock()
		free := w.cfg.Capacity - running
		mu.Unlock()
		if free == 0 {
			select {
			case <-ctx.Done():
				break loop
			case <-freed:
			}
			continue
		}
		leases, err := w.cfg.Client.Lease(ctx, w.cfg.ID, free, w.cfg.LeaseWait)
		if err != nil {
			switch {
			case ctx.Err() != nil:
				break loop
			case errs.Is(err, errs.KindNotFound):
				// The coordinator does not know us (for example a fresh
				// database behind it): register again.
				w.log.Warn("coordinator does not know this worker; registering again")
				if err := w.register(ctx); err != nil && ctx.Err() == nil {
					runErr = err
					break loop
				}
			case Transient(err):
				w.log.Warn("lease request failed; retrying", "error", err)
				if bo.sleep(ctx) != nil {
					break loop
				}
			default:
				runErr = err
				break loop
			}
			continue
		}
		bo.reset()
		for _, lt := range leases {
			mu.Lock()
			running++
			mu.Unlock()
			wg.Add(1)
			go func(lt LeasedTask) {
				defer wg.Done()
				defer func() {
					mu.Lock()
					running--
					mu.Unlock()
					select {
					case freed <- struct{}{}:
					default:
					}
				}()
				w.execute(execCtx, lt)
			}(lt)
		}
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	mu.Lock()
	n := running
	mu.Unlock()
	if n > 0 {
		w.log.Info("stopping: waiting for running trials", "running", n, "grace", w.cfg.ShutdownGrace)
	}
	if w.cfg.ShutdownGrace < 0 {
		abort(errShutdown)
	}
	grace := time.NewTimer(max(w.cfg.ShutdownGrace, 0))
	defer grace.Stop()
	select {
	case <-done:
	case <-grace.C:
		abort(errShutdown)
		<-done
	}
	w.cfg.Client.CloseIdleConnections()
	w.log.Info("worker stopped")
	return runErr
}

func (w *Worker) register(ctx context.Context) error {
	req := &RegisterRequest{ID: w.cfg.ID, Hostname: w.cfg.Hostname, Version: buildinfo.Get().Version, Capacity: w.cfg.Capacity, Labels: w.cfg.Labels}
	bo := newBackoff(200*time.Millisecond, 10*time.Second)
	for {
		err := w.cfg.Client.Register(ctx, req)
		if err == nil {
			return nil
		}
		if !Transient(err) {
			return err
		}
		w.log.Warn("registration failed; retrying", "error", err)
		if err := bo.sleep(ctx); err != nil {
			return err
		}
	}
}

// execute runs one leased trial to a reported end: completed, failed,
// cancelled, or silently abandoned when the lease was lost (the
// coordinator has already given the trial to someone else, so nothing this
// worker reports could be accepted).
func (w *Worker) execute(execCtx context.Context, lt LeasedTask) {
	token := lt.Lease.Token
	log := w.log.With("trial", trialKey(lt.Task), "attempt", lt.Task.Attempt, "token", token)
	trialCtx, cancel := context.WithCancelCause(execCtx)
	defer cancel(nil)

	hbStop := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		w.heartbeat(trialCtx, cancel, lt.Lease, hbStop, log)
	}()
	stopHeartbeat := func() {
		select {
		case <-hbStop:
		default:
			close(hbStop)
		}
		<-hbDone
	}
	defer stopHeartbeat()

	arts, err := w.run(trialCtx, lt)
	if cause := context.Cause(trialCtx); cause != nil {
		stopHeartbeat()
		switch {
		case errors.Is(cause, errLeaseLost):
			log.Warn("lease lost; trial abandoned")
		case errors.Is(cause, errCancelRequested):
			log.Info("trial cancelled by the coordinator")
			w.reportFail(token, "cancelled at the coordinator's request", false, log)
		default:
			log.Warn("trial aborted", "cause", cause)
			w.reportFail(token, "aborted: "+cause.Error(), true, log)
		}
		return
	}
	if err != nil {
		stopHeartbeat()
		retry := executorRetryable(err)
		log.Warn("trial could not be executed", "error", err, "retryable", retry)
		w.reportFail(token, err.Error(), retry, log)
		return
	}

	// The heartbeat keeps running while blobs upload and the result is
	// completed: the lease must stay valid until the coordinator accepted.
	digests := artifactDigests(arts)
	dctx, dcancel := context.WithTimeout(trialCtx, w.cfg.DeliveryTimeout)
	err = w.deliver(dctx, token, arts, digests)
	dcancel()
	cause := context.Cause(trialCtx)
	stopHeartbeat()
	switch {
	case err == nil:
		log.Debug("trial completed", "verdict", arts.Result.Verdict)
	case errs.Is(err, errs.KindStaleFence) || errors.Is(cause, errLeaseLost):
		log.Warn("result discarded: lease no longer current", "error", err)
	case errors.Is(cause, errCancelRequested):
		w.reportFail(token, "cancelled at the coordinator's request", false, log)
	case cause != nil:
		w.reportFail(token, "aborted while delivering the result: "+cause.Error(), true, log)
	default:
		log.Error("result could not be delivered", "error", err)
		w.reportFail(token, "result delivery failed: "+err.Error(), Transient(err), log)
	}
}

// run fetches the bundle and executes the trial.
func (w *Worker) run(ctx context.Context, lt LeasedTask) (*core.TrialArtifacts, error) {
	bundle, err := w.bundle(ctx, lt.Task.Run)
	if err != nil {
		return nil, err
	}
	task := &core.TrialTask{
		Run: lt.Task.Run, Bundle: bundle, Scenario: lt.Task.Scenario, Index: lt.Task.Index,
		Attempt: lt.Task.Attempt, SchedulePrefix: lt.Task.SchedulePrefix,
	}
	arts, err := w.cfg.Executor.ExecuteTrial(ctx, task)
	if err != nil {
		return nil, err
	}
	if arts == nil {
		return nil, errs.New(errs.KindInternal, "worker.execute", "executor returned no artifacts")
	}
	r := &arts.Result
	if r.Run != lt.Task.Run.ID || r.Scenario != lt.Task.Scenario || r.Index != lt.Task.Index {
		return nil, errs.Newf(errs.KindInternal, "worker.execute", "executor returned a result for %s, not the leased trial %s", r.Key(), trialKey(lt.Task))
	}
	r.Attempt = lt.Task.Attempt
	r.Worker = string(w.cfg.ID)
	return arts, nil
}

// executorRetryable: specification, configuration and guard problems will
// fail the same way on every worker; anything else (infrastructure,
// timeouts, internal errors) may not.
func executorRetryable(err error) bool {
	switch errs.KindOf(err) {
	case errs.KindInvalidSpec, errs.KindUsage, errs.KindConfig, errs.KindGuard:
		return false
	}
	return true
}

func artifactDigests(arts *core.TrialArtifacts) []string {
	seen := map[string]bool{}
	var out []string
	add := func(d string) {
		if d != "" && !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	add(arts.Result.JournalBlob)
	for _, d := range arts.BlobDigests {
		add(d)
	}
	return out
}

// deliver uploads the blobs the coordinator lacks and completes the lease,
// retrying transient failures until ctx ends.
func (w *Worker) deliver(ctx context.Context, token int64, arts *core.TrialArtifacts, digests []string) error {
	for round := 0; ; round++ {
		if err := w.upload(ctx, arts.Blobs, digests); err != nil {
			return err
		}
		var acc *Accepted
		err := retryTransient(ctx, func(ctx context.Context) error {
			var err error
			acc, err = w.cfg.Client.Complete(ctx, token, &CompleteRequest{Result: arts.Result, Blobs: digests})
			return err
		})
		// Missing blobs (a coordinator restore, a race with garbage
		// collection) are re-uploaded once.
		if errs.Is(err, errs.KindConflict) && round == 0 {
			continue
		}
		if err != nil {
			return err
		}
		if !acc.Accepted {
			return errs.Newf(errs.KindInternal, "worker.complete", "coordinator did not accept the result (state %s)", acc.State)
		}
		return nil
	}
}

func (w *Worker) upload(ctx context.Context, blobs journal.BlobReader, digests []string) error {
	if len(digests) == 0 {
		return nil
	}
	var missing []string
	err := retryTransient(ctx, func(ctx context.Context) error {
		var err error
		missing, err = w.cfg.Client.MissingBlobs(ctx, digests)
		return err
	})
	if err != nil {
		return err
	}
	for _, d := range missing {
		if blobs == nil {
			return errs.Newf(errs.KindInternal, "worker.upload", "blob %s is referenced but the executor provided no blob reader", d)
		}
		data, err := blobs.Get(ctx, d)
		if err != nil {
			return errs.Wrap(errs.KindInternal, "worker.upload", err, "read local blob "+d)
		}
		if got := journal.Digest(data); got != d {
			return errs.Newf(errs.KindInternal, "worker.upload", "local blob %s digests to %s", d, got)
		}
		if err := retryTransient(ctx, func(ctx context.Context) error { return w.cfg.Client.PutBlob(ctx, d, data) }); err != nil {
			return err
		}
	}
	return nil
}

// heartbeat extends the lease every TTL/3 until stopped. It cancels the
// trial with errLeaseLost when the coordinator reports the lease lost, or
// when no heartbeat has succeeded for a full TTL (the lease must be
// presumed expired by the database clock even if the coordinator is
// unreachable), and with errCancelRequested when cancellation is requested.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, l Lease, stop <-chan struct{}, log *slog.Logger) {
	ttl := time.Duration(l.TTLMs) * time.Millisecond
	if ttl <= 0 {
		ttl = DefaultLeaseTTL
	}
	interval := ttl / 3
	// Measured on the local monotonic clock from when the lease arrived,
	// so clock skew between worker and database cannot extend it.
	validUntil := time.Now().Add(ttl)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-t.C:
		}
		sent := time.Now()
		hctx, hcancel := context.WithTimeout(ctx, interval)
		hb, err := w.cfg.Client.Heartbeat(hctx, l.Token)
		hcancel()
		switch {
		case err == nil:
			validUntil = sent.Add(ttl)
			if hb.Cancel {
				cancel(errCancelRequested)
				return
			}
		case errs.Is(err, errs.KindLeaseLost) || errs.Is(err, errs.KindNotFound) || errs.Is(err, errs.KindStaleFence):
			cancel(errLeaseLost)
			return
		case ctx.Err() != nil:
			return
		default:
			if time.Now().After(validUntil) {
				log.Warn("no successful heartbeat for a full lease TTL; presuming the lease lost", "error", err)
				cancel(errLeaseLost)
				return
			}
			log.Warn("heartbeat failed; will retry", "error", err)
		}
	}
}

// reportFail tells the coordinator the attempt ended without a result. It
// uses its own bounded context because the trial context is usually
// already cancelled at this point.
func (w *Worker) reportFail(token int64, msg string, retryable bool, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := retryTransient(ctx, func(ctx context.Context) error {
		_, err := w.cfg.Client.Fail(ctx, token, &FailRequest{Error: msg, Retryable: retryable})
		return err
	})
	switch {
	case err == nil:
	case errs.Is(err, errs.KindStaleFence):
		log.Info("failure report not needed: lease no longer current")
	default:
		log.Warn("could not report failure; the lease will expire instead", "error", err)
	}
}

// bundleCache holds the bundles of runs this worker executed. Bundles are
// immutable, so entries never go stale.
type bundleCache struct {
	mu sync.Mutex
	m  map[ids.RunID]*spec.Bundle
}

func (w *Worker) bundle(ctx context.Context, run model.Run) (*spec.Bundle, error) {
	w.bundles.mu.Lock()
	defer w.bundles.mu.Unlock()
	if b, ok := w.bundles.m[run.ID]; ok {
		return b, nil
	}
	var b *spec.Bundle
	err := retryTransient(ctx, func(ctx context.Context) error {
		var err error
		b, err = w.cfg.Client.GetBundle(ctx, run.ID)
		return err
	})
	if err != nil {
		return nil, err
	}
	// The bundle is verified end to end: every document against its own
	// digest, and the set against the digest in the leased run document.
	if err := pgstore.CheckBundle(b); err != nil {
		return nil, err
	}
	if got := b.Digest(); got != run.BundleDigest {
		return nil, errs.Newf(errs.KindStore, "worker.bundle", "bundle of run %s digests to %s, the run records %s", run.ID, got, run.BundleDigest)
	}
	if len(w.bundles.m) >= 32 {
		for k := range w.bundles.m {
			delete(w.bundles.m, k)
			break
		}
	}
	w.bundles.m[run.ID] = b
	return b, nil
}

// retryTransient calls fn until it succeeds, fails non-transiently, or ctx
// ends.
func retryTransient(ctx context.Context, fn func(context.Context) error) error {
	bo := newBackoff(100*time.Millisecond, 5*time.Second)
	for {
		err := fn(ctx)
		if err == nil || !Transient(err) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		if serr := bo.sleep(ctx); serr != nil {
			return fmt.Errorf("%w (gave up: %v)", err, serr)
		}
	}
}

func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}
