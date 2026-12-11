package dist

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// Defaults for CoordinatorConfig.
const (
	DefaultLeaseTTL     = 30 * time.Second
	DefaultWindow       = 32
	DefaultMaxAttempts  = 3
	DefaultRetryBackoff = time.Second
	DefaultPollInterval = time.Second
)

// PostgreSQL notification channels. Payloads are informational; receivers
// always re-read the database.
const (
	channelTasks = "crucible_tasks"
	channelRuns  = "crucible_runs"
)

// CoordinatorConfig configures a Coordinator. Pool, Store, Guard and
// StoppingRules are required; Explore is required only to run scenarios
// with the exhaustive strategy.
type CoordinatorConfig struct {
	Pool          *pgxpool.Pool
	Store         *pgstore.Store
	Guard         core.Guard
	StoppingRules core.StoppingRuleFactory
	Explore       core.NextSchedule
	// ClientToken and WorkerToken authenticate the two endpoint classes.
	// An empty token leaves its class open to loopback peers that address
	// the coordinator by a loopback host (see CheckBind and Handler).
	ClientToken string
	WorkerToken string
	// LeaseTTL is the lease duration granted on lease and heartbeat
	// (default 30s). Workers heartbeat every TTL/3; the reaper runs every
	// TTL/2.
	LeaseTTL time.Duration
	// Window bounds how many trials of a sequential scenario are enqueued
	// beyond the contiguous prefix of recorded results (default 32).
	Window int
	// MaxAttempts is the number of leases a task gets before it is failed
	// or declared dead (default 3).
	MaxAttempts int
	// RetryBackoff is the base of the exponential requeue delay after a
	// retryable failure or a lost lease (default 1s, capped at 32x).
	RetryBackoff time.Duration
	// PollInterval bounds how long a long-poll waits between database
	// checks when no notification arrives (default 1s).
	PollInterval time.Duration
	Logger       *slog.Logger
	// Clock stamps run identifiers; nil means the system clock. Lease
	// arithmetic never uses it: it always uses the database clock.
	Clock journal.Clock
}

// Coordinator serves the coordinator API and runs the background loops.
type Coordinator struct {
	cfg   CoordinatorConfig
	pool  *pgxpool.Pool
	store *pgstore.Store
	log   *slog.Logger
	clock journal.Clock

	tasksSignal *broadcast
	runsSignal  *broadcast
	specs       *specCache
}

// NewCoordinator validates cfg and applies defaults.
func NewCoordinator(cfg CoordinatorConfig) (*Coordinator, error) {
	const op = "coordinator.new"
	switch {
	case cfg.Pool == nil:
		return nil, errs.New(errs.KindConfig, op, "a database pool is required").WithHint("set CRUCIBLE_DATABASE_URL")
	case cfg.Store == nil:
		return nil, errs.New(errs.KindConfig, op, "a store is required")
	case cfg.Guard == nil:
		return nil, errs.New(errs.KindConfig, op, "an authorization guard is required")
	case cfg.StoppingRules == nil:
		return nil, errs.New(errs.KindConfig, op, "a stopping-rule factory is required")
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = DefaultLeaseTTL
	}
	if cfg.LeaseTTL < 30*time.Millisecond {
		return nil, errs.Newf(errs.KindConfig, op, "lease TTL %s is too short", cfg.LeaseTTL)
	}
	if cfg.Window <= 0 {
		cfg.Window = DefaultWindow
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = DefaultMaxAttempts
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = DefaultRetryBackoff
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Clock == nil {
		cfg.Clock = journal.SystemClock{}
	}
	return &Coordinator{
		cfg:         cfg,
		pool:        cfg.Pool,
		store:       cfg.Store,
		log:         cfg.Logger,
		clock:       cfg.Clock,
		tasksSignal: newBroadcast(),
		runsSignal:  newBroadcast(),
		specs:       newSpecCache(256),
	}, nil
}

// Run runs the background loops until ctx is cancelled: the lease reaper
// (every LeaseTTL/2) and the LISTEN connection that wakes long-polls. It
// returns nil on cancellation. Several coordinators may share one database;
// every loop is safe to run concurrently with itself.
func (c *Coordinator) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { c.reapLoop(ctx); return nil })
	g.Go(func() error { c.listenLoop(ctx); return nil })
	return g.Wait()
}

// NewServer returns an http.Server for handler that speaks HTTP/1.1 and
// HTTP/2: h2c (prior knowledge) when tlsConfig is nil, TLS with ALPN
// otherwise. Header and idle timeouts are set; there is no write timeout
// because long-polls legitimately hold responses open.
func NewServer(addr string, handler http.Handler, tlsConfig *tls.Config) *http.Server {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	if tlsConfig != nil {
		p.SetHTTP2(true)
	} else {
		p.SetUnencryptedHTTP2(true)
	}
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		TLSConfig:         tlsConfig,
		Protocols:         p,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    64 << 10,
		HTTP2:             &http.HTTP2Config{SendPingTimeout: 30 * time.Second, PingTimeout: 15 * time.Second},
	}
}

func (c *Coordinator) reapLoop(ctx context.Context) {
	t := time.NewTicker(c.cfg.LeaseTTL / 2)
	defer t.Stop()
	for {
		if _, err := c.reapOnce(ctx); err != nil && ctx.Err() == nil {
			c.log.Warn("reaper pass failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// listenLoop holds a dedicated connection with LISTEN on the notification
// channels and fans notifications out to in-process waiters. Losing the
// connection only degrades wake-ups to polling, so it reconnects with
// backoff and wakes every waiter after each (re)connect in case a
// notification was missed in between.
func (c *Coordinator) listenLoop(ctx context.Context) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := c.listenOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		c.log.Warn("notification listener disconnected; long-polls fall back to polling", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 10*time.Second)
	}
}

func (c *Coordinator) listenOnce(ctx context.Context) error {
	conn, err := pgx.ConnectConfig(ctx, c.pool.Config().ConnConfig)
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Close(cctx)
	}()
	for _, ch := range []string{channelTasks, channelRuns} {
		if _, err := conn.Exec(ctx, "LISTEN "+ch); err != nil {
			return err
		}
	}
	c.tasksSignal.fire()
	c.runsSignal.fire()
	for {
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		switch n.Channel {
		case channelTasks:
			c.tasksSignal.fire()
		case channelRuns:
			c.runsSignal.fire()
		}
	}
}

// notify queues a notification that PostgreSQL delivers when tx commits.
func notify(ctx context.Context, tx pgx.Tx, channel, payload string) error {
	_, err := tx.Exec(ctx, "SELECT pg_notify($1, $2)", channel, payload)
	return err
}

// broadcast wakes every goroutine waiting on the current generation.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{}
}

func newBroadcast() *broadcast { return &broadcast{ch: make(chan struct{})} }

func (b *broadcast) wait() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ch
}

func (b *broadcast) fire() {
	b.mu.Lock()
	defer b.mu.Unlock()
	close(b.ch)
	b.ch = make(chan struct{})
}

// runSpec is the parsed, immutable bundle of a run.
type runSpec struct {
	env       *spec.Environment
	project   *spec.Project
	scenarios map[string]*spec.Scenario
}

// specCache caches parsed bundles. Bundles never change after submission,
// so the cache can never be stale; on a miss (including after a restart)
// the bundle is re-read from the database.
type specCache struct {
	mu  sync.Mutex
	max int
	m   map[ids.RunID]*runSpec
}

func newSpecCache(max int) *specCache {
	return &specCache{max: max, m: map[ids.RunID]*runSpec{}}
}

func (c *Coordinator) runSpec(ctx context.Context, db pgstore.DB, id ids.RunID) (*runSpec, error) {
	c.specs.mu.Lock()
	rs, ok := c.specs.m[id]
	c.specs.mu.Unlock()
	if ok {
		return rs, nil
	}
	b, err := pgstore.GetBundle(ctx, db, id)
	if err != nil {
		return nil, err
	}
	rs, err = parseBundle(b)
	if err != nil {
		return nil, errs.Wrap(errs.KindStore, "coordinator.bundle", err, "stored bundle of run "+string(id)+" no longer parses")
	}
	c.specs.put(id, rs)
	return rs, nil
}

func (s *specCache) put(id ids.RunID, rs *runSpec) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.m) >= s.max {
		for k := range s.m {
			delete(s.m, k)
			if len(s.m) < s.max/2 {
				break
			}
		}
	}
	s.m[id] = rs
}

func parseBundle(b *spec.Bundle) (*runSpec, error) {
	env, scenarios, project, err := b.Load()
	if err != nil {
		return nil, err
	}
	rs := &runSpec{env: env, project: project, scenarios: map[string]*spec.Scenario{}}
	for _, s := range scenarios {
		rs.scenarios[s.Metadata.Name] = s
	}
	return rs, nil
}

// backoff returns the requeue delay before attempt+1.
func (c *Coordinator) backoff(attempt int) time.Duration {
	d := c.cfg.RetryBackoff
	for i := 1; i < attempt && d < 32*c.cfg.RetryBackoff; i++ {
		d *= 2
	}
	return min(d, 32*c.cfg.RetryBackoff)
}

func isNoRows(err error) bool { return errors.Is(err, pgx.ErrNoRows) }
