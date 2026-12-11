package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/spf13/cobra"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/config"
	"github.com/crucible-verify/crucible/internal/dist"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/guard"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/runner"
	"github.com/crucible-verify/crucible/internal/sched"
	"github.com/crucible-verify/crucible/internal/stats"
	"github.com/crucible-verify/crucible/internal/store/migrate"
	"github.com/crucible-verify/crucible/internal/store/pgstore"
)

// openPool connects to the coordinator database named by
// CRUCIBLE_DATABASE_URL (or its _FILE variant). The DSN is never echoed:
// connection errors name the variable instead.
func (a *app) openPool(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := a.settings.DatabaseURL
	if dsn == "" {
		return nil, errs.Newf(errs.KindConfig, "cli", "%s is not set", config.EnvDatabaseURL).
			WithHint("set " + config.EnvDatabaseURL + " (or " + config.EnvDatabaseURL + config.EnvTokenFileSuffix + ") to a PostgreSQL connection URL")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// pgx error texts can quote the connection string; drop the cause.
		return nil, errs.Newf(errs.KindConfig, "cli", "%s is not a valid PostgreSQL connection string", config.EnvDatabaseURL)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errs.Newf(errs.KindConfig, "cli", "%s: cannot configure the connection pool", config.EnvDatabaseURL)
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := pool.Ping(pctx); err != nil {
		pool.Close()
		return nil, (&errs.Error{Kind: errs.KindUnavailable, Op: "cli", Msg: "cannot reach the database named by " + config.EnvDatabaseURL, Err: err}).
			WithHint("check that PostgreSQL is running and the URL's host, port, user and database are right")
	}
	return pool, nil
}

type coordinatorFlags struct {
	listen      string
	tlsCert     string
	tlsKey      string
	insecureH2C bool
	migrate     bool
	leaseTTL    time.Duration
	maxAttempts int
	window      int
}

func (a *app) coordinatorCommand() *cobra.Command {
	var f coordinatorFlags
	cmd := &cobra.Command{
		Use:   "coordinator",
		Short: "Serve the coordinator API for distributed runs",
		Long: `The coordinator accepts runs, keeps the task queue in PostgreSQL, leases trials
to workers with fencing tokens and records exactly one result per trial.

Configuration: CRUCIBLE_DATABASE_URL (required), CRUCIBLE_LISTEN_ADDR (default
127.0.0.1:18200), CRUCIBLE_COORDINATOR_TOKEN for clients and
CRUCIBLE_WORKER_TOKEN for workers (each may be given as a *_FILE). Without both
tokens the coordinator only binds a loopback address.

Transport: with --tls-cert and --tls-key (CRUCIBLE_TLS_CERT_FILE,
CRUCIBLE_TLS_KEY_FILE) the coordinator serves HTTPS with HTTP/2 negotiated by
ALPN; otherwise it serves plaintext HTTP/1.1 and h2c. Bearer tokens must not
cross a network in clear, so a non-loopback address also requires TLS, or
--insecure-h2c (CRUCIBLE_INSECURE_H2C=true) to acknowledge that the network
path is trusted or encrypted below HTTP; that acknowledgement is written to
the audit log. The certificate is read at start: restart after rotating it.
Clients and workers trust the system roots plus CRUCIBLE_TLS_CA_FILE, and
refuse to send a token over http:// to a non-loopback host unless
CRUCIBLE_INSECURE_H2C=true.

Trust: the client token lets its holders submit bundles that workers
execute: commands, inherited variables and secret references. What a
worker accepts is bounded by the worker's own policy (crucible worker
--policy), never by the coordinator; treat the client token as a grant of
everything the workers' policies allow.

The schema must be current: run 'crucible migrate up' first, or pass --migrate.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return a.coordinator(cmd.Context(), f) },
	}
	fl := cmd.Flags()
	fl.StringVar(&f.listen, "listen", "", "listen address (env CRUCIBLE_LISTEN_ADDR, default 127.0.0.1:18200)")
	fl.StringVar(&f.tlsCert, "tls-cert", "", "PEM certificate chain to serve HTTPS with (env "+EnvTLSCertFile+")")
	fl.StringVar(&f.tlsKey, "tls-key", "", "PEM private key of --tls-cert (env "+EnvTLSKeyFile+")")
	fl.BoolVar(&f.insecureH2C, "insecure-h2c", false, "allow plaintext h2c on a non-loopback address; the network path must be trusted (env "+EnvInsecureH2C+")")
	fl.BoolVar(&f.migrate, "migrate", false, "apply pending schema migrations at start")
	fl.DurationVar(&f.leaseTTL, "lease-ttl", dist.DefaultLeaseTTL, "lease duration; workers heartbeat every third of it")
	fl.IntVar(&f.maxAttempts, "max-attempts", dist.DefaultMaxAttempts, "leases a trial gets before it is failed or declared dead")
	fl.IntVar(&f.window, "window", dist.DefaultWindow, "trials of a sequential scenario enqueued beyond the recorded prefix")
	return cmd
}

func (a *app) coordinator(ctx context.Context, f coordinatorFlags) error {
	addr := a.settings.ListenAddr
	if f.listen != "" {
		addr = f.listen
	}
	tokens := dist.Tokens{Client: a.settings.CoordinatorToken, Worker: a.settings.WorkerToken}
	if err := dist.CheckBind(addr, tokens); err != nil {
		return err
	}
	certFile, keyFile := a.envTLSFiles(f.tlsCert, f.tlsKey)
	tlsConfig, err := serverTLS(certFile, keyFile, time.Now())
	if err != nil {
		return err
	}
	insecure, err := a.insecureH2C(f.insecureH2C)
	if err != nil {
		return err
	}
	if err := checkServeTransport(addr, tlsConfig != nil, insecure); err != nil {
		return err
	}
	// The flag only matters where it permits something: plaintext off
	// loopback. With TLS, or on loopback, it changes nothing.
	plaintextOffLoopback := tlsConfig == nil && !loopbackAddr(addr)
	if f.leaseTTL < time.Second {
		return usageErr("--lease-ttl must be at least 1s")
	}
	pool, err := a.openPool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	if f.migrate {
		applied, err := migrate.Apply(ctx, pool)
		if err != nil {
			return err
		}
		a.log.Info("schema migrations applied", "versions", fmt.Sprint(applied), "latest", migrate.Latest())
	}
	st, err := pgstore.Open(ctx, pool)
	if err != nil {
		if errs.Is(err, errs.KindConflict) {
			var e *errs.Error
			if errors.As(err, &e) && e.Hint == "" {
				return e.WithHint("run `crucible migrate up` (or start the coordinator with --migrate); a database newer than this binary needs a newer crucible")
			}
		}
		return err
	}
	if plaintextOffLoopback {
		a.log.Warn("serving plaintext h2c on a non-loopback address: bearer tokens and run bundles are readable on the network path",
			"addr", addr, "acknowledged_by", "--insecure-h2c")
		if err := auditPlaintextBind(ctx, st, addr); err != nil {
			return err
		}
	}
	coord, err := dist.NewCoordinator(dist.CoordinatorConfig{
		Pool: pool, Store: st,
		Guard:         guard.New(st, guard.Options{}),
		StoppingRules: stats.NewStoppingRule, Explore: sched.NextSchedule,
		ClientToken: tokens.Client, WorkerToken: tokens.Worker,
		LeaseTTL: f.leaseTTL, MaxAttempts: f.maxAttempts, Window: f.window,
		Logger: a.log,
	})
	if err != nil {
		return err
	}
	if tokens.Client == "" || tokens.Worker == "" {
		a.log.Warn("coordinator endpoints without a token are open to anyone who can reach the loopback address",
			"client_token", tokens.Client != "", "worker_token", tokens.Worker != "")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return errs.Wrap(errs.KindUnavailable, "cli.coordinator", err, "cannot listen on "+addr)
	}
	srv := dist.NewServer(addr, coord.Handler(), tlsConfig)
	scheme := "http"
	if tlsConfig != nil {
		scheme = "https"
	}
	// The actual address matters when the configured port is 0.
	fmt.Fprintf(a.io.Stderr, "coordinator listening on %s://%s\n", scheme, ln.Addr())
	a.log.Info("coordinator started", "addr", ln.Addr().String(), "tls", tlsConfig != nil, "version", buildinfo.Get().Version, "lease_ttl", f.leaseTTL)

	loopCtx, stopLoops := context.WithCancel(context.WithoutCancel(ctx))
	loopDone := make(chan error, 1)
	go func() { loopDone <- coord.Run(loopCtx) }()
	serveDone := make(chan error, 1)
	go func() {
		if tlsConfig != nil {
			// The certificate is in srv.TLSConfig; ServeTLS adds the ALPN
			// protocols the server's Protocols enable (h2, http/1.1).
			serveDone <- srv.ServeTLS(ln, "", "")
			return
		}
		serveDone <- srv.Serve(ln)
	}()

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-serveDone:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = errs.Wrap(errs.KindUnavailable, "cli.coordinator", err, "server stopped")
		}
	case err := <-loopDone:
		runErr = errs.Wrap(errs.KindUnavailable, "cli.coordinator", err, "background loops stopped")
		loopDone <- err
	}
	// Long-polls hold responses open for up to their wait; give them a
	// bounded grace and then close what remains. State lives in PostgreSQL,
	// so an abrupt end loses nothing: clients and workers retry.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
	}
	stopLoops()
	if err := <-loopDone; err != nil && runErr == nil && ctx.Err() == nil {
		runErr = err
	}
	a.log.Info("coordinator stopped")
	return runErr
}

type workerFlags struct {
	coordinator   string
	capacity      int
	id            string
	labels        []string
	shutdownGrace time.Duration
	policy        string
	unrestricted  bool
}

func (a *app) workerCommand() *cobra.Command {
	var f workerFlags
	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Lease and execute trials from a coordinator",
		Long: `A worker registers with the coordinator, leases trials up to its capacity,
executes them exactly as a local run would (the guard authorizes each run on
the worker, which is the process that contacts the declared targets), uploads
journals and blobs, and completes each lease under its fencing token.

Configuration: --coordinator or CRUCIBLE_COORDINATOR_URL, and
CRUCIBLE_WORKER_TOKEN (or CRUCIBLE_WORKER_TOKEN_FILE). For an https
coordinator with a private CA, set CRUCIBLE_TLS_CA_FILE. The worker token is
not sent over http:// to a non-loopback host unless CRUCIBLE_INSECURE_H2C=true.
Secret references in environment files are resolved from this process's
environment.

Trust: a worker executes the bundles that holders of the client token
(CRUCIBLE_COORDINATOR_TOKEN) submit. A bundle names the commands the worker
starts, the variables of its environment those processes inherit, and the
${env:} and ${file:} references it resolves and sends to the hosts the bundle
declares. Without a policy the client token is therefore equivalent to shell
access on the worker. Give the worker a policy file (--policy or
CRUCIBLE_WORKER_POLICY_FILE) that lists the commands, inherited variables
and secret references it accepts and the hosts it always refuses; tasks
outside it are refused before anything is started or resolved. Running
without one requires --unrestricted (CRUCIBLE_WORKER_UNRESTRICTED=true).

Policy file (YAML):

  commands: ["/opt/agents/*", "/usr/local/bin/booking-agent"]
  inheritEnv: ["PATH", "HOME"]
  secrets:
    env: ["CALENDAR_*", "ANTHROPIC_API_KEY"]
    files: ["/run/secrets/crucible"]
  denyHosts: ["*.prod.example.com"]

Every list except denyHosts is an allow-list, and an empty list allows
nothing of its kind. denyHosts apply to every upstream and database, and no
guardOverride in a bundle lifts them.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return a.worker(cmd.Context(), f) },
	}
	fl := cmd.Flags()
	fl.StringVar(&f.coordinator, "coordinator", "", "coordinator URL (env CRUCIBLE_COORDINATOR_URL)")
	fl.IntVar(&f.capacity, "capacity", 1, "trials executed concurrently")
	fl.StringVar(&f.id, "id", "", "worker id (default: generated)")
	fl.StringSliceVar(&f.labels, "label", nil, "labels reported at registration, key=value")
	fl.DurationVar(&f.shutdownGrace, "shutdown-grace", dist.DefaultShutdownGrace, "time running trials get to finish after SIGINT/SIGTERM")
	fl.StringVar(&f.policy, "policy", "", "worker policy file bounding what tasks may run and resolve here (env "+EnvWorkerPolicyFile+")")
	fl.BoolVar(&f.unrestricted, "unrestricted", false, "run tasks without a worker policy: the client token then grants code execution here (env "+EnvWorkerUnrestricted+")")
	return cmd
}

// workerPolicy resolves the worker's policy. A worker never runs without an
// explicit decision: a policy file, or an acknowledged absence of one.
func (a *app) workerPolicy(f workerFlags) (*runner.WorkerPolicy, error) {
	path := f.policy
	if path == "" {
		path = strings.TrimSpace(a.io.Getenv(EnvWorkerPolicyFile))
	}
	unrestricted, err := a.boolSetting(f.unrestricted, EnvWorkerUnrestricted)
	if err != nil {
		return nil, err
	}
	switch {
	case path != "" && unrestricted:
		return nil, usageErr("a worker policy and --unrestricted (%s) are exclusive", EnvWorkerUnrestricted)
	case path != "":
		return runner.LoadWorkerPolicy(path)
	case unrestricted:
		a.log.Warn("worker runs without a policy: holders of the client token can run any command and read any variable or file of this process")
		return nil, nil
	}
	return nil, errs.New(errs.KindConfig, "cli", "no worker policy").
		WithHint("a worker runs what clients submit; pass --policy FILE (" + EnvWorkerPolicyFile + ") listing the commands and secrets it accepts, " +
			"or --unrestricted (" + EnvWorkerUnrestricted + "=true) to accept anything the client token's holders submit")
}

func (a *app) worker(ctx context.Context, f workerFlags) error {
	url := a.coordinatorURL(f.coordinator)
	if url == "" {
		return errs.Newf(errs.KindConfig, "cli", "no coordinator URL").
			WithHint("pass --coordinator or set " + config.EnvCoordinatorURL)
	}
	if f.capacity < 1 {
		return usageErr("--capacity must be at least 1")
	}
	labels := map[string]string{}
	for _, l := range f.labels {
		k, v, ok := strings.Cut(l, "=")
		if !ok || k == "" {
			return usageErr("--label %q is not key=value", l)
		}
		labels[k] = v
	}
	var id ids.WorkerID
	if f.id != "" {
		if !ids.ValidName(f.id) {
			return usageErr("--id %q: %s", f.id, ids.NameRule)
		}
		id = ids.WorkerID(f.id)
	} else {
		var err error
		if id, err = ids.NewWorkerID(rand.Reader); err != nil {
			return errs.Wrap(errs.KindInternal, "cli.worker", err, "generate worker id")
		}
	}
	policy, err := a.workerPolicy(f)
	if err != nil {
		return err
	}
	var localDeny []string
	if policy != nil {
		localDeny = policy.DenyHosts
	}
	host, _ := os.Hostname()
	log := a.log.With("worker", string(id))
	r, err := runner.New(componentsWith(logAudit{log: log}, a.secretsProvider(), localDeny), runner.Options{
		Logger: log, Worker: string(id), Actor: "worker:" + string(id), Policy: policy,
	})
	if err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_ = r.Close(cctx)
	}()
	client, err := a.coordinatorClient(url, a.settings.WorkerToken, "crucible-worker/"+buildinfo.Get().Version)
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	w, err := dist.NewWorker(dist.WorkerConfig{
		// dist.NewWorker adds the worker attribute itself.
		Client: client, Executor: r, Capacity: f.capacity, ID: id, Logger: a.log,
		Hostname: host, Labels: labels, ShutdownGrace: f.shutdownGrace,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(a.io.Stderr, "worker %s serving %s with capacity %d\n", id, url, f.capacity)
	return w.Run(ctx)
}

func (a *app) migrateCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Manage the coordinator's PostgreSQL schema (CRUCIBLE_DATABASE_URL)",
	}
	cmd.AddCommand(&cobra.Command{
		Use:   "up",
		Short: "Apply pending migrations",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			pool, err := a.openPool(cmd.Context())
			if err != nil {
				return err
			}
			defer pool.Close()
			applied, err := migrate.Apply(cmd.Context(), pool)
			if err != nil {
				return err
			}
			if len(applied) == 0 {
				fmt.Fprintf(a.io.Stdout, "schema is current (version %d)\n", migrate.Latest())
				return nil
			}
			for _, v := range applied {
				fmt.Fprintf(a.io.Stdout, "applied %04d\n", v)
			}
			fmt.Fprintf(a.io.Stdout, "schema is at version %d\n", migrate.Latest())
			return nil
		},
	}, &cobra.Command{
		Use:   "status",
		Short: "Show applied and pending migrations",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			pool, err := a.openPool(cmd.Context())
			if err != nil {
				return err
			}
			defer pool.Close()
			return a.migrateStatus(cmd.Context(), pool)
		},
	})
	return cmd
}

func (a *app) migrateStatus(ctx context.Context, pool *pgxpool.Pool) error {
	embedded, err := migrate.Migrations()
	if err != nil {
		return err
	}
	applied, err := migrate.Status(ctx, pool)
	if err != nil {
		return err
	}
	byVersion := map[int]migrate.Applied{}
	for _, ap := range applied {
		byVersion[ap.Version] = ap
	}
	w := a.io.Stdout
	t := newTable(w, "VERSION", "NAME", "STATE", "APPLIED")
	pending, mismatched := 0, 0
	known := map[int]bool{}
	for _, m := range embedded {
		known[m.Version] = true
		ap, ok := byVersion[m.Version]
		switch {
		case !ok:
			pending++
			t.row(fmt.Sprintf("%04d", m.Version), m.Name, "pending", "-")
		case ap.Checksum != m.Checksum:
			mismatched++
			t.row(fmt.Sprintf("%04d", m.Version), m.Name, "checksum mismatch (applied file was edited)", ap.AppliedAt.Local().Format(time.DateTime))
		default:
			t.row(fmt.Sprintf("%04d", m.Version), m.Name, "applied", ap.AppliedAt.Local().Format(time.DateTime))
		}
	}
	newer := 0
	for _, ap := range applied {
		if !known[ap.Version] {
			newer++
			t.row(fmt.Sprintf("%04d", ap.Version), ap.Name, "unknown to this binary (database is newer)", ap.AppliedAt.Local().Format(time.DateTime))
		}
	}
	t.flush()
	switch {
	case mismatched > 0 || newer > 0:
		fmt.Fprintln(w, "schema is incompatible with this binary")
		return exitWith(errs.ExitInfrastructure, nil)
	case pending > 0:
		fmt.Fprintf(w, "%d pending %s; run `crucible migrate up`\n", pending, plural(pending, "migration", "migrations"))
	default:
		fmt.Fprintf(w, "schema is current (version %d)\n", migrate.Latest())
	}
	return nil
}
