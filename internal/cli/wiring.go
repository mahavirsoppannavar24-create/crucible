package cli

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/crucible-verify/crucible/internal/analyze"
	"github.com/crucible-verify/crucible/internal/assert"
	"github.com/crucible-verify/crucible/internal/claims"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/fault"
	"github.com/crucible-verify/crucible/internal/guard"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/proxy"
	"github.com/crucible-verify/crucible/internal/redact"
	"github.com/crucible-verify/crucible/internal/replay"
	"github.com/crucible-verify/crucible/internal/sched"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/stats"
	"github.com/crucible-verify/crucible/internal/systems"
	"github.com/crucible-verify/crucible/internal/target"
	"github.com/crucible-verify/crucible/internal/telemetry"
)

// components wires the production implementation of every core.Components
// field; this is the only place where the component packages meet.
// audit receives the guard's decisions; secrets resolves ${env:} and
// ${file:} references on this machine.
func components(audit core.AuditSink, secrets secret.Provider) core.Components {
	return componentsWith(audit, secrets, nil)
}

// componentsWith is components with host patterns the guard refuses
// whatever the documents say (a worker policy's denyHosts).
func componentsWith(audit core.AuditSink, secrets secret.Provider, localDenyHosts []string) core.Components {
	return core.Components{
		Guard:         guard.New(audit, guard.Options{Secrets: secrets, LocalDenyHosts: localDenyHosts}),
		Secrets:       secrets,
		Redactors:     redact.New,
		Proxies:       proxy.NewSet,
		Forwarders:    proxy.NewForwarder,
		Faults:        fault.NewPlanner,
		Schedulers:    sched.New,
		Explore:       sched.NextSchedule,
		Replays:       replay.New,
		Targets:       target.New,
		Systems:       systems.Open,
		Plugins:       plugin.NewHost,
		Extractors:    claims.New,
		Evaluators:    assert.New,
		Analyzers:     analyze.ForScenario,
		StoppingRules: stats.NewStoppingRule,
		Telemetry:     telemetry.StartIngest,
	}
}

// secretsProvider resolves references from this process's environment.
func (a *app) secretsProvider() secret.Provider {
	getenv := a.io.Getenv
	return secret.Env{Lookup: func(name string) (string, bool) {
		if getenv == nil {
			return os.LookupEnv(name)
		}
		v := getenv(name)
		return v, v != ""
	}}
}

// logAudit is the audit sink of processes without a store of their own
// (workers): every decision is written to the log as one structured record,
// so it reaches whatever collects the worker's output.
type logAudit struct{ log *slog.Logger }

func (l logAudit) Audit(_ context.Context, r model.AuditRecord) error {
	detail, _ := json.Marshal(r.Detail)
	l.log.Info("audit", "actor", r.Actor, "action", r.Action, "decision", r.Decision, "subject", r.Subject,
		"run", string(r.Run), "environment", r.Environment, "reason", r.Reason, "detail", string(detail))
	return nil
}

// dsnPassword extracts the password of a URL-form PostgreSQL DSN so that it
// can be scrubbed from messages even when the full DSN is not echoed.
func dsnPassword(dsn string) string {
	if dsn == "" {
		return ""
	}
	u, err := url.Parse(dsn)
	if err == nil && u.User != nil {
		if pw, ok := u.User.Password(); ok {
			return pw
		}
	}
	for _, f := range strings.Fields(dsn) {
		if v, ok := strings.CutPrefix(f, "password="); ok {
			return strings.Trim(v, "'")
		}
	}
	return ""
}

// relPath shortens p relative to the working directory when it lies below
// it, for readable diagnostics.
func (a *app) relPath(p string) string {
	if !filepath.IsAbs(p) {
		return p
	}
	wd := a.io.Dir
	if wd == "" {
		var err error
		if wd, err = os.Getwd(); err != nil {
			return p
		}
	}
	rel, err := filepath.Rel(wd, p)
	if err != nil || strings.HasPrefix(rel, "..") {
		return p
	}
	return rel
}

func (a *app) relDiag(d spec.Diagnostic) spec.Diagnostic {
	d.File = a.relPath(d.File)
	return d
}
