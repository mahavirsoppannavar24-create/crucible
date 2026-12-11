// Package systems gives probes and setup/teardown steps direct access to the
// systems of record declared in an environment: one connection pool per
// database and one HTTP client per upstream, talking to the real URLs (not
// through the proxy) with the configured headers and TLS settings.
//
// # Probes
//
// A probe returns rows. SQL probes run in a READ ONLY transaction that is
// always rolled back, so a mistyped statement cannot change the system under
// test; HTTP probes issue the request and map the response to rows with a CEL
// expression over `response` ({status, headers, body, json}); plugin probes
// call probe/snapshot. Rows are normalized (state.Normalize), redacted, stored
// as a blob and journaled as a probe.snapshot event. The snapshot returned to
// the runner is the redacted one, so assertions see exactly what a replay of
// the journal sees.
//
// A failed probe is journaled too (with the error) and returned as an error.
//
// # Steps
//
// HTTP steps send the request and require one of expectStatus (default any
// 2xx); SQL steps execute the statement in a transaction and commit; plugin
// steps call step/run. Every step journals a step event with its outcome and
// duration, successful or not.
//
// # Secrets
//
// Probes and steps come from scenario documents, which are portable and
// never resolve secrets: a ${env:...} or ${file:...} reference in a path,
// query, header, body, SQL argument or plugin configuration is a
// specification error (see internal/target/expand), and so is a template
// whose value carries one. Credentials for systems of record belong in the
// environment file, in upstream headers and database DSNs, which this
// package resolves when it opens the clients and pools and which the
// redactor registers as literals.
//
// # Values
//
// SQL values are converted to the JSON-compatible set: integers int64,
// numeric as int64/float64 when that is exact (at most 15 significant digits)
// and as a decimal string otherwise, uuid as its canonical string, timestamps
// as RFC 3339 UTC strings, bytea as base64, json/jsonb decoded. A jsonb
// integer beyond 2^53 loses precision (it passes through float64).
package systems

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/target/expand"
)

var _ core.SystemsFactory = Open

// Systems implements core.Systems.
type Systems struct {
	dbs  map[string]*database
	ups  map[string]*upstream
	once sync.Once
}

var _ core.Systems = (*Systems)(nil)

// Open builds the pools and clients of env. No connection is made: an
// unreachable database or upstream fails the probe or step that uses it.
func Open(ctx context.Context, env *spec.Environment, secrets secret.Provider) (core.Systems, error) {
	if env == nil {
		return nil, errs.New(errs.KindInternal, "systems.open", "no environment")
	}
	if secrets == nil {
		secrets = secret.Env{}
	}
	s := &Systems{dbs: map[string]*database{}, ups: map[string]*upstream{}}
	for i := range env.Spec.Databases {
		d := &env.Spec.Databases[i]
		if s.dbs[d.Name] != nil {
			_ = s.Close()
			return nil, errs.Newf(errs.KindInvalidSpec, "systems.open", "database %q is declared twice", d.Name)
		}
		db, err := openDatabase(ctx, d, secrets)
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		s.dbs[d.Name] = db
	}
	for i := range env.Spec.Upstreams {
		u := &env.Spec.Upstreams[i]
		if s.ups[u.Name] != nil {
			_ = s.Close()
			return nil, errs.Newf(errs.KindInvalidSpec, "systems.open", "upstream %q is declared twice", u.Name)
		}
		up, err := openUpstream(ctx, u, secrets)
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		s.ups[u.Name] = up
	}
	return s, nil
}

// Close releases every pool and client. It is idempotent.
func (s *Systems) Close() error {
	s.once.Do(func() {
		for _, d := range s.dbs {
			d.close()
		}
		for _, u := range s.ups {
			u.close()
		}
	})
	return nil
}

func (s *Systems) database(name, who string) (*database, error) {
	d := s.dbs[name]
	if d == nil {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems", "%s refers to database %q, which the environment does not declare", who, name).
			WithHint("declare it under spec.databases in the environment file")
	}
	return d, nil
}

func (s *Systems) upstream(name, who string) (*upstream, error) {
	u := s.ups[name]
	if u == nil {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems", "%s refers to upstream %q, which the environment does not declare", who, name).
			WithHint("declare it under spec.upstreams in the environment file")
	}
	return u, nil
}

// checkTrial validates what every probe and step needs from the trial.
func checkTrial(op string, trial *core.TrialEnv) error {
	switch {
	case trial == nil:
		return errs.New(errs.KindInternal, op, "no trial environment")
	case trial.Journal == nil:
		return errs.New(errs.KindInternal, op, "the trial environment has no journal")
	case trial.Blobs == nil:
		return errs.New(errs.KindInternal, op, "the trial environment has no blob store")
	case trial.Redactor == nil:
		return errs.New(errs.KindInternal, op, "the trial environment has no redactor")
	}
	return nil
}

// expand applies templates to a scenario value (see "Secrets" above).
func expandString(trial *core.TrialEnv, s string) (string, error) {
	out, err := expand.Portable(s, trial.Vars)
	if err != nil {
		return "", templateErr(err)
	}
	return out, nil
}

func expandMap(trial *core.TrialEnv, m map[string]string) (map[string]string, error) {
	out, err := expand.PortableMap(m, trial.Vars)
	if err != nil {
		return nil, templateErr(err)
	}
	return out, nil
}

// expandAny templates the string leaves of decoded YAML/JSON.
func expandAny(trial *core.TrialEnv, v any) (any, error) {
	out, err := expand.PortableAny(v, trial.Vars)
	if err != nil {
		return nil, templateErr(err)
	}
	return out, nil
}

func templateErr(err error) error {
	var e *errs.Error
	if errors.As(err, &e) {
		c := *e
		c.Op = "systems.template"
		return &c
	}
	return &errs.Error{Kind: errs.KindInvalidSpec, Op: "systems.template", Msg: "invalid template", Err: err}
}

// detached returns a context that outlives cancellation of ctx for a bounded
// time: the journal entry of a step or probe that was cancelled is still
// written.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
}
