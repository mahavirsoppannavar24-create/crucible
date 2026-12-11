package runner

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

// runRes holds what a run builds once and shares across its trials.
type runRes struct {
	id    ids.RunID
	mode  model.RunMode
	seed  seed.Seed
	label string
	// agent* is the run identity handed to the agent (templates and
	// CRUCIBLE_* variables). For a replay it is the recorded run's, so the
	// agent sees exactly what it saw when the trial was recorded.
	agentRun   ids.RunID
	agentSeed  seed.Seed
	agentLabel string

	env       *spec.Environment
	project   *spec.Project
	redactor  journal.Redactor
	secrets   secret.Provider
	scenarios map[string]*scenRes

	// Live only: forwarders per upstream (connection pools are reused
	// across trials), resolved upstream headers and systems of record.
	forwarders map[string]interpose.Forwarder
	headers    map[string]http.Header
	systems    core.Systems

	plugins   core.PluginHost // nil when the environment declares none
	telemetry core.Telemetry  // nil when ingest is not configured
	// claimSource is the default source of adapter-reported claims.
	claimSource string
}

// scenRes holds the per-scenario compiled components of a run.
type scenRes struct {
	sc *spec.Scenario
	// seed is the run seed the scenario's trial seeds derive from.
	seed      seed.Seed
	evaluator core.Evaluator
	analyzers []core.Analyzer
	extractor core.Extractor
	// probers by probe name (live only).
	probers map[string]core.Prober
}

type resourceSpec struct {
	id        ids.RunID
	mode      model.RunMode
	seed      seed.Seed
	label     string
	env       *spec.Environment
	project   *spec.Project
	scenarios []*spec.Scenario
	runKey    []byte
	// redactRefs, for a replay bound to a local environment, limits the
	// secret references the redactor resolves (nil: all of env's).
	redactRefs map[string]bool
	// agent identity for replays; zero values mean the run's own.
	agentRun   ids.RunID
	agentSeed  seed.Seed
	agentLabel string
}

// buildResources builds everything a run shares. Secrets are resolved here,
// so a missing credential fails the run before any trial contacts anything.
// On error every resource built so far is closed.
func (r *Runner) buildResources(ctx context.Context, rs resourceSpec) (rr *runRes, err error) {
	const op = "runner.resources"
	rr = &runRes{
		id: rs.id, mode: rs.mode, seed: rs.seed, label: rs.label,
		agentRun: rs.id, agentSeed: rs.seed, agentLabel: rs.label,
		env: rs.env, project: rs.project, secrets: r.c.Secrets,
		scenarios: map[string]*scenRes{}, forwarders: map[string]interpose.Forwarder{}, headers: map[string]http.Header{},
		claimSource: targetSource(rs.env),
	}
	if rs.agentRun != "" {
		rr.agentRun, rr.agentSeed, rr.agentLabel = rs.agentRun, rs.agentSeed, rs.agentLabel
	}
	defer func() {
		if err != nil {
			r.closeResources(rr, r.log)
			rr = nil
		}
	}()
	live := rs.mode == model.ModeLive

	// A replay contacts no upstream and no system of record, so it must not
	// require credentials only the original machine had. The redactor
	// still redacts every secret that resolves here; a reference that does
	// not resolve cannot reach the agent through Crucible either (target
	// and plugin environments resolve through the same provider and fail
	// with a configuration error naming the variable). When the replay is
	// bound to a local environment, references that only the recorded
	// bundle names (upstream headers, database DSNs) are not even read:
	// the bundle is untrusted, and those values never reach a replayed
	// agent, which receives only what the local target and plugins pass.
	redactSecrets := r.c.Secrets
	var (
		unresolved *optionalSecrets
		restricted *allowedSecrets
	)
	if !live && redactSecrets != nil {
		if rs.redactRefs != nil {
			restricted = &allowedSecrets{p: redactSecrets, allowed: rs.redactRefs}
			redactSecrets = restricted
		}
		unresolved = &optionalSecrets{p: redactSecrets}
		redactSecrets = unresolved
	}
	if rr.redactor, err = r.c.Redactors(ctx, rs.env, rs.project, redactSecrets, rs.runKey); err != nil {
		return nil, wrapKind(errs.KindConfig, op, err, "build redactor")
	}
	if restricted != nil && len(restricted.skipped) > 0 {
		r.log.Info("replay: secret references named only by the recorded bundle are not resolved",
			"references", restricted.skipped)
	}
	if unresolved != nil && len(unresolved.missing) > 0 {
		r.log.Warn("replay: secret references not resolvable on this machine are not redaction literals",
			"references", unresolved.missing)
	}
	used := map[string]bool{}
	for _, sc := range rs.scenarios {
		for _, u := range sc.Spec.Upstreams {
			used[u] = true
		}
	}
	for _, name := range sortedKeys(used) {
		up, ok := rs.env.Upstream(name)
		if !ok {
			return nil, errs.Newf(errs.KindInvalidSpec, op, "upstream %q is not declared by environment %s", name, rs.env.Metadata.Name).
				WithHint("declare it under spec.upstreams of the environment file")
		}
		if !live {
			// Replay answers from the recording: no forwarder, and no
			// credentials are needed.
			continue
		}
		hdr, herr := secret.ExpandMap(ctx, r.c.Secrets, up.Headers)
		if herr != nil {
			return nil, wrapKind(errs.KindConfig, op, herr, "resolve headers of upstream "+name)
		}
		h := http.Header{}
		for k, v := range hdr {
			h.Set(k, v)
		}
		rr.headers[name] = h
		fw, ferr := r.c.Forwarders(up)
		if ferr != nil {
			return nil, wrapKind(errs.KindConfig, op, ferr, "build forwarder for upstream "+name)
		}
		rr.forwarders[name] = fw
	}
	if live {
		if rr.systems, err = r.c.Systems(ctx, rs.env, r.c.Secrets); err != nil {
			return nil, wrapKind(errs.KindUnavailable, op, err, "open systems of record")
		}
	}
	if len(rs.env.Spec.Plugins) > 0 {
		if rr.plugins, err = r.c.Plugins(rs.env, r.c.Secrets); err != nil {
			return nil, wrapKind(errs.KindConfig, op, err, "start plugin host")
		}
	}
	if r.c.Telemetry != nil {
		if rr.telemetry, err = r.c.Telemetry(ctx, rs.env); err != nil {
			return nil, wrapKind(errs.KindUnavailable, op, err, "start telemetry ingest")
		}
	}
	for _, sc := range rs.scenarios {
		sr := &scenRes{sc: sc, probers: map[string]core.Prober{}}
		if sr.seed, err = scenarioSeed(rs.seed, sc); err != nil {
			return nil, err
		}
		name := sc.Metadata.Name
		if sr.evaluator, err = r.c.Evaluators(sc); err != nil {
			return nil, wrapKind(errs.KindInvalidSpec, op, err, "compile assertions of scenario "+name)
		}
		if sr.analyzers, err = r.c.Analyzers(sc); err != nil {
			return nil, wrapKind(errs.KindInvalidSpec, op, err, "configure analyzers of scenario "+name)
		}
		// A replay takes llm and plugin claims from the recording (see
		// claimsFromRecording), so it needs neither a model key nor the
		// extractor plugin.
		if sc.Spec.Claims != nil && (live || !claimsFromRecording(sc.Spec.Claims)) {
			if sr.extractor, err = r.c.Extractors(sc.Spec.Claims, r.c.Secrets); err != nil {
				return nil, wrapKind(errs.KindConfig, op, err, "configure claim extraction of scenario "+name)
			}
		}
		if live {
			for i := range sc.Spec.Probes {
				p := &sc.Spec.Probes[i]
				pr, perr := rr.systems.Prober(p)
				if perr != nil {
					return nil, wrapKind(errs.KindConfig, op, perr, "configure probe "+p.Name+" of scenario "+name)
				}
				sr.probers[p.Name] = pr
			}
		}
		rr.scenarios[name] = sr
	}
	return rr, nil
}

// closeResources releases run resources; failures are logged, since the run
// outcome is already determined.
func (r *Runner) closeResources(rr *runRes, log *slog.Logger) {
	if rr == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var all []error
	if rr.telemetry != nil {
		all = append(all, rr.telemetry.Close(ctx))
	}
	if rr.plugins != nil {
		all = append(all, rr.plugins.Close(ctx))
	}
	if rr.systems != nil {
		all = append(all, rr.systems.Close())
	}
	if err := errors.Join(all...); err != nil {
		log.Warn("closing run resources failed", "err", err)
	}
}

// wrapKind wraps err for op, keeping the kind a component already assigned
// (a missing secret stays a configuration error) and using def otherwise.
func wrapKind(def errs.Kind, op string, err error, msg string) error {
	var e *errs.Error
	if errors.As(err, &e) {
		def = e.Kind
	}
	return errs.Wrap(def, op, err, msg)
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func targetSource(env *spec.Environment) string {
	switch t := env.Spec.Target; {
	case t.HTTP != nil:
		return "http"
	case t.Subprocess != nil:
		return "subprocess"
	case t.Plugin != nil:
		return "plugin"
	}
	return "adapter"
}

// optionalSecrets resolves through p and turns a missing value (KindConfig)
// into an empty one, recording the reference. It is used only for the
// redactor of replay runs.
type optionalSecrets struct {
	p       secret.Provider
	missing []string
}

func (o *optionalSecrets) Resolve(ctx context.Context, scheme, name string) (string, error) {
	v, err := o.p.Resolve(ctx, scheme, name)
	if err != nil && errs.Is(err, errs.KindConfig) {
		o.missing = append(o.missing, scheme+":"+name)
		return "", nil
	}
	return v, err
}
