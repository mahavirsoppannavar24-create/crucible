package systems

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/celx"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

// Prober implements core.Systems.
func (s *Systems) Prober(p *spec.Probe) (core.Prober, error) {
	if p == nil {
		return nil, errs.New(errs.KindInternal, "systems.prober", "no probe")
	}
	who := fmt.Sprintf("probe %q", p.Name)
	n := 0
	for _, set := range []bool{p.HTTP != nil, p.SQL != nil, p.Plugin != nil} {
		if set {
			n++
		}
	}
	if n != 1 {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.prober", "%s must set exactly one of http, sql or plugin", who)
	}
	base := baseProber{s: s, p: p}
	switch {
	case p.SQL != nil:
		db, err := s.database(p.SQL.Database, who)
		if err != nil {
			return nil, err
		}
		return &sqlProber{baseProber: base, db: db}, nil
	case p.HTTP != nil:
		up, err := s.upstream(p.HTTP.Upstream, who)
		if err != nil {
			return nil, err
		}
		prog, err := celx.Compile(celx.ContextRows, p.HTTP.Rows)
		if err != nil {
			return nil, &errs.Error{Kind: errs.KindInvalidSpec, Op: "systems.prober", Subject: p.Name, Msg: "invalid rows expression", Err: err}
		}
		return &httpProber{baseProber: base, up: up, rows: prog}, nil
	default:
		if p.Plugin.Plugin == "" {
			return nil, errs.Newf(errs.KindInvalidSpec, "systems.prober", "%s: plugin name is empty", who)
		}
		return &pluginProber{baseProber: base}, nil
	}
}

type baseProber struct {
	s *Systems
	p *spec.Probe
}

func (b *baseProber) Name() string { return b.p.Name }

// timeout is the scenario's probe timeout.
func probeTimeout(trial *core.TrialEnv) time.Duration {
	if trial.Scenario != nil {
		if d := trial.Scenario.Spec.Timeouts.Probe.Std(); d > 0 {
			return d
		}
	}
	return spec.DefaultProbeTimeout.Std()
}

// snapshot runs fetch under the probe timeout and records the outcome.
func (b *baseProber) snapshot(ctx context.Context, trial *core.TrialEnv, phase state.Phase, fetch func(context.Context) ([]state.Row, error)) (state.Snapshot, error) {
	if err := checkTrial("systems.probe", trial); err != nil {
		return state.Snapshot{}, err
	}
	if phase != state.Before && phase != state.After {
		return state.Snapshot{}, errs.Newf(errs.KindInternal, "systems.probe", "unknown probe phase %q", phase)
	}
	limit := probeTimeout(trial)
	pctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	rows, err := fetch(pctx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			err = errs.Wrap(errs.KindTimeout, "systems.probe", err, fmt.Sprintf("probe %q did not finish within %s", b.p.Name, limit))
		} else {
			var ee *errs.Error
			if errors.As(err, &ee) && ee.Kind != errs.KindInternal {
				// Keep the kind (configuration, spec, cancellation ...) and
				// name the probe.
				c := *ee
				c.Msg = fmt.Sprintf("probe %q (%s): %s", b.p.Name, phase, c.Msg)
				err = &c
			} else {
				err = errs.Wrap(errs.KindProbe, "systems.probe", err, fmt.Sprintf("probe %q (%s)", b.p.Name, phase))
			}
		}
		b.journal(ctx, trial, phase, nil, err)
		return state.Snapshot{}, err
	}
	if rows == nil {
		rows = []state.Row{}
	}
	redacted := trial.Redactor.Rows(rows)
	if redacted == nil {
		redacted = []state.Row{}
	}
	if err := b.journal(ctx, trial, phase, redacted, nil); err != nil {
		return state.Snapshot{}, err
	}
	var key []string
	if len(b.p.Key) > 0 {
		key = append(key, b.p.Key...)
	}
	return state.Snapshot{Probe: b.p.Name, Phase: phase, TakenAt: time.Now().UTC(), Key: key, Rows: redacted}, nil
}

// journal records the snapshot (or the failure) of a probe. The rows are
// stored as one JSON array blob, canonical because row maps marshal with
// sorted keys.
func (b *baseProber) journal(ctx context.Context, trial *core.TrialEnv, phase state.Phase, rows []state.Row, probeErr error) error {
	jctx, cancel := detached(ctx)
	defer cancel()
	snap := &journal.Snapshot{Probe: b.p.Name, Phase: phase, Key: b.p.Key}
	if probeErr != nil {
		snap.Error = trial.Redactor.Text(probeErr.Error())
	} else {
		data, err := json.Marshal(rows)
		if err != nil {
			return errs.Wrap(errs.KindInternal, "systems.probe", err, "cannot encode rows")
		}
		digest, err := trial.Blobs.Put(jctx, data)
		if err != nil {
			return errs.Wrap(errs.KindStore, "systems.probe", err, "cannot store the snapshot rows")
		}
		snap.Rows = &journal.Body{Digest: digest, Size: int64(len(data)), ContentType: "application/json"}
		snap.RowCount = len(rows)
	}
	_, err := trial.Journal.Append(jctx, journal.Event{Kind: journal.KindSnapshot, Snapshot: snap})
	if err != nil {
		if probeErr != nil {
			slog.Warn("cannot journal failed probe", "probe", b.p.Name, "error", err)
			return nil
		}
		return errs.Wrap(errs.KindStore, "systems.probe", err, "cannot journal the snapshot")
	}
	return nil
}

// sql

type sqlProber struct {
	baseProber
	db *database
}

func (p *sqlProber) Snapshot(ctx context.Context, trial *core.TrialEnv, phase state.Phase) (state.Snapshot, error) {
	return p.snapshot(ctx, trial, phase, func(ctx context.Context) ([]state.Row, error) {
		if trial.Vars == nil {
			return nil, errs.New(errs.KindInternal, "systems.probe", "the trial environment has no template variables")
		}
		args, err := expandAny(trial, p.p.SQL.Args)
		if err != nil {
			return nil, err
		}
		list, _ := args.([]any)
		return p.db.query(ctx, p.p.SQL.Query, sqlArgs(list))
	})
}

// http

type httpProber struct {
	baseProber
	up   *upstream
	rows *celx.Program
}

func (p *httpProber) Snapshot(ctx context.Context, trial *core.TrialEnv, phase state.Phase) (state.Snapshot, error) {
	return p.snapshot(ctx, trial, phase, func(ctx context.Context) ([]state.Row, error) {
		h := p.p.HTTP
		method := strings.ToUpper(h.Method)
		if method == "" {
			method = http.MethodGet
		}
		req := &request{method: method}
		var err error
		if req.path, err = expandString(trial, h.Path); err != nil {
			return nil, err
		}
		if req.query, err = expandMap(trial, h.Query); err != nil {
			return nil, err
		}
		if req.headers, err = expandMap(trial, h.Headers); err != nil {
			return nil, err
		}
		resp, err := p.up.do(ctx, req)
		if err != nil {
			return nil, err
		}
		return p.mapRows(ctx, trial, req, resp)
	})
}

func (p *httpProber) mapRows(ctx context.Context, trial *core.TrialEnv, req *request, resp *response) ([]state.Row, error) {
	where := fmt.Sprintf("%s %s on upstream %s returned HTTP %d", req.method, req.path, p.up.name, resp.status)
	if resp.truncated {
		return nil, errs.Newf(errs.KindProbe, "systems.http", "%s with a body larger than %d bytes", where, maxResponse)
	}
	parsed, isJSON, jerr := jsonBody(resp.header, resp.body)
	if jerr != nil {
		return nil, errs.Newf(errs.KindProbe, "systems.http", "%s with an invalid JSON body (%v): %s", where, jerr, snippet(resp.body, 200))
	}
	var jv any
	if isJSON {
		jv = state.Normalize(parsed)
	}
	response := map[string]any{
		"status":  int64(resp.status),
		"headers": headerMap(resp.header),
		"body":    string(resp.body),
		"json":    jv,
	}
	vars := map[string]any{"response": response, "vars": stringsToAny(trial.Vars["vars"]), "environment": nonNil(trial.Vars["environment"])}
	out, err := p.rows.EvalNative(ctx, vars)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		msg := fmt.Sprintf("rows expression %q failed: %v (%s)", p.rows.Expr, err, where)
		if resp.status < 200 || resp.status > 299 {
			msg += ": " + snippet(resp.body, 200)
		}
		return nil, errs.New(errs.KindProbe, "systems.http", msg)
	}
	list, ok := out.([]any)
	if !ok {
		return nil, errs.Newf(errs.KindProbe, "systems.http", "rows expression %q must evaluate to a list of maps, found %s (%s)", p.rows.Expr, typeName(out), where)
	}
	rows := make([]state.Row, len(list))
	for i, e := range list {
		m, ok := e.(map[string]any)
		if !ok {
			return nil, errs.Newf(errs.KindProbe, "systems.http", "rows expression %q: element %d is %s, not a map (%s)", p.rows.Expr, i, typeName(e), where)
		}
		rows[i] = state.Row(m)
	}
	return state.NormalizeRows(rows), nil
}

func headerMap(h http.Header) map[string]any {
	out := make(map[string]any, len(h))
	for k, vs := range h {
		out[strings.ToLower(k)] = strings.Join(vs, ", ")
	}
	return out
}

func stringsToAny(m map[string]string) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func nonNil(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func typeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case string:
		return "a string"
	case bool:
		return "a bool"
	case int64, float64:
		return "a number"
	case []any:
		return "a list"
	case map[string]any:
		return "a map"
	}
	return fmt.Sprintf("%T", v)
}

// plugin

type pluginProber struct{ baseProber }

func (p *pluginProber) Snapshot(ctx context.Context, trial *core.TrialEnv, phase state.Phase) (state.Snapshot, error) {
	return p.snapshot(ctx, trial, phase, func(ctx context.Context) ([]state.Row, error) {
		if trial.Plugins == nil {
			return nil, errs.Newf(errs.KindConfig, "systems.probe", "probe %q uses plugin %q, but the environment declares no plugins", p.p.Name, p.p.Plugin.Plugin)
		}
		cfg, err := expandAny(trial, p.p.Plugin.Config)
		if err != nil {
			return nil, err
		}
		if cfg == nil || len(p.p.Plugin.Config) == 0 {
			cfg = map[string]any{}
		}
		var res struct {
			Rows *[]state.Row `json:"rows"`
		}
		err = trial.Plugins.Call(ctx, p.p.Plugin.Plugin, plugin.MethodProbeSnapshot, map[string]any{
			"probe":  p.p.Name,
			"phase":  string(phase),
			"config": cfg,
			"trial":  plugin.TrialOf(trial),
		}, &res)
		if err != nil {
			return nil, err
		}
		if res.Rows == nil {
			return nil, errs.Newf(errs.KindProbe, "systems.probe", "plugin %q answered probe/snapshot without a rows member", p.p.Plugin.Plugin)
		}
		return state.NormalizeRows(*res.Rows), nil
	})
}
