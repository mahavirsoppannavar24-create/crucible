package systems

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Steps implements core.Systems.
func (s *Systems) Steps() core.StepRunner { return stepRunner{s} }

type stepRunner struct{ s *Systems }

// setupTimeout bounds one step. Teardown steps share the setup timeout: the
// scenario has no separate setting.
func setupTimeout(trial *core.TrialEnv) time.Duration {
	if trial.Scenario != nil {
		if d := trial.Scenario.Spec.Timeouts.Setup.Std(); d > 0 {
			return d
		}
	}
	return spec.DefaultSetupTimeout.Std()
}

// Run implements core.StepRunner. The step event is journaled whether the
// step succeeded or not.
func (r stepRunner) Run(ctx context.Context, trial *core.TrialEnv, phase string, step *spec.Step) error {
	if err := checkTrial("systems.step", trial); err != nil {
		return err
	}
	if step == nil {
		return errs.New(errs.KindInternal, "systems.step", "no step")
	}
	if phase != "setup" && phase != "teardown" {
		return errs.Newf(errs.KindInternal, "systems.step", "unknown step phase %q", phase)
	}
	n := 0
	for _, set := range []bool{step.HTTP != nil, step.SQL != nil, step.Plugin != nil} {
		if set {
			n++
		}
	}
	if n != 1 {
		return errs.Newf(errs.KindInvalidSpec, "systems.step", "step %q must set exactly one of http, sql or plugin", step.Name)
	}
	limit := setupTimeout(trial)
	sctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	start := time.Now()
	var kind, detail string
	var err error
	switch {
	case step.HTTP != nil:
		kind = "http"
		detail, err = r.runHTTP(sctx, trial, step)
	case step.SQL != nil:
		kind = "sql"
		detail, err = r.runSQL(sctx, trial, step)
	default:
		kind = "plugin"
		detail, err = r.runPlugin(sctx, trial, phase, step)
	}
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
			err = errs.Wrap(errs.KindTimeout, "systems.step", err, fmt.Sprintf("%s step %q did not finish within %s", phase, step.Name, limit))
		default:
			var ee *errs.Error
			if errors.As(err, &ee) && ee.Kind != errs.KindInternal {
				c := *ee
				c.Msg = fmt.Sprintf("%s step %q: %s", phase, step.Name, c.Msg)
				err = &c
			} else {
				err = errs.Wrap(errs.KindProbe, "systems.step", err, fmt.Sprintf("%s step %q", phase, step.Name))
			}
		}
		if detail == "" {
			detail = err.Error()
		}
	}
	dur := time.Since(start)

	jctx, jcancel := detached(ctx)
	defer jcancel()
	_, jerr := trial.Journal.Append(jctx, journal.Event{Kind: journal.KindStep, Step: &journal.Step{
		Name: step.Name, Phase: phase, Kind: kind, OK: err == nil,
		Detail: trial.Redactor.Text(detail), Duration: dur.Nanoseconds(),
	}})
	if jerr != nil && err == nil {
		return errs.Wrap(errs.KindStore, "systems.step", jerr, fmt.Sprintf("cannot journal %s step %q", phase, step.Name))
	}
	return err
}

func (r stepRunner) runHTTP(ctx context.Context, trial *core.TrialEnv, step *spec.Step) (string, error) {
	h := step.HTTP
	up, err := r.s.upstream(h.Upstream, fmt.Sprintf("step %q", step.Name))
	if err != nil {
		return "", err
	}
	method := strings.ToUpper(h.Method)
	if method == "" {
		return "", errs.Newf(errs.KindInvalidSpec, "systems.step", "step %q: http.method is required", step.Name)
	}
	req := &request{method: method}
	if req.path, err = expandString(trial, h.Path); err != nil {
		return "", err
	}
	if req.query, err = expandMap(trial, h.Query); err != nil {
		return "", err
	}
	if req.headers, err = expandMap(trial, h.Headers); err != nil {
		return "", err
	}
	if h.Body != nil {
		body, err := expandAny(trial, h.Body)
		if err != nil {
			return "", err
		}
		switch b := body.(type) {
		case string:
			// A string body is sent as is.
			req.body = []byte(b)
		default:
			enc, err := json.Marshal(b)
			if err != nil {
				return "", errs.Wrap(errs.KindInvalidSpec, "systems.step", err, fmt.Sprintf("step %q: body is not JSON-encodable", step.Name))
			}
			req.body = enc
			if !hasHeader(req.headers, "Content-Type") {
				if req.headers == nil {
					req.headers = map[string]string{}
				}
				req.headers["Content-Type"] = "application/json"
			}
		}
	}
	resp, err := up.do(ctx, req)
	if err != nil {
		return "", err
	}
	detail := fmt.Sprintf("%s %s -> %d", method, req.path, resp.status)
	ok := resp.status >= 200 && resp.status <= 299
	if len(h.ExpectStatus) > 0 {
		ok = false
		for _, s := range h.ExpectStatus {
			if s == resp.status {
				ok = true
			}
		}
	}
	if !ok {
		want := "2xx"
		if len(h.ExpectStatus) > 0 {
			want = fmt.Sprint(h.ExpectStatus)
		}
		body := snippet(resp.body, 300)
		detail += fmt.Sprintf(" (expected %s): %s", want, body)
		return detail, errs.Newf(errs.KindProbe, "systems.http", "%s %s on upstream %s returned HTTP %d, expected %s: %s", method, req.path, up.name, resp.status, want, body)
	}
	return detail, nil
}

func hasHeader(h map[string]string, name string) bool {
	for k := range h {
		if strings.EqualFold(k, name) {
			return true
		}
	}
	return false
}

func (r stepRunner) runSQL(ctx context.Context, trial *core.TrialEnv, step *spec.Step) (string, error) {
	q := step.SQL
	db, err := r.s.database(q.Database, fmt.Sprintf("step %q", step.Name))
	if err != nil {
		return "", err
	}
	args, err := expandAny(trial, q.Args)
	if err != nil {
		return "", err
	}
	list, _ := args.([]any)
	n, err := db.exec(ctx, q.Statement, sqlArgs(list))
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d rows affected", n), nil
}

func (r stepRunner) runPlugin(ctx context.Context, trial *core.TrialEnv, phase string, step *spec.Step) (string, error) {
	pc := step.Plugin
	if trial.Plugins == nil {
		return "", errs.Newf(errs.KindConfig, "systems.step", "step %q uses plugin %q, but the environment declares no plugins", step.Name, pc.Plugin)
	}
	cfg := map[string]any{}
	if len(pc.Config) > 0 {
		v, err := expandAny(trial, pc.Config)
		if err != nil {
			return "", err
		}
		cfg, _ = v.(map[string]any)
	}
	err := trial.Plugins.Call(ctx, pc.Plugin, plugin.MethodStepRun, map[string]any{
		"phase":  phase,
		"step":   step.Name,
		"config": cfg,
		"trial":  plugin.TrialOf(trial),
	}, nil)
	if err != nil {
		return "", err
	}
	return "plugin " + pc.Plugin + " ok", nil
}
