// Package target drives the agent under test. It provides the three adapters
// of the target protocol (docs/integrations.md): an HTTP endpoint that receives
// one POST per session, a subprocess started per session, and a plugin that
// is driven over the JSON-RPC protocol of internal/plugin.
//
// All adapters share one contract. Agent misbehaviour (non-zero exit, a 5xx
// from the agent, a crash, a timeout, an invalid claim) is reported in the
// session outcome with a nil error. An error is returned only when the agent
// could not be driven at all (spawn failure, connection refused, a response
// that is not the protocol), which makes the trial an error rather than a
// failure. Claims are validated, redacted and handed to Session.Claims as
// they arrive; output is redacted before it is placed in the outcome.
package target

import (
	"context"
	"errors"
	"os"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/target/expand"
)

// lookupEnv resolves inheritEnv names; tests replace it.
var lookupEnv = os.LookupEnv

// New prepares the target adapter for one trial from
// trial.Env.Spec.Target. It implements core.TargetFactory. For plugin targets
// it performs target/prepare.
func New(ctx context.Context, trial *core.TrialEnv) (core.Target, error) {
	if trial == nil || trial.Env == nil {
		return nil, errs.New(errs.KindInternal, "target.new", "trial environment is nil")
	}
	if trial.Redactor == nil || trial.Journal == nil {
		// Refuse to run without redaction and a journal rather than
		// letting agent output reach either unprotected.
		return nil, errs.New(errs.KindInternal, "target.new", "trial has no redactor or journal")
	}
	t := &trial.Env.Spec.Target
	variants := 0
	for _, set := range []bool{t.HTTP != nil, t.Subprocess != nil, t.Plugin != nil} {
		if set {
			variants++
		}
	}
	if variants != 1 {
		return nil, errs.Newf(errs.KindInvalidSpec, "target.new", "environment target must declare exactly one of http, subprocess or plugin (found %d)", variants)
	}
	switch {
	case t.HTTP != nil:
		return newHTTP(ctx, trial, t.HTTP)
	case t.Subprocess != nil:
		return newSubprocess(ctx, trial, t.Subprocess)
	default:
		return newPlugin(ctx, trial, t.Plugin)
	}
}

var _ core.TargetFactory = New

// expandStrings resolves the secret references and templates of every value
// of m in one pass (internal/target/expand): only references written in the
// environment file are resolved, never one that a template value carries,
// because the redactor learns secrets from exactly the references written
// there.
func expandStrings(ctx context.Context, trial *core.TrialEnv, what string, m map[string]string) (map[string]string, error) {
	out, err := expand.CredentialMap(ctx, secrets(trial), m, trial.Vars)
	if err != nil {
		var e *errs.Error
		if errors.As(err, &e) && e.Kind == errs.KindInvalidSpec {
			c := *e
			c.Op = "target.new"
			c.Msg = "target " + what + ": " + c.Msg
			if c.Hint == "" {
				c.Hint = "target values may use run, scenario, trial, vars and environment templates; session templates are only available in session input"
			}
			return nil, &c
		}
		return nil, err
	}
	return out, nil
}

func expandString(ctx context.Context, trial *core.TrialEnv, what, s string) (string, error) {
	m, err := expandStrings(ctx, trial, what, map[string]string{"v": s})
	if err != nil {
		return "", err
	}
	return m["v"], nil
}

func secrets(trial *core.TrialEnv) secret.Provider {
	if trial.Secrets == nil {
		return secret.Env{}
	}
	return trial.Secrets
}
