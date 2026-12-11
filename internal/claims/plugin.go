package claims

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// PluginMethod is the plugin method that extracts claims.
const PluginMethod = "extractor/extract"

// Plugin extracts claims by calling a plugin's extractor/extract method
// with
//
//	{"session": {"key", "name", "replica", "status", "exitCode", "error"},
//	 "output":  {"raw": string, "json": any},
//	 "config":  spec.claims.plugin.config}
//
// and decoding {"claims": [...]} from the result, with the same strict
// claim shape as the CEL extractor.
type Plugin struct {
	plugin string
	config map[string]any
}

var _ core.Extractor = (*Plugin)(nil)

// NewPlugin returns the plugin extractor for c.
func NewPlugin(c *spec.PluginCall) (*Plugin, error) {
	if c == nil || c.Plugin == "" {
		return nil, errs.New(errs.KindInvalidSpec, "claims.plugin", "claims source plugin requires plugin.plugin").
			WithSubject("spec.claims.plugin.plugin")
	}
	return &Plugin{plugin: c.Plugin, config: c.Config}, nil
}

// pluginRequest is the params object of extractor/extract.
type pluginRequest struct {
	Session pluginSession  `json:"session"`
	Output  pluginOutput   `json:"output"`
	Config  map[string]any `json:"config"`
}

type pluginSession struct {
	Key      string `json:"key"`
	Name     string `json:"name"`
	Replica  int    `json:"replica"`
	Status   string `json:"status"`
	ExitCode *int   `json:"exitCode"`
	Error    string `json:"error,omitempty"`
}

type pluginOutput struct {
	Raw  string `json:"raw"`
	JSON any    `json:"json"`
}

// Extract implements core.Extractor.
func (p *Plugin) Extract(ctx context.Context, trial *core.TrialEnv, outcome *model.SessionOutcome) ([]model.Claim, error) {
	const op = "claims.plugin"
	if err := checkOutcome(op, outcome); err != nil {
		return nil, err
	}
	if trial == nil || trial.Plugins == nil {
		return nil, errs.Newf(errs.KindConfig, op, "claims plugin %q is not available: the environment declares no plugins", p.plugin).
			WithSubject("spec.claims.plugin.plugin").WithHint("declare the plugin under spec.plugins in the environment file")
	}
	s := sessionOf(outcome)
	cfg := p.config
	if cfg == nil {
		cfg = map[string]any{}
	}
	req := pluginRequest{
		Session: pluginSession{Key: s.Key, Name: s.Name, Replica: s.Replica, Status: string(s.Status), ExitCode: s.ExitCode, Error: s.Error},
		Output:  pluginOutput{Raw: string(outcome.Output), JSON: outcome.OutputJSON},
		Config:  cfg,
	}
	var resp struct {
		Claims json.RawMessage `json:"claims"`
	}
	if err := trial.Plugins.Call(ctx, p.plugin, PluginMethod, req, &resp); err != nil {
		return nil, errs.Wrap(errs.KindUnavailable, op, err, fmt.Sprintf("plugin %q %s failed for session %s", p.plugin, PluginMethod, outcome.Session))
	}
	if len(resp.Claims) == 0 || string(resp.Claims) == "null" {
		return nil, nil
	}
	v, err := decodeJSON(resp.Claims)
	if err != nil {
		return nil, (&errs.Error{Kind: errs.KindUnavailable, Op: op, Subject: "plugin " + p.plugin,
			Msg: "plugin returned malformed claims", Err: err})
	}
	if _, ok := v.([]any); !ok {
		return nil, errs.Newf(errs.KindUnavailable, op, "plugin %q returned claims of type %s, want a list", p.plugin, typeName(v))
	}
	out, err := decodeClaims(v, outcome.Session, "plugin")
	if err != nil {
		return nil, (&errs.Error{Kind: errs.KindUnavailable, Op: op, Subject: "plugin " + p.plugin,
			Msg: "plugin returned an invalid claim for session " + outcome.Session, Err: err})
	}
	return out, nil
}
