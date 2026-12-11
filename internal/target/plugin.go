package target

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// pluginTarget drives the agent through a plugin: target/prepare once per
// trial, target/runSession per session, and session/claim notifications
// while a session runs.
type pluginTarget struct {
	trial  *core.TrialEnv
	host   core.PluginHost
	name   string
	router *claimRouter
	once   sync.Once
}

func newPlugin(ctx context.Context, trial *core.TrialEnv, cfg *spec.PluginCall) (core.Target, error) {
	if trial.Plugins == nil {
		return nil, errs.Newf(errs.KindConfig, "target.new", "target plugin %q requires a plugin host, but the environment declares no plugins", cfg.Plugin).
			WithHint("declare the plugin under spec.plugins in the environment file")
	}
	config, err := expandConfig(cfg.Config, trial)
	if err != nil {
		return nil, err
	}
	t := &pluginTarget{trial: trial, host: trial.Plugins, name: cfg.Plugin, router: acquireRouter(trial.Plugins, cfg.Plugin)}
	err = trial.Plugins.Call(ctx, cfg.Plugin, plugin.MethodTargetPrepare, map[string]any{
		"trial":  plugin.TrialOf(trial),
		"config": config,
	}, nil)
	if err != nil {
		t.release()
		return nil, err
	}
	return t, nil
}

func expandConfig(c map[string]any, trial *core.TrialEnv) (map[string]any, error) {
	if c == nil {
		return map[string]any{}, nil
	}
	v, err := tmpl.ExpandAny(c, trial.Vars)
	if err != nil {
		return nil, &errs.Error{Kind: errs.KindInvalidSpec, Op: "target.new", Msg: "invalid template in target.plugin.config", Err: err}
	}
	out, _ := v.(map[string]any)
	return out, nil
}

var sessionSeq atomic.Uint64

// sessionParams is the session object of target/runSession. id is unique
// across every trial that shares the plugin process, which the session key
// alone is not (trials of one run execute concurrently and each has a
// "booker#0"); plugins echo it in session/claim notifications.
type sessionParams struct {
	ID          string            `json:"id"`
	Key         string            `json:"key"`
	Name        string            `json:"name"`
	Replica     int               `json:"replica"`
	Input       map[string]any    `json:"input"`
	Upstreams   map[string]string `json:"upstreams"`
	Env         map[string]string `json:"env,omitempty"`
	Seed        string            `json:"seed"`
	Now         string            `json:"now"`
	Deadline    string            `json:"deadline,omitempty"`
	TraceParent string            `json:"traceparent,omitempty"`
	Trial       plugin.Trial      `json:"trial"`
}

type sessionResult struct {
	Status   string          `json:"status"`
	Output   json.RawMessage `json:"output"`
	ExitCode *int            `json:"exitCode"`
	Error    string          `json:"error"`
}

// RunSession implements core.Target.
func (t *pluginTarget) RunSession(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
	if s.Claims == nil {
		return nil, errs.New(errs.KindInternal, "target.plugin", "session has no claim sink")
	}
	out := &model.SessionOutcome{Session: s.Key, Started: time.Now().UTC()}
	defer func() { out.Finished = time.Now().UTC() }()

	id := fmt.Sprintf("%s/%s/%d/%s/%d", t.trial.Run, scenarioOf(t.trial), t.trial.Index, s.Key, sessionSeq.Add(1))
	ps := &pluginSession{id: id, key: s.Key, pump: newClaimPump(ctx, s.Claims, t.trial.Redactor, s.Key, "plugin")}
	t.router.register(ps)
	defer t.router.unregister(ps)

	params := sessionParams{
		ID: id, Key: s.Key, Name: s.Name, Replica: s.Replica, Input: s.Input, Upstreams: s.Upstreams, Env: s.Env,
		Seed: s.Seed.String(), Now: s.Now.UTC().Format(time.RFC3339Nano), TraceParent: s.TraceParent,
		Trial: plugin.TrialOf(t.trial),
	}
	if params.Input == nil {
		params.Input = map[string]any{}
	}
	if params.Upstreams == nil {
		params.Upstreams = map[string]string{}
	}
	rctx, cancel := ctx, context.CancelFunc(func() {})
	if !s.Deadline.IsZero() {
		params.Deadline = s.Deadline.UTC().Format(time.RFC3339Nano)
		rctx, cancel = context.WithDeadline(ctx, s.Deadline)
	}
	defer cancel()

	var res sessionResult
	err := t.host.Call(rctx, t.name, plugin.MethodTargetRunSession, map[string]any{"session": params}, &res)
	ps.pump.close()
	claims, invalid, sinkErr := ps.pump.result()
	if sinkErr != nil {
		return nil, errs.Wrap(errs.KindStore, "target.plugin", sinkErr, "journaling a claim failed")
	}
	out.Claims = claims
	if err != nil {
		if o := interrupted(rctx, out); o != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
			failOnInvalidClaims(o, invalid)
			return o, nil
		}
		return nil, err
	}
	switch res.Status {
	case "completed":
		out.Status = model.SessionCompleted
	case "failed":
		out.Status = model.SessionFailed
	case "crashed":
		out.Status = model.SessionCrashed
	case "timeout":
		out.Status = model.SessionTimeout
	default:
		return nil, errs.Newf(errs.KindTarget, "target.plugin", "plugin %q returned session status %q; expected completed, failed, crashed or timeout", t.name, res.Status).
			WithHint("fix target/runSession in the plugin")
	}
	out.ExitCode = res.ExitCode
	if res.Error != "" {
		out.Error = t.trial.Redactor.Text(res.Error)
	}
	failOnInvalidClaims(out, invalid)
	finishOutput(t.trial.Redactor, rawOutput(res.Output), out)
	return out, nil
}

func scenarioOf(trial *core.TrialEnv) string {
	if trial.Scenario == nil {
		return ""
	}
	return trial.Scenario.Metadata.Name
}

// Close implements core.Target. The plugin host belongs to the run and is
// closed by its owner; the target only gives up its claim routing.
func (t *pluginTarget) Close(context.Context) error {
	t.release()
	return nil
}

func (t *pluginTarget) release() { t.once.Do(func() { releaseRouter(t.host, t.name, t.router) }) }

// pluginSession is a session whose claims the router may deliver.
type pluginSession struct {
	id   string
	key  string
	pump *claimPump
}

// claimRouter routes session/claim notifications of one plugin to the
// session they belong to. A plugin host keeps one handler per notification
// method, but many trials (each with its own targets) share the plugin
// process, so the handler is installed once per (host, plugin) and
// reference counted.
type claimRouter struct {
	mu     sync.Mutex
	refs   int
	byID   map[string]*pluginSession
	byKey  map[string][]*pluginSession
	plugin string
}

type routerKey struct {
	host   core.PluginHost
	plugin string
}

var (
	routersMu sync.Mutex
	routers   = map[routerKey]*claimRouter{}
)

func acquireRouter(host core.PluginHost, name string) *claimRouter {
	// A host whose dynamic type is not comparable cannot key the registry;
	// it gets a private router (sufficient when trials are not concurrent).
	keyable := reflect.TypeOf(host).Comparable()
	routersMu.Lock()
	defer routersMu.Unlock()
	k := routerKey{host, name}
	if keyable {
		if r, ok := routers[k]; ok {
			r.refs++
			return r
		}
	}
	r := &claimRouter{refs: 1, plugin: name, byID: map[string]*pluginSession{}, byKey: map[string][]*pluginSession{}}
	if keyable {
		routers[k] = r
	}
	host.Notify(name, plugin.NotifySessionClaim, r.handle)
	return r
}

func releaseRouter(host core.PluginHost, name string, r *claimRouter) {
	routersMu.Lock()
	defer routersMu.Unlock()
	r.refs--
	if r.refs > 0 {
		return
	}
	if reflect.TypeOf(host).Comparable() {
		delete(routers, routerKey{host, name})
	}
	// Late claims after the last target is gone have nowhere to go.
	host.Notify(name, plugin.NotifySessionClaim, func([]byte) {})
}

func (r *claimRouter) register(ps *pluginSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byID[ps.id] = ps
	r.byKey[ps.key] = append(r.byKey[ps.key], ps)
}

func (r *claimRouter) unregister(ps *pluginSession) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.byID, ps.id)
	l := r.byKey[ps.key]
	for i, x := range l {
		if x == ps {
			l = append(l[:i], l[i+1:]...)
			break
		}
	}
	if len(l) == 0 {
		delete(r.byKey, ps.key)
	} else {
		r.byKey[ps.key] = l
	}
}

// handle receives session/claim {session, claim}. "session" is the id given
// in target/runSession; the session key is accepted as a fallback and is
// unambiguous only while a single session with that key is running.
func (r *claimRouter) handle(params []byte) {
	var p struct {
		Session string          `json:"session"`
		Claim   json.RawMessage `json:"claim"`
	}
	if err := json.Unmarshal(params, &p); err != nil || len(p.Claim) == 0 {
		slog.Warn("malformed session/claim notification", "plugin", r.plugin, "error", err)
		return
	}
	r.mu.Lock()
	ps := r.byID[p.Session]
	var ambiguous []*pluginSession
	if ps == nil {
		switch l := r.byKey[p.Session]; len(l) {
		case 0:
		case 1:
			ps = l[0]
		default:
			ambiguous = append(ambiguous, l...)
		}
	}
	r.mu.Unlock()
	switch {
	case ps != nil:
		ps.pump.feed(p.Claim)
	case len(ambiguous) > 0:
		// The claim cannot be attributed, and guessing would credit one
		// session with another's claim. Every candidate is told, so the
		// problem shows up in their outcomes.
		for _, a := range ambiguous {
			a.pump.reject(fmt.Sprintf("a session/claim notification addressed %q, which is shared by %d concurrent sessions; the plugin must echo the session id from target/runSession", p.Session, len(ambiguous)))
		}
	default:
		slog.Warn("session/claim for an unknown or finished session", "plugin", r.plugin, "session", p.Session)
	}
}
