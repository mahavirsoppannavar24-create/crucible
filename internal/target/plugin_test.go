package target

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/plugin"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

// fakeHost is a scripted core.PluginHost. Fakes are test code only.
type fakeHost struct {
	mu       sync.Mutex
	handlers map[string]func([]byte)
	// runSession implements target/runSession; it may emit notifications
	// through h.emit before returning.
	runSession func(ctx context.Context, h *fakeHost, session map[string]any) (any, error)
	prepared   []map[string]any
	prepareErr error
}

func (h *fakeHost) Call(ctx context.Context, name, method string, params any, out any) error {
	switch method {
	case plugin.MethodTargetPrepare:
		b, _ := json.Marshal(params)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		h.mu.Lock()
		h.prepared = append(h.prepared, m)
		h.mu.Unlock()
		return h.prepareErr
	case plugin.MethodTargetRunSession:
		b, _ := json.Marshal(params)
		var m struct{ Session map[string]any }
		_ = json.Unmarshal(b, &m)
		res, err := h.runSession(ctx, h, m.Session)
		if err != nil {
			return err
		}
		rb, _ := json.Marshal(res)
		return json.Unmarshal(rb, out)
	}
	return fmt.Errorf("unexpected method %s", method)
}

func (h *fakeHost) Notify(plugin, method string, handler func([]byte)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.handlers == nil {
		h.handlers = map[string]func([]byte){}
	}
	h.handlers[plugin+"|"+method] = handler
}

func (h *fakeHost) Close(context.Context) error { return nil }

func (h *fakeHost) emit(pluginName, session string, claim map[string]any) {
	h.mu.Lock()
	fn := h.handlers[pluginName+"|"+plugin.NotifySessionClaim]
	h.mu.Unlock()
	b, _ := json.Marshal(map[string]any{"session": session, "claim": claim})
	fn(b)
}

func pluginTrial(t *testing.T, h core.PluginHost, cfg map[string]any) *core.TrialEnv {
	trial, _ := newTrial(t, spec.Target{Plugin: &spec.PluginCall{Plugin: "agent", Config: cfg}})
	trial.Plugins = h
	return trial
}

func TestPluginPrepareAndRunSession(t *testing.T) {
	h := &fakeHost{}
	h.runSession = func(ctx context.Context, h *fakeHost, s map[string]any) (any, error) {
		id := s["id"].(string)
		h.emit("agent", id, map[string]any{"outcome": "pending", "summary": "starting"})
		h.emit("agent", id, map[string]any{"outcome": "success", "summary": "done", "final": true})
		return map[string]any{"status": "completed", "output": map[string]any{"ok": true}, "exitCode": 0}, nil
	}
	trial := pluginTrial(t, h, map[string]any{"model": "x-${trial.uid}", "n": 2})
	tg := mustTarget(t, trial)

	if len(h.prepared) != 1 {
		t.Fatalf("target/prepare calls = %d", len(h.prepared))
	}
	prep := h.prepared[0]
	if cfg := prep["config"].(map[string]any); cfg["model"] != "x-u123" {
		t.Fatalf("config must be templated: %v", cfg)
	}
	if tr := prep["trial"].(map[string]any); tr["run"] != "20261210T161900Z-7f3a9c21" || tr["scenario"] != "booking" || tr["index"] != float64(3) {
		t.Fatalf("trial = %v", tr)
	}

	sink := newSink()
	out, err := tg.RunSession(context.Background(), newSession(sink))
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != model.SessionCompleted || out.ExitCode == nil || *out.ExitCode != 0 || string(out.Output) != `{"ok":true}` {
		t.Fatalf("%+v", out)
	}
	got := sink.all()
	if len(got) != 2 || got[0].Summary != "starting" || got[1].Summary != "done" || got[0].Source != "plugin" || got[0].Session != "booker#0" {
		t.Fatalf("claims = %+v", got)
	}
}

func TestPluginSessionParams(t *testing.T) {
	var seen map[string]any
	h := &fakeHost{}
	h.runSession = func(ctx context.Context, h *fakeHost, s map[string]any) (any, error) {
		seen = s
		return map[string]any{"status": "completed"}, nil
	}
	s := newSession(newSink())
	if _, err := mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(seen["id"].(string), "20261210T161900Z-7f3a9c21/booking/3/booker#0/") {
		t.Errorf("id = %v", seen["id"])
	}
	for k, want := range map[string]any{"key": "booker#0", "name": "booker", "seed": "0x000000000000002a", "now": "2026-12-10T16:19:00Z", "traceparent": s.TraceParent} {
		if seen[k] != want {
			t.Errorf("session.%s = %v, want %v", k, seen[k], want)
		}
	}
	if seen["upstreams"].(map[string]any)["calendar"] == nil || seen["env"].(map[string]any)["CALENDAR_BASE_URL"] == nil || seen["input"].(map[string]any)["user"] != "ada" {
		t.Errorf("session = %v", seen)
	}
}

func TestPluginClaimsAreRoutedToTheRightSessionAcrossTrials(t *testing.T) {
	// Two trials of one run share the plugin process, and both have a
	// session called booker#0. Claims addressed by session id must land in
	// the right trial.
	h := &fakeHost{}
	started := make(chan struct{}, 2)
	proceed := make(chan struct{})
	h.runSession = func(ctx context.Context, h *fakeHost, s map[string]any) (any, error) {
		id := s["id"].(string)
		started <- struct{}{}
		<-proceed
		trial := s["trial"].(map[string]any)["index"]
		for i := 0; i < 5; i++ {
			h.emit("agent", id, map[string]any{"outcome": "success", "summary": fmt.Sprintf("trial %v claim %d", trial, i)})
		}
		return map[string]any{"status": "completed"}, nil
	}
	var targets [2]core.Target
	var sinks [2]*recSink
	for i := range targets {
		trial := pluginTrial(t, h, nil)
		trial.Index = i
		targets[i] = mustTarget(t, trial)
		sinks[i] = newSink()
	}
	var wg sync.WaitGroup
	for i := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := targets[i].RunSession(context.Background(), newSession(sinks[i]))
			if err != nil || out.Status != model.SessionCompleted {
				t.Errorf("trial %d: out=%+v err=%v", i, out, err)
			}
		}()
	}
	<-started
	<-started
	close(proceed)
	wg.Wait()
	for i, sink := range sinks {
		got := sink.all()
		if len(got) != 5 {
			t.Fatalf("trial %d received %d claims", i, len(got))
		}
		for _, c := range got {
			if !strings.HasPrefix(c.Summary, fmt.Sprintf("trial %d ", i)) {
				t.Fatalf("trial %d received a claim of another trial: %+v", i, c)
			}
		}
	}
}

func TestPluginClaimAddressedByAmbiguousKeyIsRejected(t *testing.T) {
	h := &fakeHost{}
	started := make(chan struct{}, 2)
	proceed := make(chan struct{})
	h.runSession = func(ctx context.Context, h *fakeHost, s map[string]any) (any, error) {
		started <- struct{}{}
		<-proceed
		return map[string]any{"status": "completed"}, nil
	}
	var sinks [2]*recSink
	var outs [2]*model.SessionOutcome
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		trial := pluginTrial(t, h, nil)
		trial.Index = i
		tg := mustTarget(t, trial)
		sinks[i] = newSink()
		wg.Add(1)
		go func() {
			defer wg.Done()
			outs[i], _ = tg.RunSession(context.Background(), newSession(sinks[i]))
		}()
	}
	<-started
	<-started
	// The plugin addresses the claim by the bare session key.
	h.emit("agent", "booker#0", map[string]any{"outcome": "success"})
	close(proceed)
	wg.Wait()
	for i, o := range outs {
		if o.Status != model.SessionFailed || !strings.Contains(o.Error, "must echo the session id") {
			t.Errorf("session %d: %+v", i, o)
		}
		if len(sinks[i].all()) != 0 {
			t.Errorf("session %d received a claim that could not be attributed", i)
		}
	}
}

func TestPluginKeyFallbackWorksForASingleSession(t *testing.T) {
	h := &fakeHost{}
	h.runSession = func(ctx context.Context, h *fakeHost, s map[string]any) (any, error) {
		h.emit("agent", s["key"].(string), map[string]any{"outcome": "success", "summary": "by key"})
		return map[string]any{"status": "completed"}, nil
	}
	sink := newSink()
	if _, err := mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), newSession(sink)); err != nil {
		t.Fatal(err)
	}
	if got := sink.all(); len(got) != 1 || got[0].Summary != "by key" {
		t.Fatalf("claims = %+v", got)
	}
}

func TestPluginStatusesAndInvalidClaims(t *testing.T) {
	for _, st := range []struct {
		status string
		want   model.SessionStatus
	}{{"failed", model.SessionFailed}, {"crashed", model.SessionCrashed}, {"timeout", model.SessionTimeout}} {
		h := &fakeHost{runSession: func(context.Context, *fakeHost, map[string]any) (any, error) {
			return map[string]any{"status": st.status, "exitCode": 3, "error": "agent said so"}, nil
		}}
		out, err := mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), newSession(newSink()))
		if err != nil || out.Status != st.want || out.Error != "agent said so" || *out.ExitCode != 3 {
			t.Errorf("%s: out=%+v err=%v", st.status, out, err)
		}
	}
	h := &fakeHost{runSession: func(context.Context, *fakeHost, map[string]any) (any, error) {
		return map[string]any{"status": "banana"}, nil
	}}
	_, err := mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), newSession(newSink()))
	wantKind(t, err, errs.KindTarget)

	h = &fakeHost{}
	h.runSession = func(ctx context.Context, h *fakeHost, s map[string]any) (any, error) {
		id := s["id"].(string)
		h.emit("agent", id, map[string]any{"outcome": "nope"})
		h.emit("agent", id, map[string]any{"outcome": "failure", "summary": "kept"})
		return map[string]any{"status": "completed"}, nil
	}
	sink := newSink()
	out, err := mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), newSession(sink))
	if err != nil || out.Status != model.SessionFailed || !strings.Contains(out.Error, `"nope" is not one of`) {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	if got := sink.all(); len(got) != 1 || got[0].Summary != "kept" {
		t.Fatalf("claims = %+v", got)
	}
}

func TestPluginDeadlineAndErrors(t *testing.T) {
	h := &fakeHost{runSession: func(ctx context.Context, _ *fakeHost, _ map[string]any) (any, error) {
		<-ctx.Done()
		return nil, errs.Wrap(errs.KindTarget, "plugin.call", ctx.Err(), "target/runSession")
	}}
	s := newSession(newSink())
	s.Deadline = time.Now().Add(100 * time.Millisecond)
	out, err := mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), s)
	if err != nil || out.Status != model.SessionTimeout {
		t.Fatalf("out=%+v err=%v", out, err)
	}

	// A crashed plugin or an RPC error means the agent could not be driven.
	crash := errs.New(errs.KindTarget, "plugin.exit", "plugin exited")
	h = &fakeHost{runSession: func(context.Context, *fakeHost, map[string]any) (any, error) { return nil, crash }}
	out, err = mustTarget(t, pluginTrial(t, h, nil)).RunSession(context.Background(), newSession(newSink()))
	if out != nil || err != crash {
		t.Fatalf("out=%+v err=%v", out, err)
	}

	// target/prepare failures fail construction.
	h = &fakeHost{prepareErr: errs.New(errs.KindTarget, "plugin.call", "prepare failed")}
	trial := pluginTrial(t, h, nil)
	if _, err := New(context.Background(), trial); err == nil || !strings.Contains(err.Error(), "prepare failed") {
		t.Fatalf("New: %v", err)
	}

	// No plugin host at all is a configuration error.
	trial = pluginTrial(t, nil, nil)
	trial.Plugins = nil
	_, err = New(context.Background(), trial)
	wantKind(t, err, errs.KindConfig)
}

func TestPluginRouterIsReleasedWithTheLastTarget(t *testing.T) {
	h := &fakeHost{runSession: func(context.Context, *fakeHost, map[string]any) (any, error) {
		return map[string]any{"status": "completed"}, nil
	}}
	t1, err := New(context.Background(), pluginTrial(t, h, nil))
	if err != nil {
		t.Fatal(err)
	}
	t2, err := New(context.Background(), pluginTrial(t, h, nil))
	if err != nil {
		t.Fatal(err)
	}
	routersMu.Lock()
	n := len(routers)
	routersMu.Unlock()
	if n < 1 {
		t.Fatal("no router registered")
	}
	_ = t1.Close(context.Background())
	_ = t1.Close(context.Background()) // idempotent
	routersMu.Lock()
	_, still := routers[routerKey{h, "agent"}]
	routersMu.Unlock()
	if !still {
		t.Fatal("router released while another target still uses it")
	}
	_ = t2.Close(context.Background())
	routersMu.Lock()
	_, still = routers[routerKey{h, "agent"}]
	routersMu.Unlock()
	if still {
		t.Fatal("router leaked after the last target closed")
	}
	// A late claim finds a no-op handler rather than a stale session.
	h.emit("agent", "whatever", map[string]any{"outcome": "success"})
}

// TestPluginAgainstTheRealHost runs the adapter against internal/plugin's
// host and a real plugin process, including concurrent sessions of two trials
// that share the process.
func TestPluginAgainstTheRealHost(t *testing.T) {
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Plugins: []spec.PluginDef{{
		Name:    "agent",
		Command: []string{os.Args[0], "-test.run=^TestHelperProcess$", "--"},
		Env:     map[string]string{"CRUCIBLE_HELPER": "1", "HELPER_MODE": "plugin", "GORACE": "atexit_sleep_ms=0"},
	}}}}
	host, err := plugin.NewHost(env, secret.Env{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = host.Close(context.Background()) })

	var wg sync.WaitGroup
	for trialIdx := 0; trialIdx < 2; trialIdx++ {
		trial := pluginTrial(t, host, nil)
		trial.Index = trialIdx
		tg := mustTarget(t, trial)
		for r := 0; r < 3; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				key := fmt.Sprintf("booker#%d", r)
				sink := newSink()
				s := newSession(sink)
				s.Key, s.Replica = key, r
				s.Input = map[string]any{"delayMs": 20 * (3 - r)} // finish in reverse order
				out, err := tg.RunSession(context.Background(), s)
				if err != nil {
					t.Errorf("trial %d %s: %v", trialIdx, key, err)
					return
				}
				got := sink.all()
				if out.Status != model.SessionCompleted || len(got) != 3 || string(out.Output) != fmt.Sprintf(`{"who":%q}`, key) {
					t.Errorf("trial %d %s: out=%+v claims=%+v", trialIdx, key, out, got)
					return
				}
				for i, c := range got {
					if c.Summary != fmt.Sprintf("%s claim %d", key, i) {
						t.Errorf("trial %d %s: claim %d = %q", trialIdx, key, i, c.Summary)
					}
				}
			}()
		}
	}
	wg.Wait()

	// A deadline cancels the plugin request and reports a timeout.
	trial := pluginTrial(t, host, nil)
	tg := mustTarget(t, trial)
	s := newSession(newSink())
	s.Input = map[string]any{"mode": "sleep"}
	s.Deadline = time.Now().Add(300 * time.Millisecond)
	out, err := tg.RunSession(context.Background(), s)
	if err != nil || out.Status != model.SessionTimeout {
		t.Fatalf("out=%+v err=%v", out, err)
	}
}
