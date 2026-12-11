package plugin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

func helperDef(name string, env map[string]string) spec.PluginDef {
	// The race runtime sleeps for a second at process exit by default, which
	// would make every orderly plugin shutdown take that long.
	e := map[string]string{"CRUCIBLE_HELPER": "plugin", "GORACE": "atexit_sleep_ms=0"}
	for k, v := range env {
		e[k] = v
	}
	return spec.PluginDef{
		Name:         name,
		Command:      []string{os.Args[0], "-test.run=^TestHelperProcess$", "--"},
		Env:          e,
		StartTimeout: "15s",
	}
}

func newTestHost(t *testing.T, vars map[string]string, defs ...spec.PluginDef) core.PluginHost {
	t.Helper()
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Plugins: defs, Vars: vars}}
	h, err := NewHost(env, secret.Env{Lookup: func(n string) (string, bool) {
		if n == "CRUCIBLE_TEST_TOKEN" {
			return "s3cret-token", true
		}
		return "", false
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = h.Close(ctx)
	})
	return h
}

type probeResult struct {
	Rows []map[string]any `json:"rows"`
}

func probe(ctx context.Context, h core.PluginHost, plugin string, cfg map[string]any) (probeResult, error) {
	var out probeResult
	err := h.Call(ctx, plugin, MethodProbeSnapshot, map[string]any{"probe": "p", "phase": "before", "config": cfg}, &out)
	return out, err
}

func bg(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func wantKind(t *testing.T, err error, want errs.Kind) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected an error of kind %s, got nil", want)
	}
	if got := errs.KindOf(err); got != want {
		t.Fatalf("error kind = %s, want %s: %v", got, want, err)
	}
}

func pidGone(pid int) bool {
	for i := 0; i < 200; i++ {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func TestHandshakeAndEcho(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	res, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo", "x": "y"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 1 || res.Rows[0]["x"] != "y" {
		t.Fatalf("rows = %v", res.Rows)
	}
}

func TestUndeclaredPluginAndMissingCapability(t *testing.T) {
	h := newTestHost(t, nil, helperDef("probe-only", map[string]string{"HELPER_CAPS": "probe"}))
	_, err := probe(bg(t), h, "nope", nil)
	wantKind(t, err, errs.KindConfig)
	if !strings.Contains(err.Error(), "not declared") || !strings.Contains(errs.HintOf(err), "probe-only") {
		t.Fatalf("error should name the declared plugins: %v / %q", err, errs.HintOf(err))
	}
	err = h.Call(bg(t), "probe-only", MethodTargetPrepare, map[string]any{}, nil)
	wantKind(t, err, errs.KindConfig)
	if !strings.Contains(err.Error(), `"target" capability`) {
		t.Fatalf("unexpected message: %v", err)
	}
}

func TestConcurrentCallsAreMultiplexed(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	// Warm up so that process start time is not part of the measurement.
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatal(err)
	}
	const n = 24
	var wg sync.WaitGroup
	errc := make(chan error, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Reverse order of durations: later requests finish first, so a
			// client that matched responses by arrival order would swap them.
			ms := 400 - i*10
			res, err := probe(bg(t), h, "p1", map[string]any{"mode": "sleep", "ms": ms})
			if err != nil {
				errc <- err
				return
			}
			if got := res.Rows[0]["ms"]; got != float64(ms) {
				errc <- fmt.Errorf("call %d received the response of another call: ms=%v want %d", i, got, ms)
			}
		}()
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Error(err)
	}
	// Serial execution would take more than 5 seconds.
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("calls were not concurrent: %v", el)
	}
}

func TestNotificationsDispatchedInOrderBeforeResponse(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	var mu sync.Mutex
	var got []string
	h.Notify("p1", NotifySessionClaim, func(params []byte) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(params))
	})
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "claims", "n": 100, "session": "s#0"}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 100 {
		t.Fatalf("handler saw %d notifications by the time Call returned, want 100", len(got))
	}
	for i, p := range got {
		if !strings.Contains(p, fmt.Sprintf(`"claim %d"`, i)) || !strings.Contains(p, `"s#0"`) {
			t.Fatalf("notification %d out of order or wrong: %s", i, p)
		}
	}
}

func TestNotifyReplaceAndRemove(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	var a, b int
	h.Notify("p1", NotifySessionClaim, func([]byte) { a++ })
	h.Notify("p1", NotifySessionClaim, func([]byte) { b++ })
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "claims", "n": 3}); err != nil {
		t.Fatal(err)
	}
	if a != 0 || b != 3 {
		t.Fatalf("a=%d b=%d; the second handler must replace the first", a, b)
	}
	h.Notify("p1", NotifySessionClaim, nil)
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "claims", "n": 3}); err != nil {
		t.Fatal(err)
	}
	if b != 3 {
		t.Fatalf("removed handler still invoked: b=%d", b)
	}
}

func TestPanickingHandlerDoesNotKillTheHost(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	h.Notify("p1", NotifySessionClaim, func([]byte) { panic("handler bug") })
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "claims", "n": 2}); err != nil {
		t.Fatalf("call failed after handler panic: %v", err)
	}
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatal(err)
	}
}

func TestCancellationSendsCancelRequest(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	ctx, cancel := context.WithCancel(bg(t))
	done := make(chan error, 1)
	go func() {
		_, err := probe(ctx, h, "p1", map[string]any{"mode": "wait-cancel"})
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)
	start := time.Now()
	cancel()
	select {
	case err := <-done:
		wantKind(t, err, errs.KindCancelled)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error does not wrap context.Canceled: %v", err)
		}
		if el := time.Since(start); el > 2*time.Second {
			t.Fatalf("cancellation took %v", el)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Call did not return after cancel")
	}
	// The plugin must have been told.
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := probe(bg(t), h, "p1", map[string]any{"mode": "cancelled-ids"})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Rows) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("plugin never received $/cancelRequest, saw %v", res.Rows)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestDeadlineMapsToTimeout(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(bg(t), 150*time.Millisecond)
	defer cancel()
	_, err := probe(ctx, h, "p1", map[string]any{"mode": "wait-cancel"})
	wantKind(t, err, errs.KindTimeout)
	// The connection stays usable after a cancelled call.
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatalf("host unusable after a timed-out call: %v", err)
	}
}

func TestCrashFailsInFlightAndLaterCallsAndIsNotRestarted(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "helper.log")
	h := newTestHost(t, nil, helperDef("p1", map[string]string{"HELPER_LOG": logPath}))
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatal(err)
	}
	inflight := make(chan error, 1)
	go func() {
		_, err := probe(bg(t), h, "p1", map[string]any{"mode": "wait-cancel"})
		inflight <- err
	}()
	time.Sleep(200 * time.Millisecond)
	_, crashErr := probe(bg(t), h, "p1", map[string]any{"mode": "crash"})
	wantKind(t, crashErr, errs.KindTarget)
	for _, want := range []string{"exit status 3", "boom: about to crash"} {
		if !strings.Contains(crashErr.Error(), want) {
			t.Fatalf("crash error lacks %q: %v", want, crashErr)
		}
	}
	select {
	case err := <-inflight:
		wantKind(t, err, errs.KindTarget)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight call was not failed by the crash")
	}
	_, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"})
	wantKind(t, err, errs.KindTarget)
	b, _ := os.ReadFile(logPath)
	if n := strings.Count(string(b), "start pid="); n != 1 {
		t.Fatalf("plugin was started %d times; a crashed plugin must not be restarted", n)
	}
}

func TestErrorCodeMapping(t *testing.T) {
	h := newTestHost(t, nil, helperDef("p1", nil))
	cases := []struct {
		code   int
		method string
		want   errs.Kind
	}{
		{CodeCancelled, MethodProbeSnapshot, errs.KindCancelled},
		{CodeMethodNotFound, MethodProbeSnapshot, errs.KindConfig},
		{CodeInvalidParams, MethodProbeSnapshot, errs.KindInvalidSpec},
		{CodeParseError, MethodProbeSnapshot, errs.KindInternal},
		{CodeInvalidRequest, MethodProbeSnapshot, errs.KindInternal},
		{CodeInternalError, MethodProbeSnapshot, errs.KindProbe},
		{-32000, MethodProbeSnapshot, errs.KindProbe},
		{-32099, MethodStepRun, errs.KindProbe},
		{-32001, MethodTargetRunSession, errs.KindTarget},
		{CodeInternalError, MethodExtract, errs.KindTarget},
		{12345, MethodTargetPrepare, errs.KindTarget},
	}
	for _, c := range cases {
		t.Run(strconv.Itoa(c.code)+"/"+c.method, func(t *testing.T) {
			err := h.Call(bg(t), "p1", c.method, map[string]any{"config": map[string]any{"mode": "error", "code": c.code, "data": map[string]any{"why": "test"}}}, nil)
			wantKind(t, err, c.want)
			var rpc *RPCError
			if !errors.As(err, &rpc) || rpc.Code != c.code || rpc.Message != "plugin said no" {
				t.Fatalf("RPCError not preserved: %v", err)
			}
			if !strings.Contains(string(rpc.Data), "why") {
				t.Fatalf("error data lost: %s", rpc.Data)
			}
			if !strings.Contains(err.Error(), "plugin said no") {
				t.Fatalf("message lost: %v", err)
			}
		})
	}
}

func TestStartFailures(t *testing.T) {
	t.Run("missing executable", func(t *testing.T) {
		h := newTestHost(t, nil, spec.PluginDef{Name: "ghost", Command: []string{"/nonexistent/crucible-plugin"}})
		_, err := probe(bg(t), h, "ghost", nil)
		wantKind(t, err, errs.KindUnavailable)
		// The failure is final and is reported identically afterwards.
		_, err2 := probe(bg(t), h, "ghost", nil)
		wantKind(t, err2, errs.KindUnavailable)
	})
	t.Run("handshake timeout", func(t *testing.T) {
		def := helperDef("slow", map[string]string{"HELPER_NOINIT": "1"})
		def.StartTimeout = "300ms"
		h := newTestHost(t, nil, def)
		start := time.Now()
		_, err := probe(bg(t), h, "slow", nil)
		wantKind(t, err, errs.KindUnavailable)
		if !strings.Contains(err.Error(), "no initialize result within 300ms") {
			t.Fatalf("unexpected message: %v", err)
		}
		if el := time.Since(start); el > 5*time.Second {
			t.Fatalf("start timeout not honoured: %v", el)
		}
	})
	t.Run("protocol mismatch", func(t *testing.T) {
		h := newTestHost(t, nil, helperDef("v2", map[string]string{"HELPER_PROTOCOL": "2"}))
		_, err := probe(bg(t), h, "v2", nil)
		wantKind(t, err, errs.KindUnavailable)
		if !strings.Contains(err.Error(), `speaks protocol "2"`) {
			t.Fatalf("unexpected message: %v", err)
		}
	})
}

func TestCloseSendsShutdownThenExit(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "helper.log")
	h := newTestHost(t, nil, helperDef("p1", map[string]string{"HELPER_LOG": logPath}))
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(logPath)
	var pid int
	fmt.Sscanf(strings.SplitN(string(b), "\n", 2)[0], "start pid=%d", &pid)
	if pid == 0 {
		t.Fatalf("could not read plugin pid from %q", b)
	}
	if err := h.Close(bg(t)); err != nil {
		t.Fatalf("Close: %v", err)
	}
	b, _ = os.ReadFile(logPath)
	lines := strings.Fields(strings.ReplaceAll(string(b), "start pid="+strconv.Itoa(pid), "start"))
	if len(lines) < 3 || lines[1] != "shutdown" || lines[2] != "exit" {
		t.Fatalf("lifecycle log = %q, want start, shutdown, exit", lines)
	}
	if !pidGone(pid) {
		t.Fatal("plugin process still running after Close")
	}
	_, err := probe(bg(t), h, "p1", nil)
	wantKind(t, err, errs.KindCancelled)
	if err := h.Close(bg(t)); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestCloseKillsPluginThatIgnoresExit(t *testing.T) {
	old := exitGrace
	exitGrace = 300 * time.Millisecond
	t.Cleanup(func() { exitGrace = old })
	logPath := filepath.Join(t.TempDir(), "helper.log")
	h := newTestHost(t, nil, helperDef("p1", map[string]string{"HELPER_LOG": logPath, "HELPER_IGNORE_EXIT": "1"}))
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "echo"}); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(logPath)
	var pid int
	fmt.Sscanf(strings.SplitN(string(b), "\n", 2)[0], "start pid=%d", &pid)
	err := h.Close(bg(t))
	wantKind(t, err, errs.KindTarget)
	if !strings.Contains(err.Error(), "was killed") {
		t.Fatalf("unexpected Close error: %v", err)
	}
	if !pidGone(pid) {
		t.Fatal("stubborn plugin survived Close")
	}
}

func TestEnvironmentIsExplicit(t *testing.T) {
	t.Setenv("CRUCIBLE_TEST_LEAK", "must-not-be-visible")
	t.Setenv("CRUCIBLE_TEST_INHERITED", "visible")
	def := helperDef("p1", map[string]string{
		"API_TOKEN": "${env:CRUCIBLE_TEST_TOKEN}",
		"REGION":    "${environment.region}",
	})
	def.InheritEnv = []string{"CRUCIBLE_TEST_INHERITED", "CRUCIBLE_TEST_ABSENT"}
	h := newTestHost(t, map[string]string{"region": "eu-test"}, def)
	res, err := probe(bg(t), h, "p1", map[string]any{"mode": "env"})
	if err != nil {
		t.Fatal(err)
	}
	env := res.Rows[0]
	want := map[string]any{
		"CRUCIBLE_HELPER":         "plugin",
		"GORACE":                  "atexit_sleep_ms=0",
		"CRUCIBLE_TEST_INHERITED": "visible",
		"API_TOKEN":               "s3cret-token",
		"REGION":                  "eu-test",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("env[%s] = %v, want %v", k, env[k], v)
		}
	}
	for k := range env {
		if _, ok := want[k]; !ok {
			t.Errorf("unexpected variable %s=%v leaked into the plugin environment", k, env[k])
		}
	}
}

func TestMissingSecretIsAConfigurationError(t *testing.T) {
	def := helperDef("p1", map[string]string{"API_TOKEN": "${env:CRUCIBLE_TEST_NOT_SET}"})
	h := newTestHost(t, nil, def)
	_, err := probe(bg(t), h, "p1", nil)
	wantKind(t, err, errs.KindConfig)
	if !strings.Contains(err.Error(), "CRUCIBLE_TEST_NOT_SET") {
		t.Fatalf("error must name the variable: %v", err)
	}
}

func TestProtocolViolationsKillThePlugin(t *testing.T) {
	t.Run("non-JSON output", func(t *testing.T) {
		h := newTestHost(t, nil, helperDef("p1", nil))
		_, err := probe(bg(t), h, "p1", map[string]any{"mode": "garbage"})
		wantKind(t, err, errs.KindTarget)
		if !strings.Contains(err.Error(), "not a JSON object") {
			t.Fatalf("unexpected message: %v", err)
		}
	})
	t.Run("line over the limit", func(t *testing.T) {
		old := maxLine
		maxLine = 1 << 20
		t.Cleanup(func() { maxLine = old })
		h := newTestHost(t, nil, helperDef("p1", nil))
		var res map[string]any
		// Just under the limit is accepted.
		if err := h.Call(bg(t), "p1", MethodProbeSnapshot, map[string]any{"config": map[string]any{"mode": "bigline", "bytes": 900 << 10}}, &res); err != nil {
			t.Fatalf("a line below the limit must be accepted: %v", err)
		}
		err := h.Call(bg(t), "p1", MethodProbeSnapshot, map[string]any{"config": map[string]any{"mode": "bigline", "bytes": 2 << 20}}, &res)
		wantKind(t, err, errs.KindTarget)
		if !strings.Contains(err.Error(), "exceeds the 1 MiB limit") {
			t.Fatalf("unexpected message: %v", err)
		}
	})
	t.Run("response without result or error", func(t *testing.T) {
		h := newTestHost(t, nil, helperDef("p1", nil))
		_, err := probe(bg(t), h, "p1", map[string]any{"mode": "noresult"})
		wantKind(t, err, errs.KindProbe)
		if !strings.Contains(err.Error(), "neither result nor error") {
			t.Fatalf("unexpected message: %v", err)
		}
	})
}

func TestPluginRequestsAreAnsweredMethodNotFound(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "helper.log")
	h := newTestHost(t, nil, helperDef("p1", map[string]string{"HELPER_LOG": logPath}))
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "call-host"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		b, _ := os.ReadFile(logPath)
		if strings.Contains(string(b), `reply {"error":{"code":-32601`) || strings.Contains(string(b), `"code":-32601`) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("plugin never received a -32601 answer; log: %s", b)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

type recordingHandler struct {
	mu   sync.Mutex
	recs []slog.Record
}

func (r *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (r *recordingHandler) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recs = append(r.recs, rec.Clone())
	return nil
}
func (r *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *recordingHandler) WithGroup(string) slog.Handler      { return r }

func (r *recordingHandler) find(msg, line string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.recs {
		if rec.Message == msg {
			found := line == ""
			rec.Attrs(func(a slog.Attr) bool {
				if a.Value.String() == line {
					found = true
				}
				return true
			})
			if found {
				return true
			}
		}
	}
	return false
}

func TestStderrAndLogNotificationsGoToSlog(t *testing.T) {
	rec := &recordingHandler{}
	old := slog.Default()
	slog.SetDefault(slog.New(rec))
	t.Cleanup(func() { slog.SetDefault(old) })
	h := newTestHost(t, nil, helperDef("p1", nil))
	if _, err := probe(bg(t), h, "p1", map[string]any{"mode": "log"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !(rec.find("helper says hello", "") && rec.find("plugin stderr", "helper stderr line")) {
		if time.Now().After(deadline) {
			var sb bytes.Buffer
			rec.mu.Lock()
			for _, r := range rec.recs {
				sb.WriteString(r.Message + "\n")
			}
			rec.mu.Unlock()
			t.Fatalf("log records missing; saw:\n%s", sb.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestNewHostValidation(t *testing.T) {
	if _, err := NewHost(nil, nil); err == nil {
		t.Fatal("nil environment accepted")
	}
	env := &spec.Environment{Spec: spec.EnvironmentSpec{Plugins: []spec.PluginDef{{Name: "a", Command: []string{"x"}}, {Name: "a", Command: []string{"y"}}}}}
	_, err := NewHost(env, nil)
	wantKind(t, err, errs.KindInvalidSpec)
	env = &spec.Environment{Spec: spec.EnvironmentSpec{Plugins: []spec.PluginDef{{Name: "a"}}}}
	_, err = NewHost(env, nil)
	wantKind(t, err, errs.KindInvalidSpec)
	// An environment without plugins yields a usable host that reports the
	// configuration problem on first use.
	h, err := NewHost(&spec.Environment{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	wantKind(t, h.Call(context.Background(), "x", MethodProbeSnapshot, nil, nil), errs.KindConfig)
}

func TestTrialOf(t *testing.T) {
	tr := TrialOf(&core.TrialEnv{Run: "20261210T161900Z-7f3a9c21", Index: 2, Attempt: 1, Seed: 255, Mode: "live",
		Scenario: &spec.Scenario{Metadata: spec.Metadata{Name: "booking"}},
		Vars:     map[string]map[string]string{"trial": {"uid": "abc"}}})
	if tr.Scenario != "booking" || tr.Seed != "0x00000000000000ff" || tr.Vars["trial"]["uid"] != "abc" || tr.Index != 2 {
		t.Fatalf("%+v", tr)
	}
}

// An environment variable is substituted into plugin env as data; a
// secret reference inside its value is refused, because the redactor only
// registers references written directly in plugin env.
func TestPluginEnvDoesNotResolveSecretsCarriedByVariables(t *testing.T) {
	def := helperDef("p1", map[string]string{"API_TOKEN": "${environment.token}"})
	h := newTestHost(t, map[string]string{"token": "${env:CRUCIBLE_TEST_TOKEN}"}, def)
	_, err := probe(bg(t), h, "p1", map[string]any{"mode": "env"})
	wantKind(t, err, errs.KindInvalidSpec)
	if strings.Contains(err.Error(), "s3cret-token") || !strings.Contains(err.Error(), "secret reference") {
		t.Fatalf("error = %v", err)
	}
}
