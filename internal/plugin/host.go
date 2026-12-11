package plugin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

// Tunables that tests shorten. The defaults are the documented behaviour.
var (
	// shutdownWait bounds the shutdown request.
	shutdownWait = 5 * time.Second
	// exitGrace is how long a plugin gets to exit after the exit
	// notification before its process group is killed.
	exitGrace = 5 * time.Second
	// maxLine is the longest accepted message line.
	maxLine = 16 << 20
	// lookupEnv resolves inheritEnv names.
	lookupEnv = os.LookupEnv
)

// NewHost builds the plugin host of an environment. It implements
// core.PluginHostFactory. No process is started until a plugin is first
// used. An environment that declares no plugins yields a host whose calls
// fail with a configuration error naming the undeclared plugin.
func NewHost(env *spec.Environment, secrets secret.Provider) (core.PluginHost, error) {
	if env == nil {
		return nil, errs.New(errs.KindInternal, "plugin.host", "environment is nil")
	}
	if secrets == nil {
		secrets = secret.Env{}
	}
	seen := map[string]bool{}
	for i := range env.Spec.Plugins {
		d := &env.Spec.Plugins[i]
		if d.Name == "" || len(d.Command) == 0 || d.Command[0] == "" {
			return nil, errs.Newf(errs.KindInvalidSpec, "plugin.host", "plugin %d must have a name and a command", i)
		}
		if seen[d.Name] {
			return nil, errs.Newf(errs.KindInvalidSpec, "plugin.host", "plugin %q is declared twice", d.Name)
		}
		seen[d.Name] = true
	}
	return &host{
		env:      env,
		secrets:  secrets,
		version:  buildinfo.Get().Version,
		conns:    map[string]*conn{},
		handlers: map[handlerKey]func([]byte){},
	}, nil
}

var _ core.PluginHostFactory = NewHost

type handlerKey struct{ plugin, method string }

type host struct {
	env     *spec.Environment
	secrets secret.Provider
	version string

	mu     sync.Mutex
	conns  map[string]*conn
	closed bool

	hmu      sync.RWMutex
	handlers map[handlerKey]func([]byte)
}

var errHostClosed = errs.New(errs.KindCancelled, "plugin.host", "plugin host is closed")

// Call implements core.PluginHost.
func (h *host) Call(ctx context.Context, plugin, method string, params any, out any) error {
	c, err := h.conn(plugin)
	if err != nil {
		return err
	}
	if err := c.waitReady(ctx); err != nil {
		return err
	}
	if capName := CapabilityFor(method); capName != "" && !c.caps[capName] {
		return errs.Newf(errs.KindConfig, "plugin.call", "plugin %q does not declare the %q capability required by %s (declares: %s)",
			plugin, capName, method, capList(c.caps)).WithSubject(plugin).
			WithHint("use a plugin that implements " + method + ", or fix its initialize result")
	}
	return c.call(ctx, method, params, out)
}

func capList(m map[string]bool) string {
	if len(m) == 0 {
		return "none"
	}
	l := make([]string, 0, len(m))
	for k := range m {
		l = append(l, k)
	}
	sort.Strings(l)
	return strings.Join(l, ", ")
}

// Notify implements core.PluginHost. A nil handler removes the registration.
func (h *host) Notify(plugin, method string, handler func(params []byte)) {
	h.hmu.Lock()
	defer h.hmu.Unlock()
	k := handlerKey{plugin, method}
	if handler == nil {
		delete(h.handlers, k)
		return
	}
	h.handlers[k] = handler
}

func (h *host) handler(plugin, method string) func([]byte) {
	h.hmu.RLock()
	defer h.hmu.RUnlock()
	return h.handlers[handlerKey{plugin, method}]
}

func (h *host) conn(name string) (*conn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, errHostClosed
	}
	if c, ok := h.conns[name]; ok {
		return c, nil
	}
	def, ok := h.env.Plugin(name)
	if !ok {
		declared := make([]string, 0, len(h.env.Spec.Plugins))
		for _, p := range h.env.Spec.Plugins {
			declared = append(declared, p.Name)
		}
		hint := "declare it under spec.plugins in the environment file"
		if len(declared) > 0 {
			hint += " (declared: " + strings.Join(declared, ", ") + ")"
		}
		return nil, errs.Newf(errs.KindConfig, "plugin.call", "plugin %q is not declared in the environment", name).WithSubject(name).WithHint(hint)
	}
	c := newConn(h, *def)
	h.conns[name] = c
	go c.start()
	return c, nil
}

// Close implements core.PluginHost: for every started plugin it sends
// shutdown, then the exit notification, waits up to five seconds for the
// process to exit, and kills its process group if it did not. Close is
// idempotent. The returned error lists plugins that had to be killed.
func (h *host) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	conns := make([]*conn, 0, len(h.conns))
	for _, c := range h.conns {
		conns = append(conns, c)
	}
	h.mu.Unlock()

	errc := make(chan error, len(conns))
	for _, c := range conns {
		go func() { errc <- c.shutdown(ctx) }()
	}
	var errList []error
	for range conns {
		if err := <-errc; err != nil {
			errList = append(errList, err)
		}
	}
	return errors.Join(errList...)
}

// logRecord handles the built-in log notification.
func logRecord(plugin string, params []byte) {
	var p struct {
		Level   string `json:"level"`
		Message string `json:"message"`
	}
	if err := decodeLoose(params, &p); err != nil {
		slog.Warn("plugin sent a malformed log notification", "plugin", plugin, "error", err)
		return
	}
	lvl := slog.LevelInfo
	switch strings.ToLower(p.Level) {
	case "debug", "trace":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error", "fatal", "critical":
		lvl = slog.LevelError
	}
	slog.Log(context.Background(), lvl, p.Message, "plugin", plugin)
}

func startErr(c *conn, format string, args ...any) *errs.Error {
	return errs.Newf(errs.KindUnavailable, "plugin.start", format, args...).WithSubject(c.name)
}

func methodKind(method string) errs.Kind {
	switch CapabilityFor(method) {
	case CapProbe, CapStep:
		return errs.KindProbe
	}
	return errs.KindTarget
}

// rpcToErr maps an error response to a typed error; see the package doc.
func rpcToErr(plugin, method string, e *RPCError) error {
	kind := methodKind(method)
	hint := ""
	switch {
	case e.Code == CodeCancelled:
		kind = errs.KindCancelled
	case e.Code == CodeMethodNotFound:
		kind = errs.KindConfig
		hint = "the plugin does not implement " + method
	case e.Code == CodeInvalidParams:
		kind = errs.KindInvalidSpec
		hint = "the plugin rejected the parameters of " + method + "; check the config block that uses it"
	case e.Code == CodeParseError || e.Code == CodeInvalidRequest:
		kind = errs.KindInternal
	}
	return &errs.Error{
		Kind:    kind,
		Op:      "plugin.call",
		Subject: plugin,
		Msg:     fmt.Sprintf("%s failed", method),
		Hint:    hint,
		Err:     e,
	}
}
