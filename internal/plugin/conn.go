package plugin

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/target/expand"
	"github.com/crucible-verify/crucible/internal/target/proc"
	"github.com/crucible-verify/crucible/internal/tmpl"
)

// message is any JSON-RPC 2.0 message; which member is set tells requests,
// notifications and responses apart.
type message struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      *json.RawMessage `json:"id,omitempty"`
	Method  string           `json:"method,omitempty"`
	Params  json.RawMessage  `json:"params,omitempty"`
	Result  json.RawMessage  `json:"result,omitempty"`
	Error   *RPCError        `json:"error,omitempty"`
}

type outMsg struct {
	data []byte
	ack  chan error // nil for fire-and-forget
}

// conn is one plugin process and its JSON-RPC session.
type conn struct {
	h    *host
	name string
	def  spec.PluginDef

	ready    chan struct{}
	startErr error
	caps     map[string]bool

	p          *proc.Process
	out        chan outMsg
	nextID     atomic.Int64
	readerDone chan struct{}
	tail       lineTail

	mu      sync.Mutex
	pending map[int64]chan *message
	dead    chan struct{}
	deadErr error
	closing bool
}

func newConn(h *host, def spec.PluginDef) *conn {
	return &conn{
		h:          h,
		name:       def.Name,
		def:        def,
		ready:      make(chan struct{}),
		out:        make(chan outMsg, 64),
		readerDone: make(chan struct{}),
		pending:    map[int64]chan *message{},
		dead:       make(chan struct{}),
	}
}

func (c *conn) waitReady(ctx context.Context) error {
	select {
	case <-c.ready:
		return c.startErr
	case <-ctx.Done():
		return errs.Wrap(errs.KindUnavailable, "plugin.start", ctx.Err(), fmt.Sprintf("waiting for plugin %q to start", c.name))
	}
}

// start spawns the process and performs the initialize handshake within the
// plugin's start timeout. The outcome is final: a plugin that failed to
// start is not retried.
func (c *conn) start() {
	defer close(c.ready)
	timeout := c.def.StartTimeout.Or(spec.DefaultPluginStart.Std())
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := c.spawn(ctx); err != nil {
		c.startErr = err
		c.fail(err)
		return
	}
	var res InitializeResult
	err := c.call(ctx, MethodInitialize, InitializeParams{
		Protocol: ProtocolVersion,
		Crucible: c.h.version,
		Plugin:   c.name,
		Config:   map[string]any{},
	}, &res)
	if err != nil {
		var werr error
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			werr = startErr(c, "no initialize result within %s", timeout).
				WithHint("increase startTimeout of the plugin or check that it answers initialize on stdout")
		default:
			werr = &errs.Error{Kind: errs.KindUnavailable, Op: "plugin.start", Subject: c.name, Msg: "initialize failed", Err: err}
		}
		c.startErr = werr
		c.fail(werr)
		return
	}
	if res.Protocol != ProtocolVersion {
		werr := startErr(c, "plugin speaks protocol %q, this host speaks %q", res.Protocol, ProtocolVersion).
			WithHint("upgrade the plugin or its SDK")
		c.startErr = werr
		c.fail(werr)
		return
	}
	c.caps = map[string]bool{}
	for _, cp := range res.Capabilities {
		c.caps[cp] = true
	}
}

func (c *conn) spawn(ctx context.Context) error {
	vars := tmpl.Vars{"environment": c.h.env.Spec.Vars}
	if vars["environment"] == nil {
		vars["environment"] = map[string]string{}
	}
	// One pass: secrets written here are resolved (the redactor registers
	// them); an environment variable's value is substituted as data.
	senv, err := expand.CredentialMap(ctx, c.h.secrets, c.def.Env, vars)
	if err != nil {
		var e *errs.Error
		if errors.As(err, &e) && e.Kind == errs.KindInvalidSpec {
			c2 := *e
			c2.Op, c2.Subject, c2.Msg = "plugin.start", c.name, "invalid plugin env: "+c2.Msg
			if c2.Hint == "" {
				c2.Hint = "plugin env values may reference ${environment.NAME} and secrets only"
			}
			return &c2
		}
		return err
	}
	env, err := proc.BuildEnv(lookupEnv, c.def.InheritEnv, senv)
	if err != nil {
		return &errs.Error{Kind: errs.KindInvalidSpec, Op: "plugin.start", Subject: c.name, Msg: "invalid plugin environment", Err: err}
	}
	p, err := proc.Start(proc.Spec{Path: c.def.Command[0], Args: c.def.Command[1:], Dir: c.def.Dir, Env: env})
	if err != nil {
		return (&errs.Error{Kind: errs.KindUnavailable, Op: "plugin.start", Subject: c.name, Msg: "cannot start plugin process", Err: err,
			Hint: "check command and dir of the plugin in the environment file; the executable is looked up on Crucible's PATH"})
	}
	c.p = p
	go c.readLoop()
	go c.writeLoop()
	go c.stderrLoop()
	go c.reapLoop()
	return nil
}

// reapLoop reaps the leader and its group, and makes sure the pipes close
// even when a descendant that left the group keeps them open.
func (c *conn) reapLoop() {
	<-c.p.Done()
	c.p.Reap()
	select {
	case <-c.readerDone:
	case <-time.After(2 * time.Second):
		_ = c.p.Stdout.Close()
	}
}

func (c *conn) readLoop() {
	defer close(c.readerDone)
	sc := bufio.NewScanner(c.p.Stdout)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine+2)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		if line[0] != '{' {
			c.fail(c.protocolErr("stdout line is not a JSON object: %s", clip(string(line), 200)))
			return
		}
		var m message
		if err := json.Unmarshal(line, &m); err != nil {
			c.fail(c.protocolErr("invalid JSON-RPC message (%v): %s", err, clip(string(line), 200)))
			return
		}
		if !c.dispatch(&m) {
			return
		}
	}
	if errors.Is(sc.Err(), bufio.ErrTooLong) {
		c.fail(c.protocolErr("message line exceeds the %d MiB limit", maxLine>>20))
		return
	}
	c.ended()
}

// ended runs when stdout reaches EOF or fails: the process exited or closed
// its stdout. It waits briefly for the exit status to report it precisely.
func (c *conn) ended() {
	c.mu.Lock()
	closing := c.closing
	c.mu.Unlock()
	select {
	case <-c.p.Done():
	case <-time.After(2 * time.Second):
		c.p.Kill()
	}
	if closing {
		c.fail(errHostClosed)
		return
	}
	ex, _ := c.p.Exit()
	msg := fmt.Sprintf("plugin %q exited unexpectedly (%s)", c.name, ex)
	if t := c.tail.String(); t != "" {
		msg += "; last stderr output: " + t
	}
	c.fail(errs.New(errs.KindTarget, "plugin.exit", msg).WithSubject(c.name).
		WithHint("a crashed plugin is not restarted; fix the plugin and rerun"))
}

func (c *conn) protocolErr(format string, args ...any) error {
	msg := fmt.Sprintf("plugin %q violated the protocol: "+format, append([]any{c.name}, args...)...)
	if t := c.tail.String(); t != "" {
		msg += "; last stderr output: " + t
	}
	return errs.New(errs.KindTarget, "plugin.protocol", msg).WithSubject(c.name)
}

// fail marks the connection dead (once), kills the process group and
// releases every waiter.
func (c *conn) fail(err error) {
	c.mu.Lock()
	if c.deadErr != nil {
		c.mu.Unlock()
		return
	}
	c.deadErr = err
	close(c.dead)
	c.mu.Unlock()
	if c.p != nil {
		_ = c.p.Signal(proc.SigKill)
	}
}

func (c *conn) isDead() bool {
	select {
	case <-c.dead:
		return true
	default:
		return false
	}
}

func (c *conn) deadError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.deadErr == nil {
		return errHostClosed
	}
	return c.deadErr
}

func (c *conn) writeLoop() {
	for {
		select {
		case m := <-c.out:
			_, err := c.p.Stdin.Write(append(m.data, '\n'))
			if err != nil {
				if c.isDead() {
					err = c.deadError()
				} else {
					err = errs.New(errs.KindTarget, "plugin.write", fmt.Sprintf("cannot write to plugin %q: %v", c.name, err)).WithSubject(c.name)
					c.fail(err)
				}
			}
			if m.ack != nil {
				m.ack <- err
			}
		case <-c.dead:
			return
		}
	}
}

func (c *conn) stderrLoop() {
	br := bufio.NewReaderSize(c.p.Stderr, 64<<10)
	for {
		line, err := readLineCapped(br, 8<<10)
		if line != "" {
			c.tail.add(line)
			slog.Info("plugin stderr", "plugin", c.name, "line", line)
		}
		if err != nil {
			return
		}
	}
}

// readLineCapped reads one line, keeping at most max bytes of it and
// discarding the rest, so that an unbounded stderr line cannot exhaust memory.
func readLineCapped(br *bufio.Reader, max int) (string, error) {
	var sb strings.Builder
	for {
		chunk, isPrefix, err := br.ReadLine()
		if room := max - sb.Len(); room > 0 {
			if len(chunk) > room {
				chunk = chunk[:room]
			}
			sb.Write(chunk)
		}
		if err != nil {
			return sb.String(), err
		}
		if !isPrefix {
			return sb.String(), nil
		}
	}
}

// dispatch handles one parsed message; it returns false when the read loop
// must stop.
func (c *conn) dispatch(m *message) bool {
	switch {
	case m.Method != "" && m.ID == nil:
		c.notification(m)
	case m.Method != "":
		// The host implements no methods that a plugin may call.
		c.reply(m.ID, nil, &RPCError{Code: CodeMethodNotFound, Message: "host does not implement " + m.Method})
	case m.ID != nil:
		var id int64
		if err := json.Unmarshal(*m.ID, &id); err != nil {
			slog.Warn("plugin answered with an unknown id", "plugin", c.name, "id", string(*m.ID))
			return true
		}
		c.mu.Lock()
		ch, ok := c.pending[id]
		delete(c.pending, id)
		c.mu.Unlock()
		if !ok {
			// A response to a request that was cancelled or timed out.
			slog.Debug("discarding late plugin response", "plugin", c.name, "id", id)
			return true
		}
		ch <- m
	case m.Error != nil:
		slog.Warn("plugin reported an error without a request id", "plugin", c.name, "code", m.Error.Code, "message", m.Error.Message)
	default:
		c.fail(c.protocolErr("message has neither method, id nor error"))
		return false
	}
	return true
}

func (c *conn) notification(m *message) {
	if m.Method == NotifyLog {
		logRecord(c.name, m.Params)
	}
	h := c.h.handler(c.name, m.Method)
	if h == nil {
		if m.Method != NotifyLog {
			slog.Debug("ignoring plugin notification without a handler", "plugin", c.name, "method", m.Method)
		}
		return
	}
	defer func() {
		if r := recover(); r != nil {
			slog.Error("plugin notification handler panicked", "plugin", c.name, "method", m.Method, "panic", fmt.Sprint(r))
		}
	}()
	h([]byte(m.Params))
}

func (c *conn) reply(id *json.RawMessage, result any, rerr *RPCError) {
	resp := map[string]any{"jsonrpc": "2.0", "id": id}
	if rerr != nil {
		resp["error"] = rerr
	} else {
		resp["result"] = result
	}
	data, err := json.Marshal(resp)
	if err != nil {
		return
	}
	select {
	case c.out <- outMsg{data: data}:
	case <-c.dead:
	}
}

// call sends a request and waits for its response.
func (c *conn) call(ctx context.Context, method string, params any, out any) error {
	id := c.nextID.Add(1)
	req := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		req["params"] = params
	}
	data, err := json.Marshal(req)
	if err != nil {
		return errs.Wrap(errs.KindInternal, "plugin.call", err, fmt.Sprintf("cannot encode %s params for plugin %q", method, c.name))
	}
	ch := make(chan *message, 1)
	c.mu.Lock()
	if c.deadErr != nil {
		err := c.deadErr
		c.mu.Unlock()
		return err
	}
	c.pending[id] = ch
	c.mu.Unlock()

	forget := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}
	select {
	case c.out <- outMsg{data: data}:
	case <-c.dead:
		forget()
		return c.deadError()
	case <-ctx.Done():
		forget()
		return c.ctxErr(method, ctx.Err())
	}

	select {
	case m := <-ch:
		return c.finish(method, m, out)
	case <-c.dead:
		select {
		case m := <-ch:
			return c.finish(method, m, out)
		default:
		}
		forget()
		return c.deadError()
	case <-ctx.Done():
		forget()
		select {
		case m := <-ch:
			// The response won the race; its side effects happened, so
			// report them rather than a cancellation.
			return c.finish(method, m, out)
		default:
		}
		c.sendCancel(id)
		return c.ctxErr(method, ctx.Err())
	}
}

func (c *conn) ctxErr(method string, err error) error {
	return errs.Wrap(methodKind(method), "plugin.call", err, fmt.Sprintf("%s on plugin %q", method, c.name))
}

// sendCancel notifies the plugin that the request id is no longer wanted.
// It never blocks the caller for long: a plugin that stopped reading its
// stdin must not turn a cancelled call into a hang.
func (c *conn) sendCancel(id int64) {
	data, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": MethodCancelRequest, "params": map[string]any{"id": id}})
	if err != nil {
		return
	}
	t := time.NewTimer(time.Second)
	defer t.Stop()
	select {
	case c.out <- outMsg{data: data}:
	case <-c.dead:
	case <-t.C:
	}
}

// notify writes a notification and waits until it has been written.
func (c *conn) notify(ctx context.Context, method string, params any) error {
	req := map[string]any{"jsonrpc": "2.0", "method": method}
	if params != nil {
		req["params"] = params
	}
	data, err := json.Marshal(req)
	if err != nil {
		return err
	}
	ack := make(chan error, 1)
	select {
	case c.out <- outMsg{data: data, ack: ack}:
	case <-c.dead:
		return c.deadError()
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ack:
		return err
	case <-c.dead:
		return c.deadError()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *conn) finish(method string, m *message, out any) error {
	if m.Error != nil {
		return rpcToErr(c.name, method, m.Error)
	}
	if m.Result == nil {
		return errs.New(methodKind(method), "plugin.call",
			fmt.Sprintf("plugin %q answered %s with neither result nor error", c.name, method)).WithSubject(c.name)
	}
	if out == nil || string(m.Result) == "null" {
		return nil
	}
	if err := json.Unmarshal(m.Result, out); err != nil {
		return &errs.Error{Kind: methodKind(method), Op: "plugin.call", Subject: c.name,
			Msg: fmt.Sprintf("plugin %q returned a malformed %s result", c.name, method), Err: err}
	}
	return nil
}

// shutdown performs the orderly close of one plugin (see host.Close).
func (c *conn) shutdown(ctx context.Context) error {
	select {
	case <-c.ready:
	case <-ctx.Done():
		return errs.Wrap(errs.KindTarget, "plugin.close", ctx.Err(), fmt.Sprintf("plugin %q was still starting when the host closed", c.name))
	}
	if c.startErr != nil || c.p == nil {
		return nil
	}
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()

	var killed bool
	if !c.isDead() {
		sctx, cancel := context.WithTimeout(ctx, shutdownWait)
		err := c.call(sctx, MethodShutdown, nil, nil)
		cancel()
		if err != nil && !c.isDead() {
			slog.Warn("plugin did not acknowledge shutdown", "plugin", c.name, "error", err)
		}
		nctx, ncancel := context.WithTimeout(ctx, time.Second)
		_ = c.notify(nctx, MethodExit, nil)
		ncancel()
		// EOF on stdin is the fallback exit signal for plugins that read
		// until the stream ends.
		c.p.CloseStdin()
		t := time.NewTimer(exitGrace)
		select {
		case <-c.p.Done():
		case <-t.C:
			killed = true
		case <-ctx.Done():
			killed = true
		}
		t.Stop()
	}
	if killed {
		c.p.Kill()
	}
	c.p.Reap()
	select {
	case <-c.readerDone:
	case <-time.After(3 * time.Second):
		_ = c.p.Stdout.Close()
	}
	c.p.Close()
	c.fail(errHostClosed)
	if killed {
		return errs.Newf(errs.KindTarget, "plugin.close", "plugin %q did not exit within %s of the exit notification and was killed", c.name, exitGrace).WithSubject(c.name)
	}
	return nil
}

// lineTail keeps the last few stderr lines for crash diagnostics.
type lineTail struct {
	mu    sync.Mutex
	lines []string
}

func (t *lineTail) add(l string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lines = append(t.lines, l)
	if len(t.lines) > 20 {
		t.lines = t.lines[len(t.lines)-20:]
	}
}

func (t *lineTail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.lines) == 0 {
		return ""
	}
	s := strings.Join(t.lines, " | ")
	if len(s) > 1024 {
		s = "..." + s[len(s)-1024:]
	}
	return s
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func decodeLoose(b []byte, v any) error {
	if len(bytes.TrimSpace(b)) == 0 {
		return errors.New("empty params")
	}
	return json.Unmarshal(b, v)
}
