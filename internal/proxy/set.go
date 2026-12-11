// Package proxy implements the interposition plane of a trial: reverse-proxy
// listeners for every declared upstream, the seven-step pipeline of
// internal/interpose (attribute, journal the request, hold, plan, execute,
// deliver and journal the response, release), fault execution with exact
// client-observable semantics over HTTP/1.1 and h2c, and the live forwarder
// that reaches real upstreams.
//
// Guarantees the rest of Crucible relies on:
//
//   - Every proxied exchange is journaled as http.request, then (when a
//     fault fired) fault.applied, then http.response, with strictly
//     increasing sequence numbers. Headers, query strings and bodies pass
//     through the run's Redactor before they are journaled or stored as
//     blobs. Headers injected from the environment (resolved secrets) are
//     added only on the wire to the upstream and never journaled.
//   - http.response records both sides: what the upstream returned
//     (forwarded, status, transport error class, headers, captured body,
//     streaming chunk timings) and what the client observed (delivery,
//     status line, body when it differs). A forwarded request is never
//     cancelled because its client went away: the upstream may commit
//     regardless, so the proxy waits for the upstream (bounded by the
//     upstream timeout) and records what it returned.
//   - Exchange ids are unique within the trial and increase from 1 in
//     arrival order; SessionSeq counts requests per (session, upstream).
//     A request is assigned its ids once its body has been read, so a
//     refused request (413) does not consume a position that replay would
//     then expect.
//   - Scheduler.Done is called exactly once per exchange on every path.
//
// Documented limits: request bodies above proxy.maxBodyBytes are refused
// with 413 (a truncated request could neither be verified nor replayed);
// response bodies are forwarded in full but captured only up to the limit;
// protocol upgrades (WebSocket) and response trailers are not proxied.
package proxy

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/spec"
)

var _ core.ProxyFactory = NewSet

// upstream is the per-trial view of one upstream binding.
type upstream struct {
	name     string
	binding  interpose.UpstreamBinding
	base     *url.URL
	basePath string // escaped, without trailing slash; "" for the root
	timeout  time.Duration
}

type listenerKey struct{ session, upstream string }

// Set is the proxy set of one trial.
type Set struct {
	cfg         interpose.SetConfig
	ops         *spec.OperationMatcher
	maxBody     int64
	attribution spec.Attribution
	ups         map[string]*upstream
	sessions    map[string]bool

	servers []*http.Server
	addrs   map[listenerKey]string // host:port per listener

	// abortCtx is cancelled by Close: it aborts scheduler holds, fault
	// holds and in-flight forwards.
	abortCtx context.Context
	abort    context.CancelFunc

	// arrival serializes id assignment with the http.request append.
	arrival sync.Mutex

	mu       sync.Mutex
	nextID   uint64
	seqs     map[listenerKey]int
	traces   map[string]string
	inflight int
	idle     chan struct{} // closed while inflight == 0
	closed   bool
}

var _ interpose.Set = (*Set)(nil)

// NewSet starts the listeners of one trial. With listener attribution (the
// default) every (session, upstream) pair gets its own ephemeral listener on
// proxy.bind; with header attribution every upstream gets one listener, on
// its fixed listen address when declared.
func NewSet(ctx context.Context, cfg interpose.SetConfig) (interpose.Set, error) {
	const op = "proxy.start"
	if cfg.Journal == nil || cfg.Blobs == nil || cfg.Redactor == nil {
		return nil, errs.New(errs.KindInternal, op, "journal, blob store and redactor are required")
	}
	ops, err := spec.NewOperationMatcher(cfg.Operations)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, op, err, "compile operations")
	}
	s := &Set{
		cfg:         cfg,
		ops:         ops,
		maxBody:     cfg.Proxy.MaxBodyBytes,
		attribution: cfg.Proxy.Attribution,
		ups:         map[string]*upstream{},
		sessions:    map[string]bool{},
		addrs:       map[listenerKey]string{},
		seqs:        map[listenerKey]int{},
		traces:      map[string]string{},
		idle:        make(chan struct{}),
	}
	close(s.idle)
	if s.maxBody <= 0 {
		s.maxBody = spec.DefaultMaxBodyBytes
	}
	if s.attribution == "" {
		s.attribution = spec.AttributionListener
	}
	if s.attribution != spec.AttributionListener && s.attribution != spec.AttributionHeader {
		return nil, errs.Newf(errs.KindInvalidSpec, op, "unknown attribution %q", s.attribution)
	}
	for _, k := range cfg.Sessions {
		s.sessions[k] = true
	}
	for _, b := range cfg.Upstreams {
		if b.Spec == nil || b.Forwarder == nil {
			return nil, errs.New(errs.KindInternal, op, "upstream binding without spec or forwarder")
		}
		base, err := parseUpstreamURL(b.Spec.URL)
		if err != nil {
			return nil, errs.Wrap(errs.KindInvalidSpec, op, err, "invalid URL for upstream "+b.Spec.Name)
		}
		if _, dup := s.ups[b.Spec.Name]; dup {
			return nil, errs.Newf(errs.KindInvalidSpec, op, "upstream %q bound twice", b.Spec.Name)
		}
		s.ups[b.Spec.Name] = &upstream{
			name:     b.Spec.Name,
			binding:  b,
			base:     base,
			basePath: strings.TrimSuffix(base.EscapedPath(), "/"),
			timeout:  b.Spec.Timeout.Or(spec.DefaultUpstreamTimeout.Std()),
		}
	}
	// Detach from the caller's cancellation: the set lives until Close.
	s.abortCtx, s.abort = context.WithCancel(context.WithoutCancel(ctx))

	bind := cfg.Proxy.Bind
	if bind == "" {
		bind = spec.DefaultProxyBind
	}
	start := func(key listenerKey, addr string, h http.Handler) error {
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			return errs.Wrap(errs.KindUnavailable, op, err, fmt.Sprintf("listen on %s for upstream %s", addr, key.upstream))
		}
		protos := new(http.Protocols)
		protos.SetHTTP1(true)
		protos.SetUnencryptedHTTP2(true)
		srv := &http.Server{
			Handler:           h,
			Protocols:         protos,
			ReadHeaderTimeout: 30 * time.Second,
			IdleTimeout:       2 * time.Minute,
			// Failures that matter are journaled; the server's own log
			// would only duplicate them on stderr.
			ErrorLog: log.New(io.Discard, "", 0),
		}
		s.servers = append(s.servers, srv)
		s.addrs[key] = urlHost(ln.Addr())
		go func() { _ = srv.Serve(ln) }()
		return nil
	}
	var startErr error
	if s.attribution == spec.AttributionListener {
		if len(cfg.Sessions) == 0 {
			startErr = errs.New(errs.KindInternal, op, "listener attribution requires the trial's session keys")
		}
	outer:
		for _, sess := range cfg.Sessions {
			for _, b := range cfg.Upstreams {
				up := s.ups[b.Spec.Name]
				key := listenerKey{sess, up.name}
				if err := start(key, net.JoinHostPort(bind, "0"), &handler{s: s, up: up, session: sess, fixed: true}); err != nil {
					startErr = err
					break outer
				}
			}
		}
	} else {
		for _, b := range cfg.Upstreams {
			up := s.ups[b.Spec.Name]
			addr := net.JoinHostPort(bind, "0")
			if b.Spec.Listen != "" {
				addr = b.Spec.Listen
			}
			if err := start(listenerKey{"", up.name}, addr, &handler{s: s, up: up}); err != nil {
				startErr = err
				break
			}
		}
	}
	if startErr != nil {
		s.abort()
		for _, srv := range s.servers {
			_ = srv.Close()
		}
		return nil, startErr
	}
	return s, nil
}

// BaseURL implements interpose.Set.
func (s *Set) BaseURL(session, upstreamName string) (string, error) {
	up, ok := s.ups[upstreamName]
	if !ok {
		return "", errs.Newf(errs.KindNotFound, "proxy.base_url", "upstream %q is not bound in this trial", upstreamName)
	}
	key := listenerKey{"", upstreamName}
	if s.attribution == spec.AttributionListener {
		key.session = session
	}
	addr, ok := s.addrs[key]
	if !ok {
		return "", errs.Newf(errs.KindNotFound, "proxy.base_url", "no listener for session %q and upstream %q", session, upstreamName)
	}
	return "http://" + addr + up.basePath, nil
}

// RegisterTrace implements interpose.Set.
func (s *Set) RegisterTrace(session, traceID string) {
	id := strings.ToLower(strings.TrimSpace(traceID))
	if id == "" {
		return
	}
	s.mu.Lock()
	s.traces[id] = session
	s.mu.Unlock()
}

func (s *Set) traceSession(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.traces[id]
	return sess, ok
}

// InFlight implements interpose.Set.
func (s *Set) InFlight() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inflight
}

// Quiesce implements interpose.Set.
func (s *Set) Quiesce(ctx context.Context) error {
	s.mu.Lock()
	ch := s.idle
	s.mu.Unlock()
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return errs.Wrap(errs.KindTimeout, "proxy.quiesce", ctx.Err(), fmt.Sprintf("%d exchange(s) still in flight", s.InFlight()))
	}
}

// Close implements interpose.Set: it stops accepting, aborts held and
// in-flight exchanges (each is journaled, as proxy_error "aborted: trial
// ended" unless the client already observed a withheld response), waits for
// their journal entries, and closes every connection.
func (s *Set) Close(ctx context.Context) error {
	s.mu.Lock()
	already := s.closed
	s.closed = true
	s.mu.Unlock()
	s.abort()
	if !already {
		var wg sync.WaitGroup
		for _, srv := range s.servers {
			wg.Add(1)
			go func(srv *http.Server) {
				defer wg.Done()
				// Shutdown closes the listeners and idle connections; active
				// handlers finish promptly because abortCtx is cancelled.
				sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				_ = srv.Shutdown(sctx)
			}(srv)
		}
		wg.Wait()
	}
	s.mu.Lock()
	ch := s.idle
	s.mu.Unlock()
	var err error
	select {
	case <-ch:
	case <-ctx.Done():
		err = errs.Wrap(errs.KindTimeout, "proxy.close", ctx.Err(), fmt.Sprintf("%d exchange(s) did not finish", s.InFlight()))
	}
	for _, srv := range s.servers {
		_ = srv.Close()
	}
	return err
}

// enter registers an exchange in flight; false once the set is closed.
func (s *Set) enter() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	if s.inflight == 0 {
		s.idle = make(chan struct{})
	}
	s.inflight++
	return true
}

func (s *Set) leave() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight--
	if s.inflight == 0 {
		close(s.idle)
	}
}

// assign gives a request its exchange id and SessionSeq, in one critical
// section so both follow the same arrival order.
func (s *Set) assign(session, up string) (uint64, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	k := listenerKey{session, up}
	seq := s.seqs[k]
	s.seqs[k] = seq + 1
	return s.nextID, seq
}

func (s *Set) aborted() bool { return s.abortCtx.Err() != nil }

// append journals an event; the journal's own error latching makes a
// failed write visible to the runner, so the proxy does not fail the
// client's exchange over it.
func (s *Set) append(e journal.Event) {
	_, _ = s.cfg.Journal.Append(context.Background(), e)
}

func (s *Set) note(session, up string, exchange uint64, code, msg string) {
	s.append(journal.Event{Kind: journal.KindNote, Session: session, Upstream: up, Exchange: exchange,
		Note: &journal.Note{Code: code, Message: s.cfg.Redactor.Text(msg)}})
}

// blob redacts and stores a body. A nil slice means "no body"; an empty
// non-nil slice is stored (an empty body that differs from the upstream's).
func (s *Set) blob(contentType string, data []byte, truncated bool) *journal.Body {
	if data == nil {
		return nil
	}
	red, changed := s.cfg.Redactor.Body(contentType, data)
	if red == nil {
		red = []byte{}
	}
	d, err := s.cfg.Blobs.Put(context.Background(), red)
	if err != nil {
		s.note("", "", 0, "proxy.blob", "cannot store body blob: "+err.Error())
		return nil
	}
	return &journal.Body{Digest: d, Size: int64(len(red)), ContentType: contentType, Truncated: truncated, Redacted: changed}
}
