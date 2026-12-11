package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/spec"
)

var _ core.LiveForwarderFactory = NewForwarder

// liveForwarder sends intercepted requests to the real upstream. One is
// created per upstream per run so its connection pool is shared by trials.
type liveForwarder struct {
	name      string
	base      *url.URL
	preserve  bool
	transport *http.Transport
}

// NewForwarder builds the live forwarder for an upstream: an http.Transport
// with pooled connections, HTTP/2 to TLS upstreams, TLS settings from the
// upstream's tls block, no environment proxy (HTTP_PROXY is never honoured:
// traffic must reach exactly the declared host), no transparent
// decompression, no redirect following (redirects are the agent's to
// handle), and the upstream timeout as the response-header timeout.
func NewForwarder(up *spec.Upstream) (interpose.Forwarder, error) {
	if up == nil {
		return nil, errs.New(errs.KindInternal, "proxy.forwarder", "nil upstream")
	}
	base, err := parseUpstreamURL(up.URL)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "proxy.forwarder", err, "invalid upstream URL").(*errs.Error).WithSubject("upstream " + up.Name)
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if t := up.TLS; t != nil {
		if t.CAFile != "" {
			pem, err := os.ReadFile(t.CAFile)
			if err != nil {
				return nil, (&errs.Error{Kind: errs.KindConfig, Op: "proxy.forwarder", Subject: "upstream " + up.Name,
					Msg: "cannot read tls.caFile", Err: err}).WithHint("point tls.caFile at a readable PEM bundle")
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errs.Newf(errs.KindConfig, "proxy.forwarder", "tls.caFile %s contains no PEM certificates", t.CAFile).WithSubject("upstream " + up.Name)
			}
			tlsCfg.RootCAs = pool
		}
		tlsCfg.ServerName = t.ServerName
		// Only when the environment file declares it explicitly.
		tlsCfg.InsecureSkipVerify = t.InsecureSkipVerify
	}
	timeout := up.Timeout.Or(spec.DefaultUpstreamTimeout.Std())
	protos := new(http.Protocols)
	protos.SetHTTP1(true)
	protos.SetHTTP2(true) // negotiated by ALPN on TLS connections only
	tr := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig:       tlsCfg,
		TLSHandshakeTimeout:   10 * time.Second,
		Protocols:             protos,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
		ResponseHeaderTimeout: timeout,
		DisableCompression:    true,
	}
	return &liveForwarder{name: up.Name, base: base, preserve: up.PreserveAcceptEncoding, transport: tr}, nil
}

func parseUpstreamURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, errors.New("URL has no host")
	}
	if u.User != nil {
		return nil, errors.New("credentials in the URL are not supported; use headers with secret references")
	}
	u.RawQuery, u.Fragment = "", ""
	return u, nil
}

// targetURL joins the upstream base URL and the request's relative path,
// preserving the request's escaping.
func targetURL(base *url.URL, rel *url.URL) *url.URL {
	t := *base
	relPath, relRaw := "/", "/"
	if rel != nil && rel.Path != "" {
		relPath, relRaw = rel.Path, rel.EscapedPath()
	}
	t.Path = strings.TrimSuffix(base.Path, "/") + relPath
	raw := strings.TrimSuffix(base.EscapedPath(), "/") + relRaw
	if raw != (&url.URL{Path: t.Path}).EscapedPath() {
		t.RawPath = raw
	} else {
		t.RawPath = ""
	}
	if rel != nil {
		t.RawQuery = rel.RawQuery
	}
	return &t
}

type ctxKey int

const (
	keyBindingHeaders ctxKey = iota
	keyNotify
)

// withForwardContext attaches the upstream binding's resolved headers and a
// note callback for the live forwarder. They travel in the context rather
// than in interpose.Request so that the request stays exactly what the
// client sent: the replay forwarder compares it against the journal, which
// never contains the injected (secret) headers.
func withForwardContext(ctx context.Context, h http.Header, notify func(code, msg string)) context.Context {
	if len(h) > 0 {
		ctx = context.WithValue(ctx, keyBindingHeaders, h)
	}
	if notify != nil {
		ctx = context.WithValue(ctx, keyNotify, notify)
	}
	return ctx
}

// Forward implements interpose.Forwarder.
func (f *liveForwarder) Forward(ctx context.Context, req *interpose.Request) (*interpose.Response, error) {
	target := targetURL(f.base, req.URL)
	var body io.Reader
	if len(req.Body) > 0 {
		body = bytes.NewReader(req.Body)
	}
	out, err := http.NewRequestWithContext(ctx, req.Method, target.String(), body)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, "proxy.forward", err, "build upstream request")
	}
	// A request with a body is never re-sent by the transport: a hidden
	// retry would deliver the agent's write twice while the journal shows
	// one exchange. (Bodyless idempotent requests may still be retried by
	// net/http when a pooled connection was closed by the server before any
	// response byte; that is reported through the note callback.)
	out.GetBody = nil
	out.ContentLength = int64(len(req.Body))
	out.Header = cloneHeader(req.Header)
	removeHopByHop(out.Header)
	out.Header.Del("Host")
	out.Header.Del("Content-Length")
	out.Header.Del("Expect")
	if !f.preserve {
		out.Header.Del("Accept-Encoding")
	}
	if _, ok := out.Header["User-Agent"]; !ok {
		// Suppress Go's default User-Agent so the upstream sees what the
		// agent sent.
		out.Header["User-Agent"] = []string{""}
	}
	if h, ok := ctx.Value(keyBindingHeaders).(http.Header); ok {
		for k, vs := range h {
			out.Header[http.CanonicalHeaderKey(k)] = append([]string(nil), vs...)
		}
	}
	// The trace callbacks run on the HTTP/2 writer goroutine, so the state
	// is atomic.
	var (
		attempts atomic.Int32
		// wrote: some attempt wrote the complete request.
		wrote atomic.Bool
		// headersOut: the current attempt has written its headers and has
		// not reported the outcome of writing the rest.
		headersOut atomic.Bool
	)
	out = out.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		WroteHeaders: func() { headersOut.Store(true) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			attempts.Add(1)
			headersOut.Store(false)
			if info.Err == nil {
				wrote.Store(true)
			}
		},
	}))
	resp, err := f.transport.RoundTrip(out)
	if tries := attempts.Load(); tries > 1 {
		if notify, ok := ctx.Value(keyNotify).(func(code, msg string)); ok {
			notify("proxy.transport_retry", fmt.Sprintf("the HTTP transport re-sent this bodyless %s request %d times after the upstream closed a pooled connection without responding; the upstream may have received it more than once", req.Method, tries))
		}
	}
	if err != nil {
		// RoundTrip can return (on cancellation or deadline) while the
		// writer is still between its header and completion callbacks; a
		// request whose headers went out without a reported write failure
		// may therefore have arrived complete, and counts as sent. Erring
		// this way turns a would-be "definitely not sent" into "outcome
		// unknown", never the reverse.
		return nil, &forwardError{err: err, sent: wrote.Load() || headersOut.Load()}
	}
	return &interpose.Response{Status: resp.StatusCode, Header: resp.Header, Body: resp.Body}, nil
}

// forwardError is a transport error from the live forwarder that also
// says whether the request had reached the upstream before the failure.
type forwardError struct {
	err  error
	sent bool
}

func (e *forwardError) Error() string     { return e.err.Error() }
func (e *forwardError) Unwrap() error     { return e.err }
func (e *forwardError) RequestSent() bool { return e.sent }

// requestSent reports whether err, returned by a forwarder, came after the
// complete request was handed to the upstream: a response-header timeout,
// a reset after the write, or an abort by Set.Close while waiting. The
// upstream may have committed such a request.
func requestSent(err error) bool {
	// interpose.SentError: the live forwarder's errors, and a replayed
	// transport error that carries the recorded value. Errors that do not
	// implement it (divergences, planning failures) mean nothing was sent.
	var s interpose.SentError
	return errors.As(err, &s) && s.RequestSent()
}

// ClassifyError maps a transport error to an interpose.ErrClass* value for
// the journal.
func ClassifyError(err error) string {
	if err == nil {
		return ""
	}
	var dnsErr *net.DNSError
	var certErr *tls.CertificateVerificationError
	var recErr tls.RecordHeaderError
	var alert tls.AlertError
	var unknownCA x509.UnknownAuthorityError
	var hostErr x509.HostnameError
	var invalid x509.CertificateInvalidError
	var netErr net.Error
	var classified interpose.ClassifiedError
	if errors.As(err, &classified) {
		if c := classified.TransportErrorClass(); c != "" {
			return c
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return interpose.ErrClassCanceled
	case errors.As(err, &dnsErr):
		return interpose.ErrClassDNS
	case errors.As(err, &certErr), errors.As(err, &recErr), errors.As(err, &alert),
		errors.As(err, &unknownCA), errors.As(err, &hostErr), errors.As(err, &invalid):
		return interpose.ErrClassTLS
	case errors.Is(err, syscall.ECONNREFUSED):
		return interpose.ErrClassRefused
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return interpose.ErrClassTimeout
	case errors.As(err, &netErr) && netErr.Timeout():
		return interpose.ErrClassTimeout
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE),
		errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, net.ErrClosed):
		return interpose.ErrClassReset
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "timeout awaiting response headers"), strings.Contains(msg, "TLS handshake timeout"):
		return interpose.ErrClassTimeout
	case strings.Contains(msg, "tls:"), strings.Contains(msg, "x509:"):
		return interpose.ErrClassTLS
	case strings.Contains(msg, "server closed"), strings.Contains(msg, "connection reset"):
		return interpose.ErrClassReset
	}
	return interpose.ErrClassOther
}
