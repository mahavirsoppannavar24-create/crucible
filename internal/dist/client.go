package dist

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/store"
)

var _ store.Reader = (*Client)(nil)

// Client calls the coordinator API. It implements store.Reader, so reports
// and comparisons read a distributed run exactly like a local one, and it
// carries the worker calls used by Worker. It is safe for concurrent use.
//
// Transport: https URLs use TLS with HTTP/2 negotiated by ALPN (HTTP/1.1 as
// fallback); http URLs use HTTP/2 with prior knowledge (h2c), which the
// coordinator always serves. Every call has an explicit deadline: the
// client timeout for ordinary calls, the requested wait plus the timeout for
// long-polls.
type Client struct {
	base    *url.URL
	baseErr error
	token   string
	hc      *http.Client
	timeout time.Duration
	ua      string
}

// ClientOption customizes a Client.
type ClientOption func(*clientOptions)

type clientOptions struct {
	httpClient *http.Client
	tlsConfig  *tls.Config
	timeout    time.Duration
	userAgent  string
}

// WithHTTPClient replaces the HTTP client (and its transport) entirely.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(o *clientOptions) { o.httpClient = hc }
}

// WithTLSConfig sets the TLS configuration for https coordinators (custom
// CA, client certificates).
func WithTLSConfig(cfg *tls.Config) ClientOption {
	return func(o *clientOptions) { o.tlsConfig = cfg }
}

// WithTimeout sets the per-call deadline for non-long-poll calls (default
// 30s).
func WithTimeout(d time.Duration) ClientOption {
	return func(o *clientOptions) { o.timeout = d }
}

// WithUserAgent sets the User-Agent header.
func WithUserAgent(ua string) ClientOption {
	return func(o *clientOptions) { o.userAgent = ua }
}

// NewClient returns a client for the coordinator at baseURL. An invalid URL
// is reported by every call (as errs.KindConfig) rather than here, so the
// constructor composes in wiring code.
func NewClient(baseURL, token string, opts ...ClientOption) *Client {
	o := clientOptions{timeout: 30 * time.Second, userAgent: "crucible/" + buildinfo.Get().Version}
	for _, opt := range opts {
		opt(&o)
	}
	c := &Client{token: token, timeout: o.timeout, ua: o.userAgent}
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	switch {
	case err != nil:
		c.baseErr = err
	case u.Scheme != "http" && u.Scheme != "https":
		c.baseErr = fmt.Errorf("scheme %q is not http or https", u.Scheme)
	case u.Host == "":
		c.baseErr = errors.New("no host")
	}
	if c.baseErr != nil {
		c.baseErr = &errs.Error{Kind: errs.KindConfig, Op: "client", Msg: "invalid coordinator URL " + strconv.Quote(baseURL),
			Hint: "set CRUCIBLE_COORDINATOR_URL to e.g. http://127.0.0.1:18200", Err: c.baseErr}
		return c
	}
	c.base = u
	if o.httpClient != nil {
		c.hc = o.httpClient
		return c
	}
	c.hc = &http.Client{Transport: newTransport(u.Scheme, o.tlsConfig)}
	return c
}

func newTransport(scheme string, tlsConfig *tls.Config) *http.Transport {
	p := new(http.Protocols)
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
		MaxIdleConnsPerHost:   16,
		HTTP2:                 &http.HTTP2Config{SendPingTimeout: 30 * time.Second, PingTimeout: 15 * time.Second},
	}
	if scheme == "https" {
		p.SetHTTP1(true)
		p.SetHTTP2(true)
		tr.TLSClientConfig = tlsConfig
		tr.ForceAttemptHTTP2 = true
	} else {
		// UnencryptedHTTP2 without HTTP1 makes the transport speak h2c
		// with prior knowledge for http:// URLs.
		p.SetUnencryptedHTTP2(true)
	}
	tr.Protocols = p
	return tr
}

// CloseIdleConnections releases pooled connections.
func (c *Client) CloseIdleConnections() {
	if c.hc != nil {
		c.hc.CloseIdleConnections()
	}
}

// call performs one request. body is JSON-encoded unless it is []byte
// (sent as application/octet-stream). out, when non-nil, receives the
// decoded JSON response. timeout bounds the whole call.
func (c *Client) call(ctx context.Context, method, path string, query url.Values, body, out any, timeout time.Duration) error {
	if c.baseErr != nil {
		return c.baseErr
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	u := *c.base
	u.Path = c.base.Path + path
	u.RawQuery = query.Encode()
	var (
		rd          io.Reader
		contentType string
	)
	switch b := body.(type) {
	case nil:
		if method == http.MethodPost {
			// The coordinator requires the JSON media type on every POST,
			// with or without a body (see requireJSON).
			contentType = "application/json"
		}
	case []byte:
		rd, contentType = bytes.NewReader(b), "application/octet-stream"
	default:
		buf, err := json.Marshal(b)
		if err != nil {
			return errs.Wrap(errs.KindInternal, "client", err, "encode request")
		}
		rd, contentType = bytes.NewReader(buf), "application/json"
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), rd)
	if err != nil {
		return errs.Wrap(errs.KindInternal, "client", err, "build request")
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.ua)
	if c.token != "" {
		req.Header.Set(headerAuth, "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		op := "client " + method + " " + path
		if ctx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
			return errs.Wrap(errs.KindTimeout, op, err, "coordinator did not answer in time")
		}
		return errs.Wrap(errs.KindUnavailable, op, err, "coordinator unreachable")
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return decodeErrorResponse(method, path, resp)
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		return nil
	}
	if p, ok := out.(*[]byte); ok {
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return errs.Wrap(errs.KindUnavailable, "client "+method+" "+path, err, "read response")
		}
		*p = data
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return errs.Wrap(errs.KindUnavailable, "client "+method+" "+path, err, "decode response")
	}
	return nil
}

func decodeErrorResponse(method, path string, resp *http.Response) error {
	op := "coordinator " + method + " " + path
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var env ErrorBody
	if json.Unmarshal(raw, &env) == nil && env.Error.Kind != "" {
		kind, ok := kindByName[env.Error.Kind]
		if !ok {
			kind = kindForStatus(resp.StatusCode)
		}
		return &errs.Error{Kind: kind, Op: op, Msg: env.Error.Message, Hint: env.Error.Hint, Err: &StatusError{Code: resp.StatusCode}}
	}
	msg := strings.TrimSpace(string(raw))
	if len(msg) > 200 {
		msg = msg[:200]
	}
	return &errs.Error{Kind: kindForStatus(resp.StatusCode), Op: op,
		Msg: fmt.Sprintf("HTTP %d %s", resp.StatusCode, msg), Err: &StatusError{Code: resp.StatusCode}}
}

// StatusError carries the HTTP status of a failed call.
type StatusError struct{ Code int }

func (e *StatusError) Error() string { return "HTTP " + strconv.Itoa(e.Code) }

// HTTPStatus returns the HTTP status of a failed call, or 0 when the call
// did not reach the coordinator.
func HTTPStatus(err error) int {
	var se *StatusError
	if errors.As(err, &se) {
		return se.Code
	}
	return 0
}

// Transient reports whether a call may succeed when retried unchanged: the
// coordinator was unreachable, timed out, or answered 5xx/429. Protocol
// rejections (4xx) are not transient.
func Transient(err error) bool {
	if err == nil {
		return false
	}
	if s := HTTPStatus(err); s != 0 {
		return s >= 500 || s == http.StatusTooManyRequests
	}
	k := errs.KindOf(err)
	return k == errs.KindUnavailable || k == errs.KindTimeout
}

func runPath(id ids.RunID) string { return "/v1/runs/" + url.PathEscape(string(id)) }

// --- run calls (client token) ----------------------------------------------

// Submit submits a run.
func (c *Client) Submit(ctx context.Context, req *SubmitRequest) (*RunStatus, error) {
	var st RunStatus
	if err := c.call(ctx, http.MethodPost, "/v1/runs", nil, req, &st, c.timeout); err != nil {
		return nil, err
	}
	return &st, nil
}

// Status returns a run with its progress.
func (c *Client) Status(ctx context.Context, id ids.RunID) (*RunStatus, error) {
	var st RunStatus
	if err := c.call(ctx, http.MethodGet, runPath(id), nil, nil, &st, c.timeout); err != nil {
		return nil, err
	}
	return &st, nil
}

// WaitChange long-polls until the run's status version differs from
// version (or from the status at call time when empty), the run is
// terminal, or timeout elapses.
func (c *Client) WaitChange(ctx context.Context, id ids.RunID, version string, timeout time.Duration) (*RunStatus, error) {
	q := url.Values{"timeout": {timeout.String()}}
	if version != "" {
		q.Set("version", version)
	}
	var st RunStatus
	if err := c.call(ctx, http.MethodGet, runPath(id)+"/wait", q, nil, &st, timeout+c.timeout); err != nil {
		return nil, err
	}
	return &st, nil
}

// Wait blocks until the run is terminal or ctx ends. progress, when
// non-nil, is called with every status change. Transient coordinator
// errors (restart, network) are retried with backoff.
func (c *Client) Wait(ctx context.Context, id ids.RunID, progress func(*RunStatus)) (*RunStatus, error) {
	version := ""
	bo := newBackoff(200*time.Millisecond, 10*time.Second)
	for {
		st, err := c.WaitChange(ctx, id, version, defaultWait)
		if err != nil {
			if !Transient(err) || ctx.Err() != nil {
				return nil, err
			}
			if err := bo.sleep(ctx); err != nil {
				return nil, err
			}
			continue
		}
		bo.reset()
		if st.Version != version && progress != nil {
			progress(st)
		}
		version = st.Version
		if st.Run.State.Terminal() {
			return st, nil
		}
	}
}

// Cancel cancels a run.
func (c *Client) Cancel(ctx context.Context, id ids.RunID) (*RunStatus, error) {
	var st RunStatus
	if err := c.call(ctx, http.MethodPost, runPath(id)+"/cancel", nil, nil, &st, c.timeout); err != nil {
		return nil, err
	}
	return &st, nil
}

// GetRun implements store.Reader.
func (c *Client) GetRun(ctx context.Context, id ids.RunID) (*model.Run, error) {
	st, err := c.Status(ctx, id)
	if err != nil {
		return nil, err
	}
	return &st.Run, nil
}

// GetBundle implements store.Reader.
func (c *Client) GetBundle(ctx context.Context, id ids.RunID) (*spec.Bundle, error) {
	var b spec.Bundle
	if err := c.call(ctx, http.MethodGet, runPath(id)+"/bundle", nil, nil, &b, c.timeout); err != nil {
		return nil, err
	}
	return &b, nil
}

// ListRuns implements store.Reader.
func (c *Client) ListRuns(ctx context.Context, f store.RunFilter) ([]model.Run, error) {
	q := url.Values{}
	if f.Label != "" {
		q.Set("label", f.Label)
	}
	if f.State != "" {
		q.Set("state", string(f.State))
	}
	if f.Limit > 0 {
		q.Set("limit", strconv.Itoa(f.Limit))
	}
	var l RunList
	if err := c.call(ctx, http.MethodGet, "/v1/runs", q, nil, &l, c.timeout); err != nil {
		return nil, err
	}
	return l.Runs, nil
}

// ListTrials implements store.Reader.
func (c *Client) ListTrials(ctx context.Context, id ids.RunID, scenario string) ([]model.TrialResult, error) {
	q := url.Values{}
	if scenario != "" {
		q.Set("scenario", scenario)
	}
	var l TrialList
	if err := c.call(ctx, http.MethodGet, runPath(id)+"/trials", q, nil, &l, c.timeout); err != nil {
		return nil, err
	}
	return l.Trials, nil
}

// Blobs implements store.Reader: a journal.BlobReader over GET /v1/blobs.
func (c *Client) Blobs() journal.BlobReader { return clientBlobs{c} }

type clientBlobs struct{ c *Client }

// Get fetches a blob and verifies it against its digest. A missing blob
// wraps fs.ErrNotExist.
func (b clientBlobs) Get(ctx context.Context, digest string) ([]byte, error) {
	if _, err := journal.ParseDigest(digest); err != nil {
		return nil, errs.Wrap(errs.KindUsage, "client.blob", err, "invalid digest")
	}
	var data []byte
	err := b.c.call(ctx, http.MethodGet, "/v1/blobs/"+url.PathEscape(digest), nil, nil, &data, b.c.timeout*4)
	if err != nil {
		if errs.Is(err, errs.KindNotFound) {
			return nil, errs.Wrap(errs.KindNotFound, "client.blob", fmt.Errorf("blob %s: %w (%w)", digest, fs.ErrNotExist, err), "blob not found")
		}
		return nil, err
	}
	if got := journal.Digest(data); got != digest {
		return nil, fmt.Errorf("%w: blob %s received from the coordinator digests to %s", journal.ErrCorrupt, digest, got)
	}
	return data, nil
}

// --- worker calls (worker token) --------------------------------------------

// Register registers a worker.
func (c *Client) Register(ctx context.Context, req *RegisterRequest) error {
	return c.call(ctx, http.MethodPost, "/v1/workers/register", nil, req, nil, c.timeout)
}

// Lease asks for up to max tasks, long-polling up to wait.
func (c *Client) Lease(ctx context.Context, worker ids.WorkerID, max int, wait time.Duration) ([]LeasedTask, error) {
	req := LeaseRequest{Worker: worker, Max: max}
	if wait > 0 {
		req.Wait = wait.String()
	}
	var out []LeasedTask
	if err := c.call(ctx, http.MethodPost, "/v1/leases", nil, &req, &out, wait+c.timeout); err != nil {
		return nil, err
	}
	return out, nil
}

func leasePath(token int64, action string) string {
	return "/v1/leases/" + strconv.FormatInt(token, 10) + "/" + action
}

// Heartbeat extends a lease; errs.KindLeaseLost means the lease is gone.
func (c *Client) Heartbeat(ctx context.Context, token int64) (*HeartbeatResponse, error) {
	var hb HeartbeatResponse
	if err := c.call(ctx, http.MethodPost, leasePath(token, "heartbeat"), nil, nil, &hb, c.timeout); err != nil {
		return nil, err
	}
	return &hb, nil
}

// Complete submits a fenced result; errs.KindStaleFence means it was
// rejected because the lease is no longer current.
func (c *Client) Complete(ctx context.Context, token int64, req *CompleteRequest) (*Accepted, error) {
	var acc Accepted
	if err := c.call(ctx, http.MethodPost, leasePath(token, "complete"), nil, req, &acc, c.timeout); err != nil {
		return nil, err
	}
	return &acc, nil
}

// Fail reports a failed or cancelled attempt.
func (c *Client) Fail(ctx context.Context, token int64, req *FailRequest) (*Accepted, error) {
	var acc Accepted
	if err := c.call(ctx, http.MethodPost, leasePath(token, "fail"), nil, req, &acc, c.timeout); err != nil {
		return nil, err
	}
	return &acc, nil
}

// MissingBlobs returns the digests the coordinator does not store.
func (c *Client) MissingBlobs(ctx context.Context, digests []string) ([]string, error) {
	var out MissingResponse
	if err := c.call(ctx, http.MethodPost, "/v1/blobs/missing", nil, &MissingRequest{Digests: digests}, &out, c.timeout); err != nil {
		return nil, err
	}
	return out.Missing, nil
}

// PutBlob uploads one blob; the coordinator verifies the digest.
func (c *Client) PutBlob(ctx context.Context, digest string, data []byte) error {
	return c.call(ctx, http.MethodPut, "/v1/blobs/"+url.PathEscape(digest), nil, data, nil, c.timeout*4)
}

// backoff is a capped exponential backoff with equal jitter.
type backoff struct {
	base, max, cur time.Duration
}

func newBackoff(base, max time.Duration) *backoff { return &backoff{base: base, max: max, cur: base} }

func (b *backoff) reset() { b.cur = b.base }

func (b *backoff) sleep(ctx context.Context) error {
	d := jitter(b.cur)
	b.cur = min(b.cur*2, b.max)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
