package systems

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
)

const (
	// maxResponse bounds how much of a response is read.
	maxResponse = 16 << 20
	// defaultUpstreamTimeout applies when the upstream declares none; the
	// probe or step context normally ends first.
	defaultUpstreamTimeout = 120 * time.Second
)

// upstream is one HTTP system of record, reached at its real URL (not through
// the proxy) with the headers the environment configures for it.
type upstream struct {
	name    string
	base    *url.URL
	headers http.Header
	client  *http.Client
	// secretValues are resolved header values, scrubbed from error text.
	secretValues []string
}

func openUpstream(ctx context.Context, u *spec.Upstream, secrets secret.Provider) (*upstream, error) {
	base, err := url.Parse(u.URL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.open", "upstream %q: %q is not an http(s) base URL", u.Name, u.URL)
	}
	if base.User != nil {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.open", "upstream %q: credentials in the URL are not supported; use headers", u.Name).
			WithHint("put the credential in a header, for example Authorization: Bearer ${env:API_TOKEN}")
	}
	base.RawQuery, base.Fragment = "", ""
	hdr, err := secret.ExpandMap(ctx, secrets, u.Headers)
	if err != nil {
		return nil, errs.Wrap(errs.KindConfig, "systems.open", err, fmt.Sprintf("upstream %q: cannot resolve headers", u.Name))
	}
	up := &upstream{name: u.Name, base: base, headers: http.Header{}}
	for k, v := range hdr {
		if !validHeader(k, v) {
			return nil, errs.Newf(errs.KindInvalidSpec, "systems.open", "upstream %q: invalid header %q", u.Name, k)
		}
		up.headers.Set(k, v)
		if v != "" && secret.HasRef(u.Headers[k]) {
			up.secretValues = append(up.secretValues, v)
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	// Connect to the declared upstream directly, as the proxy's forwarder
	// does. The guard authorized this host, not whatever HTTP_PROXY names,
	// and the resolved credential headers must not pass through it.
	tr.Proxy = nil
	tr.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	tr.MaxIdleConnsPerHost = 4
	if u.TLS != nil {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: u.TLS.ServerName, InsecureSkipVerify: u.TLS.InsecureSkipVerify} //nolint:gosec // explicit, per-upstream opt-in in the environment file
		if u.TLS.CAFile != "" {
			pem, err := os.ReadFile(u.TLS.CAFile)
			if err != nil {
				return nil, errs.Wrap(errs.KindConfig, "systems.open", err, fmt.Sprintf("upstream %q: cannot read tls.caFile", u.Name))
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, errs.Newf(errs.KindConfig, "systems.open", "upstream %q: tls.caFile %s contains no PEM certificates", u.Name, u.TLS.CAFile)
			}
			cfg.RootCAs = pool
		}
		tr.TLSClientConfig = cfg
	}
	timeout := u.Timeout.Std()
	if timeout <= 0 {
		timeout = defaultUpstreamTimeout
	}
	up.client = &http.Client{
		Transport: tr,
		Timeout:   timeout,
		// A redirect would carry the configured credentials to wherever the
		// system of record points. Probes and steps see the 3xx itself.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return up, nil
}

func (u *upstream) close() { u.client.CloseIdleConnections() }

func validHeader(k, v string) bool {
	if k == "" || strings.ContainsAny(k, " \t\r\n:") || strings.ContainsAny(v, "\r\n\x00") {
		return false
	}
	return true
}

// request describes one call; every string is already expanded.
type request struct {
	method  string
	path    string
	query   map[string]string
	headers map[string]string
	body    []byte
}

type response struct {
	status int
	header http.Header
	body   []byte
	// truncated is set when the body exceeded maxResponse.
	truncated bool
}

// url resolves the request path against the upstream's base URL. The path is
// relative to the base: it may not name another host, climb out of the base
// path, or smuggle a scheme.
func (u *upstream) url(r *request) (*url.URL, error) {
	ref, err := url.Parse(r.path)
	if err != nil {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.http", "upstream %s: invalid path %q: %v", u.name, r.path, err)
	}
	if ref.Scheme != "" || ref.Host != "" || ref.User != nil || strings.HasPrefix(r.path, "//") || !strings.HasPrefix(r.path, "/") {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.http", "upstream %s: path %q must be an absolute path such as /v1/events, not a URL", u.name, r.path)
	}
	for _, seg := range strings.Split(ref.Path, "/") {
		if seg == ".." || seg == "." {
			return nil, errs.Newf(errs.KindInvalidSpec, "systems.http", "upstream %s: path %q contains a dot segment", u.name, r.path)
		}
	}
	out := *u.base
	out.Path = strings.TrimRight(u.base.Path, "/") + ref.Path
	out.RawPath = ""
	if ref.RawPath != "" || u.base.RawPath != "" {
		out.RawPath = strings.TrimRight(u.base.EscapedPath(), "/") + ref.EscapedPath()
	}
	q := ref.Query()
	for k, v := range r.query {
		q.Set(k, v)
	}
	out.RawQuery = q.Encode()
	return &out, nil
}

// do performs the request and reads at most maxResponse bytes of the body.
// The returned error covers failures to get a response; any HTTP status is a
// successful call.
func (u *upstream) do(ctx context.Context, r *request) (*response, error) {
	target, err := u.url(r)
	if err != nil {
		return nil, err
	}
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(ctx, r.method, target.String(), body)
	if err != nil {
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.http", "upstream %s: invalid request: %v", u.name, err)
	}
	for k, vs := range u.headers {
		req.Header[k] = append([]string(nil), vs...)
	}
	for k, v := range r.headers {
		if !validHeader(k, v) {
			return nil, errs.Newf(errs.KindInvalidSpec, "systems.http", "upstream %s: invalid header %q", u.name, k)
		}
		if strings.EqualFold(k, "Host") {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", "crucible/"+buildinfo.Get().Version)
	}
	resp, err := u.client.Do(req)
	if err != nil {
		return nil, u.transportErr(r, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, u.transportErr(r, err)
	}
	out := &response{status: resp.StatusCode, header: resp.Header, body: b}
	if len(b) > maxResponse {
		out.body, out.truncated = b[:maxResponse], true
	}
	return out, nil
}

// transportErr reports a failed call without the resolved URL query or any
// header value, since either may carry a secret.
func (u *upstream) transportErr(r *request, err error) error {
	text := err.Error()
	// net/http errors embed the full URL.
	if t, uerr := u.url(r); uerr == nil {
		text = strings.ReplaceAll(text, t.String(), u.name+r.path)
	}
	for _, s := range u.secretValues {
		text = strings.ReplaceAll(text, s, "[secret]")
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		text = strings.ReplaceAll(text, ue.URL, u.name+r.path)
	}
	return errs.Wrap(errs.KindProbe, "systems.http", scrubbed{text, err}, fmt.Sprintf("%s %s on upstream %s", r.method, r.path, u.name))
}

// jsonBody decodes a JSON response body with numbers preserved. ok is false
// when the content type is not JSON, in which case there is nothing to decode.
func jsonBody(h http.Header, body []byte) (v any, ok bool, err error) {
	ct := strings.ToLower(h.Get("Content-Type"))
	if i := strings.Index(ct, ";"); i >= 0 {
		ct = ct[:i]
	}
	ct = strings.TrimSpace(ct)
	if ct != "application/json" && !strings.HasSuffix(ct, "+json") {
		return nil, false, nil
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, true, nil
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, true, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, true, errors.New("unexpected data after the JSON value")
	}
	return v, true, nil
}

// snippet returns at most n bytes of b as text, for error messages.
func snippet(b []byte, n int) string {
	s := strings.ToValidUTF8(strings.TrimSpace(string(b)), "?")
	if len(s) > n {
		s = strings.ToValidUTF8(s[:n], "") + "..."
	}
	return s
}
