package proxy

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/interpose"
	"github.com/crucible-verify/crucible/internal/spec"
)

func tlsUpstream(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "%s %s", r.Proto, r.URL.Path)
	}))
	srv.EnableHTTP2 = true
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	f, err := os.Create(ca)
	if err != nil {
		t.Fatal(err)
	}
	_ = pem.Encode(f, &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	f.Close()
	return srv, ca
}

func forwardOnce(t *testing.T, up *spec.Upstream, path string) (*interpose.Response, error) {
	t.Helper()
	fw, err := NewForwarder(up)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(path)
	return fw.Forward(context.Background(), &interpose.Request{Method: "GET", URL: u, Header: http.Header{}})
}

func TestForwarderTLS(t *testing.T) {
	srv, ca := tlsUpstream(t)
	resp, err := forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL + "/api", TLS: &spec.TLS{CAFile: ca}}, "/v1/x")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(b) != "HTTP/2.0 /api/v1/x" {
		t.Fatalf("TLS upstreams must be reached over HTTP/2 with the base path joined: %q", b)
	}
	// Server name override (the httptest certificate covers example.com).
	resp, err = forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL, TLS: &spec.TLS{CAFile: ca, ServerName: "example.com"}}, "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	// Unknown CA: refused and classified as tls.
	_, err = forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL}, "/")
	if err == nil || ClassifyError(err) != interpose.ErrClassTLS {
		t.Fatalf("unknown CA: %v (%s)", err, ClassifyError(err))
	}
	// Wrong server name.
	_, err = forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL, TLS: &spec.TLS{CAFile: ca, ServerName: "other.test"}}, "/")
	if err == nil || ClassifyError(err) != interpose.ErrClassTLS {
		t.Fatalf("wrong server name: %v", err)
	}
	// Explicit opt-out only.
	resp, err = forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL, TLS: &spec.TLS{InsecureSkipVerify: true}}, "/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
}

func TestForwarderConfigErrors(t *testing.T) {
	if _, err := NewForwarder(&spec.Upstream{Name: "s", URL: "https://x.test", TLS: &spec.TLS{CAFile: "/nonexistent/ca.pem"}}); !errs.Is(err, errs.KindConfig) {
		t.Fatalf("missing CA file: %v", err)
	}
	empty := filepath.Join(t.TempDir(), "empty.pem")
	os.WriteFile(empty, []byte("not a cert"), 0o600)
	if _, err := NewForwarder(&spec.Upstream{Name: "s", URL: "https://x.test", TLS: &spec.TLS{CAFile: empty}}); !errs.Is(err, errs.KindConfig) {
		t.Fatalf("empty CA file: %v", err)
	}
	for _, u := range []string{"ftp://x.test", "http://", "https://user:pw@x.test", "://bad"} {
		if _, err := NewForwarder(&spec.Upstream{Name: "s", URL: u}); !errs.Is(err, errs.KindInvalidSpec) {
			t.Fatalf("%s: %v", u, err)
		}
	}
}

func TestForwarderIgnoresEnvironmentProxyAndRedirects(t *testing.T) {
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("http_proxy", "http://127.0.0.1:1")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer srv.Close()
	resp, err := forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL}, "/start")
	if err != nil {
		t.Fatalf("HTTP_PROXY must be ignored: %v", err)
	}
	resp.Body.Close()
	if resp.Status != http.StatusFound || resp.Header.Get("Location") != "/elsewhere" {
		t.Fatalf("redirect must be returned, not followed: %d", resp.Status)
	}
}

func TestForwarderResponseHeaderTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
	}))
	defer srv.Close()
	start := time.Now()
	_, err := forwardOnce(t, &spec.Upstream{Name: "s", URL: srv.URL, Timeout: "100ms"}, "/")
	if err == nil || ClassifyError(err) != interpose.ErrClassTimeout || time.Since(start) > 400*time.Millisecond {
		t.Fatalf("timeout: %v (%s)", err, ClassifyError(err))
	}
}

// The forwarder distinguishes a failure before the request reached the
// upstream (definitely no effect) from one after it was written (outcome
// unknown: the upstream may have committed).
func TestForwarderReportsRequestSent(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := "http://" + ln.Addr().String()
	ln.Close()

	commits := make(chan string, 8)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		commits <- string(b)
		time.Sleep(400 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	defer slow.Close()
	slow.Config.ErrorLog = log.New(io.Discard, "", 0)

	hangup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		commits <- string(b)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.(*net.TCPConn).SetLinger(0)
			_ = conn.Close()
		}
	}))
	defer hangup.Close()

	srvH2 := httptest.NewUnstartedServer(slow.Config.Handler)
	srvH2.EnableHTTP2 = true
	srvH2.Config.ErrorLog = log.New(io.Discard, "", 0)
	srvH2.StartTLS()
	defer srvH2.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	f, _ := os.Create(ca)
	_ = pem.Encode(f, &pem.Block{Type: "CERTIFICATE", Bytes: srvH2.Certificate().Raw})
	f.Close()

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name      string
		up        *spec.Upstream
		ctx       context.Context
		wantSent  bool
		wantBody  bool // the upstream must have read the request
		wantClass string
	}{
		{"refused", &spec.Upstream{Name: "s", URL: dead}, context.Background(), false, false, interpose.ErrClassRefused},
		{"cancelled before sending", &spec.Upstream{Name: "s", URL: slow.URL}, cancelled, false, false, interpose.ErrClassCanceled},
		{"response header timeout after the write", &spec.Upstream{Name: "s", URL: slow.URL, Timeout: "100ms"}, context.Background(), true, true, interpose.ErrClassTimeout},
		{"reset after the write", &spec.Upstream{Name: "s", URL: hangup.URL}, context.Background(), true, true, interpose.ErrClassReset},
		{"h2 timeout after the write", &spec.Upstream{Name: "s", URL: srvH2.URL, Timeout: "100ms", TLS: &spec.TLS{CAFile: ca}}, context.Background(), true, true, interpose.ErrClassTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for len(commits) > 0 {
				<-commits
			}
			fw, err := NewForwarder(tc.up)
			if err != nil {
				t.Fatal(err)
			}
			u, _ := url.Parse("/events")
			resp, err := fw.Forward(tc.ctx, &interpose.Request{Method: "POST", URL: u, Header: http.Header{"Content-Type": {"application/json"}}, Body: []byte(`{"slot":"09:00"}`)})
			if err == nil {
				resp.Body.Close()
				t.Fatal("expected a transport error")
			}
			if got := requestSent(err); got != tc.wantSent {
				t.Fatalf("requestSent = %v, want %v (err %v, class %s)", got, tc.wantSent, err, ClassifyError(err))
			}
			if tc.wantBody {
				select {
				case b := <-commits:
					if b != `{"slot":"09:00"}` {
						t.Fatalf("upstream read %q", b)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("the upstream never received the request; the case does not test what it claims")
				}
			}
			// The wrapper keeps the transport error's classification.
			if c := ClassifyError(err); c != tc.wantClass {
				t.Fatalf("class %s, want %s (err %v)", c, tc.wantClass, err)
			}
		})
	}
}

func TestForwarderBindingHeadersOverrideAndBodyNotReplayed(t *testing.T) {
	var got http.Header
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		got = r.Header.Clone()
		io.Copy(io.Discard, r.Body)
	}))
	defer srv.Close()
	fw, _ := NewForwarder(&spec.Upstream{Name: "s", URL: srv.URL})
	u, _ := url.Parse("/x")
	ctx := withForwardContext(context.Background(), http.Header{"Authorization": {"Bearer env"}}, nil)
	resp, err := fw.Forward(ctx, &interpose.Request{Method: "POST", URL: u, Header: http.Header{"Authorization": {"Bearer agent"}, "Idempotency-Key": {"k1"}}, Body: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got.Get("Authorization") != "Bearer env" || calls != 1 || got.Get("Idempotency-Key") != "k1" {
		t.Fatalf("headers %v calls %d", got, calls)
	}
}

func TestClassifyError(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	_, refused := net.Dial("tcp", addr)
	cases := map[string]error{
		interpose.ErrClassRefused:  refused,
		interpose.ErrClassDNS:      &net.DNSError{Err: "no such host", Name: "x.invalid", IsNotFound: true},
		interpose.ErrClassTimeout:  context.DeadlineExceeded,
		interpose.ErrClassCanceled: fmt.Errorf("wrapped: %w", context.Canceled),
		interpose.ErrClassReset:    &net.OpError{Op: "read", Err: os.NewSyscallError("read", syscall.ECONNRESET)},
		interpose.ErrClassOther:    errors.New("something else"),
	}
	for want, err := range cases {
		if got := ClassifyError(err); got != want {
			t.Fatalf("%v: got %s want %s", err, got, want)
		}
	}
	if ClassifyError(io.ErrUnexpectedEOF) != interpose.ErrClassReset || ClassifyError(nil) != "" {
		t.Fatal("eof / nil")
	}
	// A classified error (a replayed transport error) keeps its recorded
	// class even when its chain also matches a generic rule.
	if got := ClassifyError(fmt.Errorf("forward: %w", classifiedErr{interpose.ErrClassDNS})); got != interpose.ErrClassDNS {
		t.Fatalf("classified error: got %s", got)
	}
}

type classifiedErr struct{ class string }

func (e classifiedErr) Error() string               { return "recorded " + e.class }
func (e classifiedErr) TransportErrorClass() string { return e.class }
func (e classifiedErr) Unwrap() error               { return io.EOF }

func TestTargetURLAndRelativePath(t *testing.T) {
	base, _ := url.Parse("https://api.test/v2/")
	rel := &url.URL{Path: "/items/a b", RawQuery: "q=1"}
	if got := targetURL(base, rel).String(); got != "https://api.test/v2/items/a%20b?q=1" {
		t.Fatalf("target %s", got)
	}
	rel = &url.URL{Path: "/items/a/b", RawPath: "/items/a%2Fb"}
	if got := targetURL(base, rel).String(); got != "https://api.test/v2/items/a%2Fb" {
		t.Fatalf("escaped target %s", got)
	}
	root, _ := url.Parse("http://h")
	if got := targetURL(root, &url.URL{}).String(); got != "http://h/" {
		t.Fatalf("root target %s", got)
	}
	for _, c := range []struct {
		p, base, want string
		ok            bool
	}{
		{"/api/x", "/api", "/x", true}, {"/api", "/api", "/", true}, {"/apix", "/api", "", false},
		{"/x", "", "/x", true}, {"", "", "/", true},
	} {
		got, ok := relativePath(c.p, c.base)
		if got != c.want || ok != c.ok {
			t.Fatalf("relativePath(%q,%q)=%q,%v", c.p, c.base, got, ok)
		}
	}
	if parseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01") != "4bf92f3577b34da6a3ce929d0e0e4736" ||
		parseTraceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01") != "" || parseTraceparent("garbage") != "" {
		t.Fatal("traceparent")
	}
}

func TestSSECutter(t *testing.T) {
	stream := "event: a\ndata: 1\n\n: comment\n\ndata: 2\r\n\r\ndata: 3\r\rdata: 4\n\n"
	// Split at every position to exercise state carried across chunks.
	for split := 0; split <= len(stream); split++ {
		for _, limit := range []int{1, 2, 3} {
			c := &sseCutter{limit: limit}
			var out strings.Builder
			cut := false
			for _, part := range []string{stream[:split], stream[split:]} {
				if cut {
					break
				}
				got, done := c.take([]byte(part))
				out.Write(got)
				cut = done
			}
			want := map[int]string{
				1: "event: a\ndata: 1\n\n",
				2: "event: a\ndata: 1\n\n: comment\n\n",
				3: "event: a\ndata: 1\n\n: comment\n\ndata: 2\r\n\r\n",
			}[limit]
			if strings.HasSuffix(want, "\r\n") && split == len(want)-1 {
				want = want[:len(want)-1]
			}
			if !cut || out.String() != want {
				t.Fatalf("split %d limit %d: cut=%v %q", split, limit, cut, out.String())
			}
		}
	}
	c := &sseCutter{limit: 6}
	if got, done := c.take([]byte(stream)); done || string(got) != stream {
		t.Fatal("a stream with fewer events than the limit passes through")
	}
	c = &sseCutter{limit: 1}
	if got, done := c.take([]byte("data: x\r\r")); !done || string(got) != "data: x\r\r" {
		t.Fatalf("CR-only terminators: %q", got)
	}
}
