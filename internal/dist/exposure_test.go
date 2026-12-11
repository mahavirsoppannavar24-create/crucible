package dist

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/store"
)

// TestOpenCoordinatorRefusesBrowserRequests exercises the handler of a
// coordinator started without tokens (the loopback-only configuration a
// developer uses to try distributed mode) against the requests a web page
// can make a browser send. Every one is refused before any endpoint runs,
// so the coordinator needs no database here: a request that got through
// would dereference the nil store and fail the test.
func TestOpenCoordinatorRefusesBrowserRequests(t *testing.T) {
	c := &Coordinator{log: slog.New(slog.DiscardHandler)}
	h := c.Handler()
	const submitBody = `{"bundle":{"environment":{},"scenarios":[]}}`
	cases := []struct {
		name    string
		method  string
		path    string
		host    string
		peer    string
		headers map[string]string
		body    string
		status  int
	}{
		// fetch(url, {method: "POST", mode: "no-cors", body: new Blob([json])})
		// sends no Content-Type and needs no preflight.
		{name: "simple POST without content type", method: "POST", path: "/v1/runs", body: submitBody, status: 415},
		{name: "simple POST as text/plain", method: "POST", path: "/v1/runs", body: submitBody,
			headers: map[string]string{"Content-Type": "text/plain;charset=UTF-8"}, status: 415},
		{name: "form POST", method: "POST", path: "/v1/runs", body: "a=b",
			headers: map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, status: 415},
		{name: "bodyless cancel without content type", method: "POST", path: "/v1/runs/20200101T000000Z-00000000/cancel", status: 415},
		{name: "bodyless heartbeat without content type", method: "POST", path: "/v1/leases/7/heartbeat", status: 415},
		{name: "cross-origin POST with Origin", method: "POST", path: "/v1/runs", body: submitBody,
			headers: map[string]string{"Content-Type": "application/json", "Origin": "https://attacker.example"}, status: 403},
		{name: "Origin null (sandboxed frame)", method: "POST", path: "/v1/leases", body: `{"worker":"w","max":1}`,
			headers: map[string]string{"Content-Type": "application/json", "Origin": "null"}, status: 403},
		{name: "cross-site GET", method: "GET", path: "/v1/runs",
			headers: map[string]string{"Sec-Fetch-Site": "cross-site", "Sec-Fetch-Mode": "no-cors"}, status: 403},
		{name: "CORS preflight", method: "OPTIONS", path: "/v1/runs",
			headers: map[string]string{"Origin": "https://attacker.example", "Access-Control-Request-Method": "POST"}, status: 403},
		// DNS rebinding: the page's name now resolves to 127.0.0.1, so the
		// peer is loopback, but the Host is the attacker's name.
		{name: "rebinding GET", method: "GET", path: "/v1/runs", host: "attacker.example:18200", status: 403},
		{name: "rebinding POST", method: "POST", path: "/v1/runs", host: "attacker.example:18200", body: submitBody,
			headers: map[string]string{"Content-Type": "application/json"}, status: 403},
		{name: "rebinding blob read", method: "GET", path: "/v1/blobs/sha256:" + string(bytes.Repeat([]byte("ab"), 32)), host: "attacker.example", status: 403},
		{name: "localhost subdomain is not loopback", method: "GET", path: "/v1/runs", host: "evil.localhost:18200", status: 403},
		{name: "non-loopback peer", method: "GET", path: "/v1/runs", peer: "192.0.2.10:40000", status: 403},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var body io.Reader
			if tc.body != "" {
				body = bytes.NewReader([]byte(tc.body))
			}
			r := httptest.NewRequest(tc.method, "http://127.0.0.1:18200"+tc.path, body)
			r.RemoteAddr = "127.0.0.1:50000"
			if tc.peer != "" {
				r.RemoteAddr = tc.peer
			}
			if tc.host != "" {
				r.Host = tc.host
			}
			for k, v := range tc.headers {
				r.Header.Set(k, v)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body.String())
			}
			var env ErrorBody
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || env.Error.Kind == "" || env.Error.Hint == "" {
				t.Fatalf("not an error envelope with a hint: %s", w.Body.String())
			}
			if got := w.Header().Get("Access-Control-Allow-Origin"); got != "" {
				t.Fatalf("response grants CORS to %q", got)
			}
		})
	}
}

// TestOpenCoordinatorOverTCP runs an open coordinator on PostgreSQL and
// checks, over real connections, that forged requests create nothing while
// the crucible client (no token, loopback address) works normally; and that
// with tokens configured the Host header no longer matters, so a token-
// protected coordinator can sit behind a load balancer under any name.
func TestOpenCoordinatorOverTCP(t *testing.T) {
	h := newHarness(t)
	c, _ := h.coordinator(nil, true)
	base := serve(t, c.Handler())
	u, _ := url.Parse(base)
	b := makeBundle(t, envOpts{}, scenarioOpts{name: "open", count: 1})
	payload, err := json.Marshal(&SubmitRequest{Bundle: b})
	if err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	send := func(method, path, host string, hdr map[string]string, body []byte) int {
		t.Helper()
		var rd io.Reader
		if body != nil {
			rd = bytes.NewReader(body)
		}
		req, _ := http.NewRequest(method, base+path, rd)
		if host != "" {
			req.Host = host
		}
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	runs := func() int {
		t.Helper()
		var n int
		if err := h.pg.Pool.QueryRow(context.Background(), "SELECT count(*) FROM runs").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	if s := send("POST", "/v1/runs", "", nil, payload); s != 415 {
		t.Errorf("no-cors POST without content type: %d, want 415", s)
	}
	if s := send("POST", "/v1/runs", "", map[string]string{"Content-Type": "text/plain"}, payload); s != 415 {
		t.Errorf("text/plain POST: %d, want 415", s)
	}
	if s := send("POST", "/v1/runs", "", map[string]string{"Content-Type": "application/json", "Origin": "http://attacker.example"}, payload); s != 403 {
		t.Errorf("POST with Origin: %d, want 403", s)
	}
	if s := send("POST", "/v1/runs", "attacker.example:"+u.Port(), map[string]string{"Content-Type": "application/json"}, payload); s != 403 {
		t.Errorf("rebinding POST: %d, want 403", s)
	}
	if n := runs(); n != 0 {
		t.Fatalf("%d runs created by forged requests", n)
	}

	// The crucible client needs no token on loopback, by address or by
	// the name localhost.
	st, err := NewClient(base, "").Submit(context.Background(), &SubmitRequest{Bundle: b})
	if err != nil {
		t.Fatalf("loopback client submit: %v", err)
	}
	if s := send("GET", "/v1/runs/"+string(st.Run.ID), "localhost:"+u.Port(), nil, nil); s != 200 {
		t.Errorf("GET addressed to localhost: %d, want 200", s)
	}
	if _, err := NewClient(base, "").Cancel(context.Background(), st.Run.ID); err != nil {
		t.Fatalf("loopback client cancel (bodyless POST): %v", err)
	}
	list, err := NewClient(base, "").ListRuns(context.Background(), store.RunFilter{})
	if err != nil || len(list) != 1 || list[0].State != model.RunCancelled {
		t.Fatalf("runs = %+v, %v", list, err)
	}

	// With tokens, an authenticated request is accepted under any Host.
	ct, _ := h.coordinator(func(cfg *CoordinatorConfig) { cfg.ClientToken, cfg.WorkerToken = clientTok, workerTok }, false)
	tbase := serve(t, ct.Handler())
	tu, _ := url.Parse(tbase)
	req, _ := http.NewRequest("GET", tbase+"/v1/runs", nil)
	req.Host = "crucible.ci.internal:" + tu.Port()
	req.Header.Set("Authorization", "Bearer "+clientTok)
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("authenticated request under a non-loopback Host: %d, want 200", resp.StatusCode)
	}
}
