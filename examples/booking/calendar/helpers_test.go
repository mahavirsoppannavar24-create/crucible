package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/crucible-verify/crucible/internal/testkit"
)

// testService is the calendar over a fresh PostgreSQL database.
type testService struct {
	URL    string
	Pool   *pgxpool.Pool
	Store  *store
	Server *httptest.Server
	client *http.Client
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newTestService starts the service against testkit.NewPG (skipped without
// CRUCIBLE_TEST_PG). mutate adjusts the configuration and store seams.
func newTestService(t *testing.T, mutate func(*config, *store)) *testService {
	t.Helper()
	pg := testkit.NewPG(t)
	if err := migrate(t.Context(), pg.Pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	cfg := config{Listen: defaultListen, ShutdownGrace: time.Second}
	st := &store{pool: pg.Pool}
	if mutate != nil {
		mutate(&cfg, st)
	}
	svc := &service{store: st, cfg: cfg, log: discardLogger()}
	srv := httptest.NewServer(svc.handler())
	t.Cleanup(srv.Close)
	tr := &http.Transport{MaxIdleConnsPerHost: 128, MaxConnsPerHost: 0}
	t.Cleanup(tr.CloseIdleConnections)
	return &testService{URL: srv.URL, Pool: pg.Pool, Store: st, Server: srv, client: &http.Client{Transport: tr, Timeout: 30 * time.Second}}
}

type reply struct {
	Status int
	Header http.Header
	Body   []byte
}

func (r reply) json(t testing.TB, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, v); err != nil {
		t.Fatalf("decode %q: %v", r.Body, err)
	}
}

func (r reply) event(t testing.TB) event {
	t.Helper()
	var e event
	r.json(t, &e)
	return e
}

func doRequest(client *http.Client, method, url string, body any, headers map[string]string) (reply, error) {
	var rd io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		rd = bytes.NewBufferString(b)
	case []byte:
		rd = bytes.NewReader(b)
	default:
		enc, err := json.Marshal(b)
		if err != nil {
			return reply{}, err
		}
		rd = bytes.NewReader(enc)
	}
	req, err := http.NewRequest(method, url, rd)
	if err != nil {
		return reply{}, err
	}
	if rd != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return reply{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return reply{Status: resp.StatusCode, Header: resp.Header, Body: data}, err
}

func (s *testService) do(t testing.TB, method, path string, body any, headers ...string) reply {
	t.Helper()
	h := map[string]string{}
	for i := 0; i+1 < len(headers); i += 2 {
		h[headers[i]] = headers[i+1]
	}
	r, err := doRequest(s.client, method, s.URL+path, body, h)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return r
}

func (s *testService) newCalendar(t testing.TB, name string) {
	t.Helper()
	if r := s.do(t, "PUT", "/v1/calendars/"+name, map[string]string{"timeZone": "UTC"}); r.Status != http.StatusNoContent {
		t.Fatalf("PUT calendar: %d %s", r.Status, r.Body)
	}
}

func (s *testService) eventCount(t testing.TB, cal string) int {
	t.Helper()
	var n int
	if err := s.Pool.QueryRow(context.Background(), "SELECT count(*) FROM events WHERE calendar = $1", cal).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func slot(hour int) (string, string) {
	base := time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC)
	return base.Add(time.Duration(hour) * time.Hour).Format(time.RFC3339), base.Add(time.Duration(hour)*time.Hour + 30*time.Minute).Format(time.RFC3339)
}

func eventBody(hour int, ifFree bool) map[string]any {
	start, end := slot(hour)
	return map[string]any{"summary": "Sync", "start": start, "end": end, "ifSlotFree": ifFree}
}

// race sends n requests at once: every goroutine builds its request first
// and waits on a shared gate, so they reach the server together.
func (s *testService) race(t testing.TB, n int, build func(i int) (method, path string, body any, headers map[string]string)) []reply {
	t.Helper()
	gate := make(chan struct{})
	replies := make([]reply, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, p, b, h := build(i)
			<-gate
			replies[i], errs[i] = doRequest(s.client, m, s.URL+p, b, h)
		}()
	}
	close(gate)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	return replies
}

func statuses(rs []reply) []int {
	out := make([]int, len(rs))
	for i, r := range rs {
		out[i] = r.Status
	}
	sort.Ints(out)
	return out
}

func describe(rs []reply) string {
	var b bytes.Buffer
	for i, r := range rs {
		fmt.Fprintf(&b, "[%d] %d %s\n", i, r.Status, r.Body)
	}
	return b.String()
}
