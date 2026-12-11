package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"
)

func TestServeFinishesInFlightRequestsThenStopsAccepting(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusAccepted)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, h, 5*time.Second, discardLogger()) }()

	got := make(chan int, 1)
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/slow")
		if err != nil {
			got <- -1
			return
		}
		resp.Body.Close()
		got <- resp.StatusCode
	}()
	<-started
	cancel()

	select {
	case err := <-done:
		t.Fatalf("serve returned (%v) while a request was still in flight", err)
	case <-time.After(150 * time.Millisecond):
	}
	// New connections are refused once shutdown began.
	var refused bool
	for range 20 {
		c, err := net.DialTimeout("tcp", ln.Addr().String(), 200*time.Millisecond)
		if err != nil {
			refused = true
			break
		}
		c.Close()
		time.Sleep(25 * time.Millisecond)
	}
	if !refused {
		t.Error("listener still accepts connections during shutdown")
	}
	close(release)
	if status := <-got; status != http.StatusAccepted {
		t.Fatalf("in-flight request status = %d, want 202", status)
	}
	if err := <-done; err != nil {
		t.Fatalf("serve = %v, want nil after a clean shutdown", err)
	}
}

func TestServeGivesUpAfterTheGracePeriod(t *testing.T) {
	started := make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, ln, h, 100*time.Millisecond, discardLogger()) }()
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/stuck")
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-started
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected an error when in-flight requests outlive the grace period")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after the grace period")
	}
}

func TestConfigFromEnvironment(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	c, err := loadConfig(env(nil))
	if err != nil || c.Listen != "127.0.0.1:18250" || c.RequireIfMatch || c.EnableReset ||
		c.DatabaseURL != "postgres://postgres@127.0.0.1:5432/crucible_booking?sslmode=disable" {
		t.Fatalf("defaults: %+v %v", c, err)
	}
	c, err = loadConfig(env(map[string]string{
		"CALENDAR_LISTEN": "0.0.0.0:9000", "CALENDAR_DATABASE_URL": "postgres://db/x", "CALENDAR_REQUIRE_IF_MATCH": "1",
		"CALENDAR_ENABLE_RESET": "1", "CALENDAR_SHUTDOWN_GRACE": "3s",
	}))
	if err != nil || c.Listen != "0.0.0.0:9000" || !c.RequireIfMatch || !c.EnableReset || c.ShutdownGrace != 3*time.Second {
		t.Fatalf("overrides: %+v %v", c, err)
	}
	for _, bad := range []map[string]string{
		{"CALENDAR_LISTEN": "nonsense"},
		{"CALENDAR_REQUIRE_IF_MATCH": "yes"},
		{"CALENDAR_ENABLE_RESET": "true"},
		{"CALENDAR_SHUTDOWN_GRACE": "soon"},
		{"CALENDAR_SHUTDOWN_GRACE": "-1s"},
	} {
		if _, err := loadConfig(env(bad)); err == nil {
			t.Errorf("config %v accepted", bad)
		}
	}
}
