package journal_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
)

type fixedClock struct{ t time.Time }

func (c *fixedClock) Now() time.Time { c.t = c.t.Add(time.Millisecond); return c.t }

func writeJournal(t *testing.T) (*bytes.Buffer, string) {
	t.Helper()
	var buf bytes.Buffer
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	r := journal.NewRecorder(journal.NewWriter(&buf), &fixedClock{t: start}, start)
	ctx := context.Background()
	events := []journal.Event{
		{Kind: journal.KindTrialStarted, Trial: &journal.TrialStart{Run: "r", Scenario: "s", Sessions: []string{"a#0"}, Mode: model.ModeLive}},
		{Kind: journal.KindHTTPRequest, Session: "a#0", Upstream: "cal", Exchange: 1, Request: &journal.HTTPRequest{Method: "POST", Path: "/v1/x <&>", Attribution: "listener"}},
		{Kind: journal.KindHTTPResponse, Session: "a#0", Upstream: "cal", Exchange: 1, Response: &journal.HTTPResponse{Forwarded: true, UpstreamStatus: 201, Delivery: journal.DeliveryDelivered, ClientStatus: 201}},
		{Kind: journal.KindTrialFinished, TrialEnd: &journal.TrialEnd{Verdict: model.VerdictPass}},
	}
	for i, e := range events {
		got, err := r.Append(ctx, e)
		if err != nil {
			t.Fatal(err)
		}
		if got.Seq != uint64(i+1) || got.At != int64(i+1)*int64(time.Millisecond) {
			t.Fatalf("event %d: seq=%d at=%d", i, got.Seq, got.At)
		}
	}
	head, err := r.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Append(ctx, events[0]); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
	return &buf, head
}

func TestRoundTripVerifiesChain(t *testing.T) {
	buf, head := writeJournal(t)
	events, h, err := journal.ReadAll(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 4 || journal.HeadString(h) != head {
		t.Fatalf("read %d events, head %s want %s", len(events), journal.HeadString(h), head)
	}
	if events[1].Request.Path != "/v1/x <&>" {
		t.Errorf("path = %q", events[1].Request.Path)
	}
}

func TestTamperingIsDetected(t *testing.T) {
	buf, _ := writeJournal(t)
	tampered := bytes.Replace(buf.Bytes(), []byte(`"upstreamStatus":201`), []byte(`"upstreamStatus":409`), 1)
	if bytes.Equal(tampered, buf.Bytes()) {
		t.Fatal("fixture did not contain the expected field")
	}
	if _, _, err := journal.ReadAll(bytes.NewReader(tampered)); !errors.Is(err, journal.ErrCorrupt) {
		t.Fatalf("tampered journal: err = %v", err)
	}
	lines := bytes.SplitAfter(buf.Bytes(), []byte("\n"))
	dropped := bytes.Join(append(lines[:1:1], lines[2:]...), nil)
	if _, _, err := journal.ReadAll(bytes.NewReader(dropped)); !errors.Is(err, journal.ErrCorrupt) {
		t.Fatalf("journal with a dropped line: err = %v", err)
	}
	// A truncated journal (prefix) still verifies: crash safety.
	if evs, _, err := journal.ReadAll(bytes.NewReader(bytes.Join(lines[:2], nil))); err != nil || len(evs) != 2 {
		t.Fatalf("prefix: %d events, %v", len(evs), err)
	}
}

func TestInconsistentPayloadRejected(t *testing.T) {
	var buf bytes.Buffer
	w := journal.NewWriter(&buf)
	bad := journal.Event{Seq: 1, Kind: journal.KindClaim, Note: &journal.Note{Code: "x"}}
	if _, err := w.Append(&bad); err == nil {
		t.Fatal("event with mismatched payload accepted")
	}
}

func TestFileBlobs(t *testing.T) {
	dir := t.TempDir()
	b := journal.FileBlobs{Dir: dir}
	ctx := context.Background()
	d, err := b.Put(ctx, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if d != journal.Digest([]byte("hello")) {
		t.Fatalf("digest = %s", d)
	}
	if again, _ := b.Put(ctx, []byte("hello")); again != d {
		t.Fatal("put is not idempotent")
	}
	got, err := b.Get(ctx, d)
	if err != nil || string(got) != "hello" {
		t.Fatalf("get = %q, %v", got, err)
	}
	// Corrupt the stored file: Get must refuse it.
	var path string
	_ = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			path = p
		}
		return nil
	})
	if err := os.WriteFile(path, []byte("jello"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Get(ctx, d); err == nil {
		t.Fatal("corrupted blob returned")
	}
	if _, err := journal.ParseDigest("sha256:zz"); err == nil {
		t.Error("invalid digest accepted")
	}
}
