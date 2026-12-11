package replay

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/testkit"
)

var sseEvents = []string{
	"event: message_start\ndata: {\"id\":\"" + uuidA + "\"}\n\n",
	"event: content_block_delta\ndata: {\"text\":\"Booked\"}\n\n",
	"event: message_stop\ndata: {}\n\n",
}

// sseRecording records one streamed exchange whose chunks arrived at 0,
// 120ms and 240ms after the response headers, which took 40ms.
func sseRecording(t *testing.T, pacing string) *core.Recording {
	t.Helper()
	b := testkit.NewTraceBuilder(t, "replay-test", "agent#0")
	var body []byte
	var chunks []journal.Chunk
	for i, ev := range sseEvents {
		chunks = append(chunks, journal.Chunk{Offset: int64(len(body)), At: int64(time.Duration(i) * 120 * time.Millisecond)})
		body = append(body, ev...)
	}
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPRequest, Session: "agent#0", Upstream: "llm", Exchange: 950,
		Request: &journal.HTTPRequest{Method: "POST", Path: "/v1/messages", SessionSeq: 0,
			Header: http.Header{"Content-Type": {"application/json"}}, Body: b.JSON(map[string]any{"stream": true})}})
	appendRaw(t, b, journal.Event{Kind: journal.KindHTTPResponse, Session: "agent#0", Upstream: "llm", Exchange: 950,
		Response: &journal.HTTPResponse{Forwarded: true, UpstreamStatus: 200, UpstreamHeader: http.Header{"Content-Type": {"text/event-stream"}},
			UpstreamBody: b.Body("text/event-stream", body), Chunks: chunks, Delivery: journal.DeliveryDelivered, ClientStatus: 200,
			UpstreamLatency: int64(40 * time.Millisecond)}})
	return recording(t, b, pacing)
}

type arrival struct {
	at   time.Duration
	data []byte
}

func streamReplay(t *testing.T, pacing string) (headers time.Duration, arrivals []arrival, body []byte) {
	t.Helper()
	r := newLive(nil, nil).replayer(t, sseRecording(t, pacing))
	req := live("agent#0", "llm", 0, "POST", "/v1/messages", http.Header{"Content-Type": {"application/json"}}, map[string]any{"stream": true})
	start := time.Now()
	resp, err := r.Forwarder("llm").Forward(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	headers = time.Since(start)
	start = time.Now()
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			arrivals = append(arrivals, arrival{time.Since(start), bytes.Clone(buf[:n])})
			body = append(body, buf[:n]...)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	resp.Body.Close()
	return headers, arrivals, body
}

func TestSSEPacingOriginalReproducesChunkTimings(t *testing.T) {
	headers, arrivals, body := streamReplay(t, core.PacingOriginal)
	want := []byte(sseEvents[0] + sseEvents[1] + sseEvents[2])
	if !bytes.Equal(body, want) {
		t.Fatalf("body %q, want %q", body, want)
	}
	if headers < 40*time.Millisecond {
		t.Fatalf("headers after %v, want the recorded 40ms upstream latency", headers)
	}
	if len(arrivals) != 3 {
		t.Fatalf("%d reads, want one per recorded chunk", len(arrivals))
	}
	// Timers never fire early; the upper tolerance absorbs scheduling delay
	// under the race detector.
	const tolerance = 80 * time.Millisecond
	for i, a := range arrivals {
		expect := time.Duration(i) * 120 * time.Millisecond
		if a.at < expect-2*time.Millisecond || a.at > expect+tolerance {
			t.Errorf("chunk %d at %v, want %v (+%v)", i, a.at, expect, tolerance)
		}
		if string(a.data) != sseEvents[i] {
			t.Errorf("chunk %d = %q, want %q", i, a.data, sseEvents[i])
		}
	}
	if gap := arrivals[2].at - arrivals[1].at; gap < 100*time.Millisecond {
		t.Errorf("inter-chunk gap %v, want about 120ms", gap)
	}
}

func TestSSEPacingFastIgnoresTimings(t *testing.T) {
	headers, arrivals, body := streamReplay(t, core.PacingFast)
	if !bytes.Equal(body, []byte(sseEvents[0]+sseEvents[1]+sseEvents[2])) {
		t.Fatalf("body %q", body)
	}
	last := arrivals[len(arrivals)-1].at
	if headers+last > 60*time.Millisecond {
		t.Fatalf("fast pacing took %v to headers and %v to the last byte", headers, last)
	}
}

// Aliases substituted into a streamed body move chunk boundaries with the
// replaced text, so every chunk still ends where its recorded event ended.
func TestSSESubstitutionKeepsChunkBoundaries(t *testing.T) {
	r := newLive(nil, nil).replayer(t, sseRecording(t, core.PacingOriginal))
	r.aliases.fwd[uuidA] = uuidB + "-x" // longer replacement, shifts offsets
	r.aliases.rev[uuidB+"-x"] = uuidA
	req := live("agent#0", "llm", 0, "POST", "/v1/messages", http.Header{"Content-Type": {"application/json"}}, map[string]any{"stream": true})
	ctx := context.Background()
	resp, err := r.Forwarder("llm").Forward(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	buf := make([]byte, 4096)
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if want := bytes.ReplaceAll([]byte(sseEvents[0]), []byte(uuidA), []byte(uuidB+"-x")); !bytes.Equal(buf[:n], want) {
		t.Fatalf("first chunk %q, want %q", buf[:n], want)
	}
}
