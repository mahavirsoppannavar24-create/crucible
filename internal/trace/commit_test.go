package trace

import "testing"

// Forwarded means the request was written to the upstream, not that an
// answer came back: sent with no upstream status is "unknown", and only an
// unknown or a 2xx exchange may have taken effect.
func TestCommitState(t *testing.T) {
	cases := []struct {
		forwarded bool
		status    int
		upErr     string
		want      CommitState
	}{
		{true, 201, "", CommitYes},
		{true, 0, "timeout", CommitUnknown},
		{true, 0, "reset", CommitUnknown},
		{true, 503, "", CommitNo},
		{false, 0, "refused", CommitNo},
		{false, 0, "", CommitNo},
	}
	for _, c := range cases {
		x := &Exchange{Forwarded: c.forwarded, UpstreamStatus: c.status, UpstreamError: c.upErr}
		got := commitStateOf(x)
		x.CommitState = got
		if got != c.want || x.PossiblyCommitted() != (c.want != CommitNo) {
			t.Errorf("forwarded=%v status=%d err=%q: %s (possibly %v), want %s", c.forwarded, c.status, c.upErr, got, x.PossiblyCommitted(), c.want)
		}
	}
}
