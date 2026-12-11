package report

import "testing"

func TestUpstreamText(t *testing.T) {
	cases := []struct {
		forwarded bool
		status    int
		upErr     string
		want      string
	}{
		{false, 0, "", "not forwarded"},
		{false, 0, "refused", "not sent (upstream error refused)"},
		{true, 201, "", "upstream 201"},
		{true, 0, "timeout", "upstream error timeout after the request was sent (outcome unknown)"},
		{true, 0, "", "sent, upstream gave no answer (outcome unknown)"},
	}
	for _, c := range cases {
		if got := upstreamText(c.forwarded, c.status, c.upErr); got != c.want {
			t.Errorf("upstreamText(%v, %d, %q) = %q, want %q", c.forwarded, c.status, c.upErr, got, c.want)
		}
	}
}
