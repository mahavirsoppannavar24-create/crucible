package errs_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/crucible-verify/crucible/internal/errs"
)

func TestExitCodes(t *testing.T) {
	cases := []struct {
		err  error
		want int
	}{
		{nil, errs.ExitOK},
		{errs.New(errs.KindInvalidSpec, "op", "bad"), errs.ExitUsage},
		{errs.New(errs.KindConfig, "op", "bad"), errs.ExitUsage},
		{errs.New(errs.KindGuard, "op", "refused"), errs.ExitGuardRefused},
		{errs.New(errs.KindDivergence, "op", "diverged"), errs.ExitDiverged},
		{errs.New(errs.KindUnavailable, "op", "down"), errs.ExitInfrastructure},
		{fmt.Errorf("wrapped: %w", errs.New(errs.KindGuard, "op", "refused")), errs.ExitGuardRefused},
		{errs.Wrap(errs.KindTarget, "op", context.Canceled, "stopped"), errs.ExitInterrupted},
		{errors.New("plain"), errs.ExitInfrastructure},
	}
	for _, c := range cases {
		if got := errs.ExitCodeFor(c.err); got != c.want {
			t.Errorf("ExitCodeFor(%v) = %d, want %d", c.err, got, c.want)
		}
	}
}

func TestWrapClassifiesDeadline(t *testing.T) {
	err := errs.Wrap(errs.KindTarget, "target.run", context.DeadlineExceeded, "session")
	if errs.KindOf(err) != errs.KindTimeout || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("kind = %v", errs.KindOf(err))
	}
	h := errs.New(errs.KindConfig, "op", "x").WithHint("set it")
	if errs.HintOf(fmt.Errorf("ctx: %w", h)) != "set it" {
		t.Error("hint lost through wrapping")
	}
}
