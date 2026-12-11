package runner

import (
	"context"
	"testing"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
)

type failingProvider struct{ err error }

func (f failingProvider) Resolve(context.Context, string, string) (string, error) { return "", f.err }

// The replay redactor resolves what it can: a missing variable becomes an
// empty value (recorded), every other failure still fails.
func TestOptionalSecrets(t *testing.T) {
	ctx := context.Background()
	o := &optionalSecrets{p: secret.Env{Lookup: func(n string) (string, bool) {
		if n == "PRESENT" {
			return "s3cret", true
		}
		return "", false
	}}}
	if v, err := o.Resolve(ctx, "env", "PRESENT"); err != nil || v != "s3cret" {
		t.Fatalf("present: %q %v", v, err)
	}
	if v, err := o.Resolve(ctx, "env", "ABSENT"); err != nil || v != "" {
		t.Fatalf("absent: %q %v", v, err)
	}
	if len(o.missing) != 1 || o.missing[0] != "env:ABSENT" {
		t.Fatalf("missing = %v", o.missing)
	}
	o = &optionalSecrets{p: failingProvider{errs.New(errs.KindUnavailable, "vault", "sealed")}}
	if _, err := o.Resolve(ctx, "env", "X"); !errs.Is(err, errs.KindUnavailable) {
		t.Fatalf("non-config failure must propagate: %v", err)
	}
}
