package seed_test

import (
	"testing"

	"pgregory.net/rapid"

	"github.com/crucible-verify/crucible/internal/seed"
)

func TestDeriveIsDeterministicAndLabelSensitive(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := seed.Seed(rapid.Uint64().Draw(t, "seed"))
		a := rapid.StringN(0, 12, -1).Draw(t, "a")
		b := rapid.StringN(0, 12, -1).Draw(t, "b")
		first, second := seed.Derive(s, a, b), seed.Derive(s, a, b)
		if first != second {
			t.Fatal("derive not deterministic")
		}
		// Length prefixing keeps label boundaries significant.
		if b != "" && seed.Derive(s, a+b, "") == first {
			t.Fatalf("label boundary collision for %q %q", a, b)
		}
		u := seed.Uniform(s, a)
		if u < 0 || u >= 1 {
			t.Fatalf("uniform out of range: %v", u)
		}
	})
}

func TestTrialSeedsDiffer(t *testing.T) {
	run := seed.Seed(42)
	seen := map[seed.Seed]bool{}
	for i := 0; i < 1000; i++ {
		s := seed.Trial(run, "booking", i)
		if seen[s] {
			t.Fatalf("trial seed collision at %d", i)
		}
		seen[s] = true
	}
	if seed.Trial(run, "a", 0) == seed.Trial(run, "b", 0) {
		t.Error("scenario name does not affect trial seed")
	}
}

func TestParseFormatRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := seed.Seed(rapid.Uint64().Draw(t, "seed"))
		got, err := seed.Parse(s.String())
		if err != nil || got != s {
			t.Fatalf("round trip %v -> %v, %v", s, got, err)
		}
		b, _ := s.MarshalText()
		var back seed.Seed
		if err := back.UnmarshalText(b); err != nil || back != s {
			t.Fatalf("text round trip %v -> %v, %v", s, back, err)
		}
	})
	if s, err := seed.Parse("12345"); err != nil || s != 12345 {
		t.Errorf("decimal parse = %v, %v", s, err)
	}
	if _, err := seed.Parse("nope"); err == nil {
		t.Error("invalid seed accepted")
	}
}

// TestGoldenDerivations pins the derivation scheme. The expected values were
// computed independently (Python hashlib) from the documented construction.
// Changing them breaks reproduction of recorded runs, so a change here must
// be deliberate.
func TestGoldenDerivations(t *testing.T) {
	tr := seed.Trial(seed.Seed(0x1234), "booking", 3)
	checks := []struct {
		name      string
		got, want string
	}{
		{"trial", tr.String(), "0x146adaccb80d55ba"},
		{"session", seed.Session(tr, "booker#0").String(), "0x497114791875a800"},
		{"schedule", seed.Schedule(tr).String(), "0x570024722e8585b0"},
		{"uid", seed.UID(tr), "fd6a14fffb6c"},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %s, want %s", c.name, c.got, c.want)
		}
	}
	if u := seed.FaultUniform(tr, "flaky", "booker#0", 1); u != 0.46353149180084374 {
		t.Errorf("fault uniform = %.17g", u)
	}
	if seed.FaultUniform(tr, "flaky", "booker#0", 1) == seed.FaultUniform(tr, "flaky", "booker#0", 2) {
		t.Error("occurrence does not affect the fault draw")
	}
}
