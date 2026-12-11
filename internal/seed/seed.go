// Package seed provides deterministic, label-addressed pseudo-randomness.
//
// Every random decision Crucible makes (which fault fires, which held request
// is released, which value a template generates) is a pure function of the
// run seed and a list of labels naming the decision. Decisions therefore do
// not depend on the order in which other decisions were consumed, which is
// what makes a failing trial reproducible from (run seed, scenario, trial
// index) alone even when sessions run concurrently.
//
// Derivation uses SHA-256 over a length-prefixed encoding so it is identical
// on every platform and in every language that wants to reproduce it.
package seed

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	mrand "math/rand/v2"
	"strconv"
	"strings"
)

// Seed is a 64-bit seed.
type Seed uint64

// Parse accepts a decimal or 0x-prefixed hexadecimal seed.
func Parse(s string) (Seed, error) {
	s = strings.TrimSpace(s)
	var (
		v   uint64
		err error
	)
	if strings.HasPrefix(s, "0x") || strings.HasPrefix(s, "0X") {
		v, err = strconv.ParseUint(s[2:], 16, 64)
	} else {
		v, err = strconv.ParseUint(s, 10, 64)
	}
	if err != nil {
		return 0, fmt.Errorf("seed: %q is not a decimal or 0x-hex 64-bit value", s)
	}
	return Seed(v), nil
}

// String renders the seed as fixed-width hexadecimal, the canonical form used
// in journals, reports and reproduction commands.
func (s Seed) String() string { return fmt.Sprintf("0x%016x", uint64(s)) }

// MarshalText implements encoding.TextMarshaler (JSON and YAML use the hex form).
func (s Seed) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (s *Seed) UnmarshalText(b []byte) error {
	v, err := Parse(string(b))
	if err != nil {
		return err
	}
	*s = v
	return nil
}

// Random returns a seed from the operating system's CSPRNG. It is used only
// when the user did not supply a seed; the chosen seed is always recorded.
func Random() Seed {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("seed: crypto/rand failed: %v", err))
	}
	return Seed(binary.BigEndian.Uint64(b[:]))
}

// Derive returns a child seed addressed by labels:
//
//	SHA-256( be64(parent) || for each label: be32(len(label)) || label )[0:8]
//
// interpreted big-endian.
func Derive(parent Seed, labels ...string) Seed {
	sum := digest(parent, labels)
	return Seed(binary.BigEndian.Uint64(sum[:8]))
}

// Uniform returns a value in [0, 1) addressed by labels. It uses the top 53
// bits of the derived seed so every representable float64 step is equally
// likely.
func Uniform(parent Seed, labels ...string) float64 {
	return float64(uint64(Derive(parent, labels...))>>11) / (1 << 53)
}

// Rand returns a math/rand/v2 generator seeded from s. Use it for sequences of
// decisions that are inherently ordered (a scheduler's priority assignment);
// use Derive/Uniform for independent decisions.
func (s Seed) Rand() *mrand.Rand {
	sum := digest(s, []string{"pcg"})
	return mrand.New(mrand.NewPCG(binary.BigEndian.Uint64(sum[:8]), binary.BigEndian.Uint64(sum[8:16])))
}

func digest(parent Seed, labels []string) [32]byte {
	h := sha256.New()
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(parent))
	h.Write(buf[:])
	for _, l := range labels {
		binary.BigEndian.PutUint32(buf[:4], uint32(len(l)))
		h.Write(buf[:4])
		h.Write([]byte(l))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// Standard derivation labels. Centralised so that every component derives
// the same child seed for the same purpose.

// Trial returns the seed for trial index of scenario within a run.
func Trial(run Seed, scenario string, index int) Seed {
	return Derive(run, "trial", scenario, strconv.Itoa(index))
}

// UID returns the 12-hex-digit trial identifier exposed to templates as
// ${trial.uid}: the top 48 bits of Derive(trial, "uid"). It is stable across
// attempts and replays of a trial, which makes it the namespace for test data
// a trial creates in systems of record.
func UID(trial Seed) string {
	return fmt.Sprintf("%012x", uint64(Derive(trial, "uid"))>>16)
}

// Session returns the seed handed to the agent for one session.
func Session(trial Seed, sessionKey string) Seed {
	return Derive(trial, "session", sessionKey)
}

// Schedule returns the seed for the interleaving scheduler of a trial.
func Schedule(trial Seed) Seed { return Derive(trial, "schedule") }

// FaultUniform returns the uniform draw deciding whether the occurrence-th
// match (1-based) of a probabilistic fault rule fires. scopeKey is "" for
// trial-scoped rules and the session key for session-scoped rules.
func FaultUniform(trial Seed, rule, scopeKey string, occurrence int) float64 {
	return Uniform(trial, "fault", rule, scopeKey, strconv.Itoa(occurrence))
}

// FaultJitter returns the uniform draw used to resolve latency jitter.
func FaultJitter(trial Seed, rule, scopeKey string, occurrence int) float64 {
	return Uniform(trial, "fault-jitter", rule, scopeKey, strconv.Itoa(occurrence))
}
