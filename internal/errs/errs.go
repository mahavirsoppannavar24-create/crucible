// Package errs defines Crucible's typed error model and the mapping from
// error kinds to process exit codes.
//
// Every error that crosses a component boundary should be an *Error (or wrap
// one) so that the CLI can choose an exit code and print an actionable hint
// without string matching. Kinds are deliberately coarse: they classify who
// has to act (the scenario author, the operator, the infrastructure) rather
// than where the failure happened, which is carried by Op.
package errs

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// Kind classifies an error by the action required to resolve it.
type Kind uint8

const (
	// KindInternal is a defect in Crucible itself.
	KindInternal Kind = iota
	// KindInvalidSpec means a scenario, environment or project file is invalid.
	KindInvalidSpec
	// KindUsage means the command line was invalid.
	KindUsage
	// KindConfig means required configuration (credentials, DSNs, URLs) is
	// missing or malformed. The capability is unavailable until configured.
	KindConfig
	// KindGuard means the authorization guard refused interposition or fault
	// injection against a declared target.
	KindGuard
	// KindUnavailable means a dependency (database, coordinator, provider) is
	// unreachable or not configured for this capability.
	KindUnavailable
	// KindTarget means the agent under test could not be driven at all
	// (spawn failure, unreachable endpoint). Agent misbehaviour is not an
	// error: it is recorded in the session outcome.
	KindTarget
	// KindProbe means a state probe or setup/teardown step failed.
	KindProbe
	// KindStore means persistence failed.
	KindStore
	// KindDivergence means a replay observed a request that does not match
	// the recording.
	KindDivergence
	// KindLeaseLost means a distributed task lease expired or was revoked.
	KindLeaseLost
	// KindStaleFence means a write carried a fencing token older than the
	// current lease and was rejected.
	KindStaleFence
	// KindNotFound means a referenced object does not exist.
	KindNotFound
	// KindConflict means the operation conflicts with existing state.
	KindConflict
	// KindCancelled means the operation was cancelled by the caller.
	KindCancelled
	// KindTimeout means a deadline elapsed.
	KindTimeout
)

var kindNames = [...]string{
	KindInternal:    "internal",
	KindInvalidSpec: "invalid_spec",
	KindUsage:       "usage",
	KindConfig:      "config",
	KindGuard:       "guard",
	KindUnavailable: "unavailable",
	KindTarget:      "target",
	KindProbe:       "probe",
	KindStore:       "store",
	KindDivergence:  "divergence",
	KindLeaseLost:   "lease_lost",
	KindStaleFence:  "stale_fence",
	KindNotFound:    "not_found",
	KindConflict:    "conflict",
	KindCancelled:   "cancelled",
	KindTimeout:     "timeout",
}

func (k Kind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// Error is the concrete error type used across Crucible.
type Error struct {
	Kind Kind
	// Op names the failing operation, e.g. "proxy.forward" or "spec.load".
	Op string
	// Subject identifies the object involved: a file path, upstream name,
	// task id. Optional.
	Subject string
	// Msg is a human-readable description of what went wrong.
	Msg string
	// Hint is an actionable remediation shown to the user. Optional.
	Hint string
	// Err is the underlying cause. Optional.
	Err error
}

func (e *Error) Error() string {
	var b strings.Builder
	if e.Op != "" {
		b.WriteString(e.Op)
		b.WriteString(": ")
	}
	if e.Subject != "" {
		b.WriteString(e.Subject)
		b.WriteString(": ")
	}
	b.WriteString(e.Msg)
	if e.Err != nil {
		if e.Msg != "" {
			b.WriteString(": ")
		}
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

func (e *Error) Unwrap() error { return e.Err }

// New constructs an *Error.
func New(kind Kind, op, msg string) *Error {
	return &Error{Kind: kind, Op: op, Msg: msg}
}

// Newf constructs an *Error with a formatted message.
func Newf(kind Kind, op, format string, args ...any) *Error {
	return &Error{Kind: kind, Op: op, Msg: fmt.Sprintf(format, args...)}
}

// Wrap attaches a kind and operation to an underlying error. If err is nil,
// Wrap returns nil. Context cancellation and deadline errors are classified
// as KindCancelled / KindTimeout regardless of the kind requested, so that
// shutdown is never reported as a component failure.
func Wrap(kind Kind, op string, err error, msg string) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled):
		kind = KindCancelled
	case errors.Is(err, context.DeadlineExceeded):
		kind = KindTimeout
	}
	return &Error{Kind: kind, Op: op, Msg: msg, Err: err}
}

// WithSubject returns a copy of e with Subject set.
func (e *Error) WithSubject(subject string) *Error {
	c := *e
	c.Subject = subject
	return &c
}

// WithHint returns a copy of e with Hint set.
func (e *Error) WithHint(hint string) *Error {
	c := *e
	c.Hint = hint
	return &c
}

// KindOf returns the kind of the outermost *Error in err's chain, or
// KindCancelled/KindTimeout for bare context errors, or KindInternal.
func KindOf(err error) Kind {
	if err == nil {
		return KindInternal
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	switch {
	case errors.Is(err, context.Canceled):
		return KindCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return KindTimeout
	}
	return KindInternal
}

// Is reports whether err carries the given kind.
func Is(err error, kind Kind) bool { return err != nil && KindOf(err) == kind }

// HintOf returns the first non-empty hint in err's chain.
func HintOf(err error) string {
	for err != nil {
		var e *Error
		if !errors.As(err, &e) {
			return ""
		}
		if e.Hint != "" {
			return e.Hint
		}
		err = e.Err
	}
	return ""
}

// Process exit codes. These are part of the public CLI contract: CI systems
// branch on them, so they never change meaning once released.
const (
	ExitOK                 = 0   // all scenarios passed, no regression
	ExitVerificationFailed = 1   // a scenario failed or a regression was detected
	ExitUsage              = 2   // invalid command line or invalid specification
	ExitGuardRefused       = 3   // authorization guard refused the environment
	ExitInfrastructure     = 4   // target/probe/store/coordinator unavailable
	ExitInconclusive       = 5   // no failure, but some scenario reached no decision (--allow-inconclusive maps it to 0)
	ExitDiverged           = 6   // replay diverged from the recording
	ExitInterrupted        = 130 // cancelled by signal
)

// ExitCodeFor maps an error to the process exit code.
func ExitCodeFor(err error) int {
	if err == nil {
		return ExitOK
	}
	switch KindOf(err) {
	case KindInvalidSpec, KindUsage, KindConfig:
		return ExitUsage
	case KindGuard:
		return ExitGuardRefused
	case KindDivergence:
		return ExitDiverged
	case KindCancelled:
		return ExitInterrupted
	default:
		return ExitInfrastructure
	}
}
