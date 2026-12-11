// Package model holds the serializable domain values shared by every
// component: claims, session outcomes, fault actions, assertion results,
// analyzer findings, trial results and runs.
//
// The package is a leaf: it imports nothing from Crucible except ids, seed
// and spec enums, so the journal, the store, the runner and the reports can
// all depend on it without cycles. JSON field names are part of the journal,
// report and coordinator wire formats.
package model

import (
	"time"

	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/seed"
	"github.com/crucible-verify/crucible/internal/spec"
)

// ClaimOutcome is the agent's own statement of what happened.
type ClaimOutcome string

const (
	ClaimSuccess ClaimOutcome = "success"
	ClaimFailure ClaimOutcome = "failure"
	ClaimPartial ClaimOutcome = "partial"
	ClaimPending ClaimOutcome = "pending"
	ClaimUnknown ClaimOutcome = "unknown"
)

// Valid reports whether o is a known outcome.
func (o ClaimOutcome) Valid() bool {
	switch o {
	case ClaimSuccess, ClaimFailure, ClaimPartial, ClaimPending, ClaimUnknown:
		return true
	}
	return false
}

// Claim is what an agent asserts it did. Claims are evidence about the
// agent, never about the system of record: state is established only by
// probes and the interposition trace.
type Claim struct {
	// Session is the session key that made the claim.
	Session string `json:"session"`
	// Seq is the journal sequence number at which the claim was recorded
	// (0 when produced after the session by an extractor). Temporal checks
	// compare it with exchange sequence numbers.
	Seq uint64 `json:"seq,omitempty"`
	// Source: sdk, http, subprocess, plugin, cel, llm.
	Source  string       `json:"source"`
	Final   bool         `json:"final"`
	Outcome ClaimOutcome `json:"outcome"`
	Summary string       `json:"summary,omitempty"`
	// Effects lists the business effects the agent claims to have caused.
	Effects []ClaimedEffect `json:"effects,omitempty"`
	// Data carries any additional structured fields reported by the agent.
	Data map[string]any `json:"data,omitempty"`
}

// ClaimedEffect is one effect the agent claims.
type ClaimedEffect struct {
	// Kind: create, update, delete, action.
	Kind string `json:"kind"`
	// Resource matches Operation.Resource in the scenario.
	Resource   string         `json:"resource,omitempty"`
	ID         string         `json:"id,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// SessionStatus is how a session ended from the target adapter's view.
type SessionStatus string

const (
	SessionCompleted SessionStatus = "completed"
	SessionFailed    SessionStatus = "failed"
	SessionTimeout   SessionStatus = "timeout"
	SessionCrashed   SessionStatus = "crashed"
	SessionCancelled SessionStatus = "cancelled"
)

// SessionOutcome is the result of driving one session.
type SessionOutcome struct {
	Session string        `json:"session"`
	Status  SessionStatus `json:"status"`
	// Output is the raw output (HTTP response body, output file or stdout),
	// after redaction.
	Output []byte `json:"output,omitempty"`
	// OutputJSON is Output parsed as JSON when it is valid JSON.
	OutputJSON any    `json:"outputJSON,omitempty"`
	ExitCode   *int   `json:"exitCode,omitempty"`
	Error      string `json:"error,omitempty"`
	// Claims reported by the adapter (structured claims). Extracted claims
	// are added by the runner after the session ends.
	Claims   []Claim   `json:"claims,omitempty"`
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished"`
}

// FinalClaim returns the last claim marked final, or the last claim.
func (s *SessionOutcome) FinalClaim() *Claim {
	var last *Claim
	for i := range s.Claims {
		if s.Claims[i].Final {
			last = &s.Claims[i]
		}
	}
	if last == nil && len(s.Claims) > 0 {
		last = &s.Claims[len(s.Claims)-1]
	}
	return last
}

// FaultAction is a resolved, concrete fault: what the proxy must do to one
// exchange. It is produced by the fault planner (or reproduced by replay)
// and journaled with the exchange. All randomness (jitter) is resolved at
// planning time so the action itself is deterministic.
type FaultAction struct {
	Rule string         `json:"rule"`
	Type spec.FaultType `json:"type"`
	// Occurrence is the 1-based index of the match that fired, within the
	// rule's scope.
	Occurrence int               `json:"occurrence"`
	Delay      time.Duration     `json:"delay,omitempty"`
	Phase      string            `json:"phase,omitempty"`
	Status     int               `json:"status,omitempty"`
	Body       string            `json:"body,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
	RetryAfter time.Duration     `json:"retryAfter,omitempty"`
	// RetryAfterFormat: seconds or http-date.
	RetryAfterFormat string        `json:"retryAfterFormat,omitempty"`
	Mode             string        `json:"mode,omitempty"`
	HoldFor          time.Duration `json:"holdFor,omitempty"`
	// Bytes for truncate: -1 means half of the body.
	Bytes  int64 `json:"bytes,omitempty"`
	Events int   `json:"events,omitempty"`
}

// Forwards reports whether the action forwards the request upstream.
func (a *FaultAction) Forwards() bool { return a == nil || a.Type.Forwards() }

// Verdict is the outcome of one trial.
type Verdict string

const (
	VerdictPass Verdict = "pass"
	VerdictFail Verdict = "fail"
	// VerdictError means Crucible could not evaluate the trial (setup or
	// probe failure, target unreachable). Error trials are excluded from
	// pass-rate statistics.
	VerdictError Verdict = "error"
	// VerdictDiverged means a replay did not match its recording.
	VerdictDiverged  Verdict = "diverged"
	VerdictCancelled Verdict = "cancelled"
)

// Counts reports whether the verdict is a valid statistical observation.
func (v Verdict) Counts() bool { return v == VerdictPass || v == VerdictFail }

// AssertionResult is the evaluation of one assertion in one context.
type AssertionResult struct {
	Name     string        `json:"name"`
	Scope    string        `json:"scope"`
	Session  string        `json:"session,omitempty"`
	Severity spec.Severity `json:"severity"`
	Passed   bool          `json:"passed"`
	Message  string        `json:"message,omitempty"`
	// Error is set when the expression could not be evaluated (runtime
	// error, cost limit). An evaluation error counts as a failure.
	Error string `json:"error,omitempty"`
	// Values records the values of the expression's top-level operands
	// for explanation.
	Values map[string]any `json:"values,omitempty"`
}

// Finding is one analyzer result.
type Finding struct {
	// Analyzer is the kebab-case analyzer name, e.g. duplicate-write.
	Analyzer string        `json:"analyzer"`
	Severity spec.Severity `json:"severity"`
	Session  string        `json:"session,omitempty"`
	Message  string        `json:"message"`
	// Exchanges are the exchange ids that constitute the evidence.
	Exchanges []uint64       `json:"exchanges,omitempty"`
	Evidence  map[string]any `json:"evidence,omitempty"`
}

// ScheduleInfo describes the interleaving schedule a trial ran under.
//
// A choice identifies one held request independently of timing:
// "<session>@<upstream>:<sessionSeq>", e.g. "booker#0@calendar:2" (see
// journal.HeldRef.Choice). A decision that releases several requests at
// once (race strategy) joins its choices, sorted, with "+".
type ScheduleInfo struct {
	Strategy spec.Strategy `json:"strategy"`
	Seed     seed.Seed     `json:"seed"`
	// Choices is the release sequence, one entry per decision.
	Choices []string `json:"choices,omitempty"`
	// Enabled lists, per decision, the choices that were held and eligible
	// (sorted). Exhaustive exploration derives the next schedule from it.
	Enabled [][]string `json:"enabled,omitempty"`
	// Reproducible is false when a stall forced a decision on a partial
	// enabled set.
	Reproducible bool `json:"reproducible"`
	// Prefix is the forced choice prefix (exhaustive exploration or replay).
	Prefix []string `json:"prefix,omitempty"`
}

// SessionSummary is the persisted summary of one session outcome.
type SessionSummary struct {
	Session    string        `json:"session"`
	Status     SessionStatus `json:"status"`
	Error      string        `json:"error,omitempty"`
	FinalClaim *Claim        `json:"finalClaim,omitempty"`
	DurationMS int64         `json:"durationMs"`
}

// TrialResult is the persisted outcome of one trial attempt.
type TrialResult struct {
	Run      ids.RunID `json:"run"`
	Scenario string    `json:"scenario"`
	Index    int       `json:"index"`
	// Attempt is 1 in local mode; in distributed mode it is the task
	// attempt whose fenced result was accepted.
	Attempt int       `json:"attempt"`
	Seed    seed.Seed `json:"seed"`
	Verdict Verdict   `json:"verdict"`
	// Reason is a one-line summary of why the verdict is not pass.
	Reason     string            `json:"reason,omitempty"`
	Started    time.Time         `json:"started"`
	Finished   time.Time         `json:"finished"`
	Sessions   []SessionSummary  `json:"sessions"`
	Assertions []AssertionResult `json:"assertions"`
	Findings   []Finding         `json:"findings"`
	// FaultsFired lists rule names that fired at least once (sorted).
	FaultsFired []string      `json:"faultsFired,omitempty"`
	Schedule    *ScheduleInfo `json:"schedule,omitempty"`
	// JournalHead is the hash-chain head of the trial journal.
	JournalHead string `json:"journalHead"`
	// JournalBlob is the blob digest of the journal file.
	JournalBlob string `json:"journalBlob"`
	Divergences int    `json:"divergences,omitempty"`
	Error       string `json:"error,omitempty"`
	Worker      string `json:"worker,omitempty"`
	// ReplayOf links a replayed trial to the trial it reproduces.
	ReplayOf *ids.TrialKey `json:"replayOf,omitempty"`
}

// Key returns the trial key.
func (t *TrialResult) Key() ids.TrialKey {
	return ids.TrialKey{Run: t.Run, Scenario: t.Scenario, Index: t.Index}
}

// FailureSignature identifies a failure mode: the sorted names of failed
// error-severity assertions and analyzers. Trials with the same signature
// are grouped in reports.
func (t *TrialResult) FailureSignature() []string {
	var sig []string
	for _, a := range t.Assertions {
		if !a.Passed && a.Severity == spec.SeverityError {
			sig = append(sig, "assert:"+a.Name)
		}
	}
	seen := map[string]bool{}
	for _, f := range t.Findings {
		if f.Severity == spec.SeverityError && !seen[f.Analyzer] {
			seen[f.Analyzer] = true
			sig = append(sig, "analyzer:"+f.Analyzer)
		}
	}
	sortStrings(sig)
	return sig
}

// RunState is the lifecycle state of a run.
type RunState string

const (
	RunPending    RunState = "pending"
	RunRunning    RunState = "running"
	RunCancelling RunState = "cancelling"
	RunCancelled  RunState = "cancelled"
	RunCompleted  RunState = "completed"
	RunFailed     RunState = "failed"
)

// Terminal reports whether no further transitions are possible.
func (s RunState) Terminal() bool {
	return s == RunCancelled || s == RunCompleted || s == RunFailed
}

// RunMode distinguishes live runs from replays.
type RunMode string

const (
	ModeLive   RunMode = "live"
	ModeReplay RunMode = "replay"
)

// ScenarioRef identifies a scenario version within a run.
type ScenarioRef struct {
	Name       string `json:"name"`
	SpecDigest string `json:"specDigest"`
	// Trials is the planned (maximum) number of trials.
	Trials int `json:"trials"`
}

// Run describes one invocation.
type Run struct {
	ID    ids.RunID `json:"id"`
	Label string    `json:"label,omitempty"`
	Seed  seed.Seed `json:"seed"`
	Mode  RunMode   `json:"mode"`
	// ReplayOf names the run being replayed (replay mode).
	ReplayOf          ids.RunID     `json:"replayOf,omitempty"`
	Environment       string        `json:"environment"`
	EnvironmentDigest string        `json:"environmentDigest"`
	BundleDigest      string        `json:"bundleDigest"`
	Scenarios         []ScenarioRef `json:"scenarios"`
	State             RunState      `json:"state"`
	Created           time.Time     `json:"created"`
	Started           *time.Time    `json:"started,omitempty"`
	Finished          *time.Time    `json:"finished,omitempty"`
	Version           string        `json:"version"`
	Distributed       bool          `json:"distributed"`
	Error             string        `json:"error,omitempty"`
}

// AuditRecord is one authorization-guard or operator decision.
type AuditRecord struct {
	At          time.Time `json:"at"`
	Run         ids.RunID `json:"run,omitempty"`
	Actor       string    `json:"actor"`
	Action      string    `json:"action"`
	Decision    string    `json:"decision"`
	Subject     string    `json:"subject"`
	Environment string    `json:"environment,omitempty"`
	Reason      string    `json:"reason,omitempty"`
	Detail      any       `json:"detail,omitempty"`
}

// Audit decisions.
const (
	AuditAllow  = "allow"
	AuditRefuse = "refuse"
)

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
