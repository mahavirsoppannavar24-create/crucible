// Package ids defines identifiers for runs, trials, sessions and workers.
//
// Identifiers that must be stable across a recording and its replay (session
// keys, trial keys) are derived from scenario structure, never from random
// state. Only run and worker identifiers carry randomness.
package ids

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// RunID identifies one invocation of the runner. Format:
// "20261210T161900Z-7f3a9c21" (UTC timestamp, 8 hex chars of entropy), which
// sorts chronologically and is safe as a directory name.
type RunID string

var runIDPattern = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$`)

// NewRunID creates a run identifier from the given time and entropy source.
// Passing crypto/rand.Reader is the normal case; tests pass a fixed reader.
func NewRunID(now time.Time, entropy io.Reader) (RunID, error) {
	var b [4]byte
	if _, err := io.ReadFull(entropy, b[:]); err != nil {
		return "", fmt.Errorf("ids: read entropy: %w", err)
	}
	return RunID(now.UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b[:])), nil
}

// MustNewRunID is NewRunID with crypto/rand and the current time.
func MustNewRunID() RunID {
	id, err := NewRunID(time.Now(), rand.Reader)
	if err != nil {
		panic(err)
	}
	return id
}

// ParseRunID validates s as a RunID.
func ParseRunID(s string) (RunID, error) {
	if !runIDPattern.MatchString(s) {
		return "", fmt.Errorf("ids: %q is not a run id (want YYYYMMDDTHHMMSSZ-xxxxxxxx)", s)
	}
	return RunID(s), nil
}

func (r RunID) String() string { return string(r) }

// namePattern constrains scenario, session, upstream, probe, fault, operation
// and assertion names. Names appear in file paths, journal keys and CEL map
// keys, so they are restricted to a portable subset.
var namePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9_.-]{0,62}[a-z0-9])?$`)

// ValidName reports whether s is a valid object name.
func ValidName(s string) bool { return namePattern.MatchString(s) }

// NameRule describes the naming rule for error messages.
const NameRule = "1-64 characters of lowercase letters, digits, '-', '_' or '.', starting and ending with a letter or digit"

// TrialKey identifies one trial of one scenario within a run. It is stable
// across attempts of the same trial (distributed re-execution).
type TrialKey struct {
	Run      RunID  `json:"run"`
	Scenario string `json:"scenario"`
	Index    int    `json:"index"`
}

func (k TrialKey) String() string {
	return fmt.Sprintf("%s/%s/%d", k.Run, k.Scenario, k.Index)
}

// ParseTrialKey parses the String form of a TrialKey.
func ParseTrialKey(s string) (TrialKey, error) {
	parts := strings.Split(s, "/")
	if len(parts) != 3 {
		return TrialKey{}, fmt.Errorf("ids: %q is not a trial key (want run/scenario/index)", s)
	}
	run, err := ParseRunID(parts[0])
	if err != nil {
		return TrialKey{}, err
	}
	idx, err := strconv.Atoi(parts[2])
	if err != nil || idx < 0 {
		return TrialKey{}, fmt.Errorf("ids: %q has an invalid trial index", s)
	}
	return TrialKey{Run: run, Scenario: parts[1], Index: idx}, nil
}

// SessionKey identifies one agent session within a trial: the scenario's
// session name plus a replica index, e.g. "booker#1". Session keys are the
// join key between a recording and its replay, so they never contain
// run-specific data.
type SessionKey string

// NewSessionKey builds the key for replica r of session name.
func NewSessionKey(name string, replica int) SessionKey {
	return SessionKey(name + "#" + strconv.Itoa(replica))
}

// Split returns the session name and replica index.
func (k SessionKey) Split() (name string, replica int, err error) {
	i := strings.LastIndexByte(string(k), '#')
	if i <= 0 {
		return "", 0, fmt.Errorf("ids: %q is not a session key (want name#replica)", string(k))
	}
	replica, err = strconv.Atoi(string(k)[i+1:])
	if err != nil || replica < 0 {
		return "", 0, fmt.Errorf("ids: %q has an invalid replica index", string(k))
	}
	return string(k)[:i], replica, nil
}

func (k SessionKey) String() string { return string(k) }

// WorkerID identifies a distributed worker process: host, pid and entropy.
type WorkerID string

// NewWorkerID builds a worker identifier for the current process.
func NewWorkerID(entropy io.Reader) (WorkerID, error) {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}
	var b [3]byte
	if _, err := io.ReadFull(entropy, b[:]); err != nil {
		return "", fmt.Errorf("ids: read entropy: %w", err)
	}
	return WorkerID(fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))), nil
}
