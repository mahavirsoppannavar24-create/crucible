// Package testkit provides test doubles and fixtures shared by Crucible's
// package tests: an in-memory blob store, a controllable clock, an identity
// redactor, an in-memory journal, a builder for synthetic trial journals, a
// PostgreSQL database-per-test helper, and a calendar service that behaves
// like a system of record (including a configurable check-then-insert race).
//
// Nothing in this package may be imported by non-test code.
package testkit

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/state"
)

// MemBlobs is an in-memory journal.BlobStore.
type MemBlobs struct {
	mu sync.Mutex
	m  map[string][]byte
}

// NewMemBlobs returns an empty store.
func NewMemBlobs() *MemBlobs { return &MemBlobs{m: map[string][]byte{}} }

// Put stores data and returns its digest.
func (b *MemBlobs) Put(_ context.Context, data []byte) (string, error) {
	d := journal.Digest(data)
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.m[d]; !ok {
		b.m[d] = append([]byte(nil), data...)
	}
	return d, nil
}

// Get returns a copy of the blob.
func (b *MemBlobs) Get(_ context.Context, digest string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.m[digest]
	if !ok {
		return nil, fmt.Errorf("testkit: blob %s not found", digest)
	}
	return append([]byte(nil), data...), nil
}

// Has reports whether the blob exists.
func (b *MemBlobs) Has(_ context.Context, digest string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.m[digest]
	return ok, nil
}

// Len returns the number of stored blobs.
func (b *MemBlobs) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.m)
}

// Digests returns all stored digests.
func (b *MemBlobs) Digests() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]string, 0, len(b.m))
	for d := range b.m {
		out = append(out, d)
	}
	return out
}

// FakeClock is a manually advanced journal.Clock.
type FakeClock struct {
	mu  sync.Mutex
	now time.Time
}

// NewFakeClock starts at t.
func NewFakeClock(t time.Time) *FakeClock { return &FakeClock{now: t} }

// Now returns the current fake time.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward.
func (c *FakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// Set sets the clock.
func (c *FakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// NopRedactor is a journal.Redactor that changes nothing.
type NopRedactor struct{}

// Header returns h unchanged.
func (NopRedactor) Header(h http.Header) http.Header { return h }

// Body returns b unchanged.
func (NopRedactor) Body(_ string, b []byte) ([]byte, bool) { return b, false }

// Text returns s unchanged.
func (NopRedactor) Text(s string) string { return s }

// Rows returns rows unchanged.
func (NopRedactor) Rows(rows []state.Row) []state.Row { return rows }

// Epoch is the fixed wall-clock origin used by fixtures.
var Epoch = time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
