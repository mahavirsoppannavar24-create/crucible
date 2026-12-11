package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// txRetryBudget bounds how long a transaction that PostgreSQL aborted to
// preserve serializability is retried. The bound is a duration because a
// retry cannot succeed before the conflicting transaction has finished
// committing: while that transaction is inside COMMIT (waiting for its WAL
// flush, for example) PostgreSQL fails every new attempt on its first write.
// A bound on the number of attempts would be used up within one slow commit.
const txRetryBudget = 3 * time.Second

// txRetryMaxPause caps the pause between two attempts.
const txRetryMaxPause = 100 * time.Millisecond

// errSerialization is returned when a transaction kept failing with
// serialization conflicts for txRetryBudget; the API answers 503 with
// Retry-After.
var errSerialization = errors.New("could not serialize access after repeated conflicts")

// event is the wire and storage representation of a calendar event.
type event struct {
	ID       string    `json:"id"`
	Calendar string    `json:"calendar"`
	Summary  string    `json:"summary"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	Version  int64     `json:"version"`
}

// etag is the strong validator of an event representation.
func (e event) etag() string { return fmt.Sprintf(`"v%d"`, e.Version) }

// outcome is a fully decided HTTP response. Outcomes that depend on the
// stored state (201, 409) are what Idempotency-Key replays.
type outcome struct {
	Status  int
	Headers map[string]string
	Body    []byte
}

func jsonOutcome(status int, v any, headers map[string]string) outcome {
	body, err := json.Marshal(v)
	if err != nil {
		// Only our own types are marshalled here, so this is a programming error.
		panic(fmt.Sprintf("calendar: marshal response: %v", err))
	}
	h := map[string]string{"Content-Type": "application/json"}
	for k, v := range headers {
		h[k] = v
	}
	return outcome{Status: status, Headers: h, Body: body}
}

func errorOutcome(status int, msg string) outcome {
	return jsonOutcome(status, map[string]string{"error": msg}, nil)
}

type store struct {
	pool *pgxpool.Pool

	// Test seams. In production iso is empty (SERIALIZABLE) and afterCheck is
	// nil. Tests lower the isolation level to show that the race they probe
	// is real, and use afterCheck to hold a transaction between its check
	// and its write so that competing requests overlap deterministically.
	iso        pgx.TxIsoLevel
	afterCheck func()
}

// retryable reports whether err means "run the whole transaction again":
// serialization failure, deadlock, or losing the race to insert an
// idempotency key (the retry then finds the winner's stored response).
func retryable(err error) bool {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return false
	}
	switch pg.Code {
	case "40001", "40P01":
		return true
	case "23505":
		return pg.ConstraintName == "idempotency_keys_pkey"
	}
	return false
}

// inTx runs fn in a SERIALIZABLE transaction and retries it from the start
// when PostgreSQL aborts it to keep the schedule serializable. fn must be
// free of side effects outside the transaction.
func (s *store) inTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	return retry(ctx, txRetryBudget, func() error { return s.once(ctx, fn) })
}

// retry calls attempt until it succeeds, fails with an error that is not
// retryable, or the next pause would end after budget has elapsed.
func retry(ctx context.Context, budget time.Duration, attempt func() error) error {
	deadline := time.Now().Add(budget)
	var last error
	for n := 0; ; n++ {
		err := attempt()
		if err == nil || !retryable(err) {
			return err
		}
		last = err
		// Jittered pause that doubles up to txRetryMaxPause, so that
		// competing transactions do not collide again in lockstep and a
		// slow commit is waited for without a burst of failing attempts.
		ceiling := min(txRetryMaxPause, 2*time.Millisecond<<min(n, 16))
		pause := ceiling/2 + rand.N(ceiling/2+1)
		if time.Now().Add(pause).After(deadline) {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
	return fmt.Errorf("%w: %v", errSerialization, last)
}

func (s *store) once(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: s.isolation()})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	// Serialization failures can surface at COMMIT as well.
	return tx.Commit(ctx)
}

func (s *store) isolation() pgx.TxIsoLevel {
	if s.iso != "" {
		return s.iso
	}
	return pgx.Serializable
}

const eventColumns = "id, calendar, summary, start_at, end_at, version"

func scanEvent(row pgx.Row) (event, error) {
	var e event
	if err := row.Scan(&e.ID, &e.Calendar, &e.Summary, &e.Start, &e.End, &e.Version); err != nil {
		return event{}, err
	}
	e.Start, e.End = e.Start.UTC(), e.End.UTC()
	return e, nil
}

func (s *store) ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// putCalendar creates the calendar, or resets it: events and stored
// idempotency keys are removed so a test starts from a known state.
func (s *store) putCalendar(ctx context.Context, name, tz string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `INSERT INTO calendars (name, time_zone) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET time_zone = EXCLUDED.time_zone`, name, tz); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM events WHERE calendar = $1", name); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "DELETE FROM idempotency_keys WHERE calendar = $1", name); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *store) deleteCalendar(ctx context.Context, name string) (bool, error) {
	tag, err := s.pool.Exec(ctx, "DELETE FROM calendars WHERE name = $1", name)
	return tag.RowsAffected() == 1, err
}

func (s *store) getCalendarTZ(ctx context.Context, name string) (string, bool, error) {
	var tz string
	err := s.pool.QueryRow(ctx, "SELECT time_zone FROM calendars WHERE name = $1", name).Scan(&tz)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return tz, err == nil, err
}

// listEvents returns events ordered by start then id. A zero from/to leaves
// that side unbounded; otherwise events overlapping [from, to) are returned.
// ok is false when the calendar does not exist.
func (s *store) listEvents(ctx context.Context, cal string, from, to time.Time) (items []event, ok bool, err error) {
	if _, found, err := s.getCalendarTZ(ctx, cal); err != nil || !found {
		return nil, false, err
	}
	rows, err := s.pool.Query(ctx, `SELECT `+eventColumns+` FROM events
		WHERE calendar = $1
		  AND ($2::timestamptz IS NULL OR end_at > $2)
		  AND ($3::timestamptz IS NULL OR start_at < $3)
		ORDER BY start_at, id`, cal, nullTime(from), nullTime(to))
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	items = []event{}
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, false, err
		}
		items = append(items, e)
	}
	return items, true, rows.Err()
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func (s *store) getEvent(ctx context.Context, cal, id string) (event, bool, error) {
	e, err := scanEvent(s.pool.QueryRow(ctx, "SELECT "+eventColumns+" FROM events WHERE calendar = $1 AND id = $2", cal, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return event{}, false, nil
	}
	return e, err == nil, err
}

// slotBusy reports whether any event other than exclude overlaps [start, end).
// Back-to-back events (one ends exactly when the next starts) do not overlap.
func slotBusy(ctx context.Context, tx pgx.Tx, cal string, start, end time.Time, exclude string) (bool, error) {
	var busy bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM events WHERE calendar = $1 AND start_at < $3 AND end_at > $2 AND id <> $4)`,
		cal, start, end, exclude).Scan(&busy)
	return busy, err
}

// createRequest is the body of POST /v1/calendars/{cal}/events.
type createRequest struct {
	Summary    string    `json:"summary"`
	Start      time.Time `json:"start"`
	End        time.Time `json:"end"`
	IfSlotFree bool      `json:"ifSlotFree"`
}

// fingerprint identifies the semantic content of a request, so that reusing
// an Idempotency-Key with a different request can be told apart from a retry.
func (r createRequest) fingerprint() string {
	b, _ := json.Marshal(struct {
		S string `json:"s"`
		A int64  `json:"a"`
		B int64  `json:"b"`
		F bool   `json:"f"`
	}{r.Summary, r.Start.UnixMicro(), r.End.UnixMicro(), r.IfSlotFree})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// createEvent creates an event. With ifSlotFree the overlap check and the
// insert happen in one SERIALIZABLE transaction: two concurrent requests for
// the same slot cannot both succeed, because PostgreSQL aborts one of them
// and the retry observes the other's row. With an idempotency key, the stored
// response is written in the same transaction as the event, so a replay can
// never observe a key without its effect or an effect without its key.
func (s *store) createEvent(ctx context.Context, cal, key string, req createRequest) (outcome, error) {
	var out outcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		out = outcome{}
		if key != "" {
			prev, found, err := loadIdempotent(ctx, tx, cal, key)
			if err != nil {
				return err
			}
			if found {
				if prev.hash != req.fingerprint() {
					out = errorOutcome(http.StatusUnprocessableEntity, "Idempotency-Key was already used with a different request")
					return nil
				}
				prev.outcome.Headers["Idempotent-Replayed"] = "true"
				out = prev.outcome
				return nil
			}
		}
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM calendars WHERE name = $1)", cal).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			out = errorOutcome(http.StatusNotFound, "calendar not found")
			return nil
		}
		if req.IfSlotFree {
			busy, err := slotBusy(ctx, tx, cal, req.Start, req.End, "")
			if err != nil {
				return err
			}
			if busy {
				out = errorOutcome(http.StatusConflict, "slot is not free")
				return storeIdempotent(ctx, tx, cal, key, req.fingerprint(), out)
			}
		}
		if s.afterCheck != nil {
			s.afterCheck()
		}
		ev, err := scanEvent(tx.QueryRow(ctx, `INSERT INTO events (calendar, summary, start_at, end_at)
			VALUES ($1, $2, $3, $4) RETURNING `+eventColumns, cal, req.Summary, req.Start, req.End))
		if err != nil {
			return err
		}
		out = jsonOutcome(http.StatusCreated, ev, map[string]string{
			"ETag":     ev.etag(),
			"Location": fmt.Sprintf("/v1/calendars/%s/events/%s", cal, ev.ID),
		})
		return storeIdempotent(ctx, tx, cal, key, req.fingerprint(), out)
	})
	return out, err
}

type storedResponse struct {
	hash    string
	outcome outcome
}

func loadIdempotent(ctx context.Context, tx pgx.Tx, cal, key string) (storedResponse, bool, error) {
	var (
		sr      storedResponse
		headers []byte
	)
	err := tx.QueryRow(ctx, "SELECT request_hash, status, headers, body FROM idempotency_keys WHERE calendar = $1 AND key = $2",
		cal, key).Scan(&sr.hash, &sr.outcome.Status, &headers, &sr.outcome.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return storedResponse{}, false, nil
	}
	if err != nil {
		return storedResponse{}, false, err
	}
	if err := json.Unmarshal(headers, &sr.outcome.Headers); err != nil {
		return storedResponse{}, false, fmt.Errorf("stored idempotency headers: %w", err)
	}
	return sr, true, nil
}

// storeIdempotent records a decided response under key. Only responses that
// reflect committed state are stored (201 and 409); validation failures and
// transient errors are not, so they can be retried with the same key.
func storeIdempotent(ctx context.Context, tx pgx.Tx, cal, key, hash string, out outcome) error {
	if key == "" {
		return nil
	}
	headers, err := json.Marshal(out.Headers)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO idempotency_keys (calendar, key, request_hash, status, headers, body)
		VALUES ($1, $2, $3, $4, $5, $6)`, cal, key, hash, out.Status, headers, out.Body)
	return err
}

// patchRequest is the body of PATCH: a merge patch over summary, start and
// end. IfSlotFree is a control field and is not stored.
type patchRequest struct {
	Summary    *string    `json:"summary"`
	Start      *time.Time `json:"start"`
	End        *time.Time `json:"end"`
	IfSlotFree bool       `json:"ifSlotFree"`
}

func (p patchRequest) empty() bool { return p.Summary == nil && p.Start == nil && p.End == nil }

// precondition is a parsed If-Match header.
type precondition struct {
	present bool
	// tags are strong entity-tags; any matches. star is "If-Match: *".
	tags []string
	star bool
}

func (p precondition) matches(current string) bool {
	if !p.present {
		return true
	}
	if p.star {
		return true
	}
	for _, t := range p.tags {
		if t == current {
			return true
		}
	}
	return false
}

// patchEvent applies a merge patch. If the request carried If-Match, the
// patch is applied only to the exact version the client read (412
// otherwise); without it the patch is applied to whatever is stored, which
// is how concurrent writers silently overwrite each other.
func (s *store) patchEvent(ctx context.Context, cal, id string, pre precondition, p patchRequest) (outcome, error) {
	var out outcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		cur, err := scanEvent(tx.QueryRow(ctx, "SELECT "+eventColumns+" FROM events WHERE calendar = $1 AND id = $2", cal, id))
		if errors.Is(err, pgx.ErrNoRows) {
			out = errorOutcome(http.StatusNotFound, "event not found")
			return nil
		}
		if err != nil {
			return err
		}
		if !pre.matches(cur.etag()) {
			out = jsonOutcome(http.StatusPreconditionFailed, map[string]string{"error": "event was modified; re-read it and retry"},
				map[string]string{"ETag": cur.etag()})
			return nil
		}
		next := cur
		if p.Summary != nil {
			next.Summary = *p.Summary
		}
		if p.Start != nil {
			next.Start = p.Start.UTC()
		}
		if p.End != nil {
			next.End = p.End.UTC()
		}
		if !next.End.After(next.Start) {
			out = errorOutcome(http.StatusBadRequest, "end must be after start")
			return nil
		}
		if p.IfSlotFree && (p.Start != nil || p.End != nil) {
			busy, err := slotBusy(ctx, tx, cal, next.Start, next.End, id)
			if err != nil {
				return err
			}
			if busy {
				out = errorOutcome(http.StatusConflict, "slot is not free")
				return nil
			}
		}
		updated, err := scanEvent(tx.QueryRow(ctx, `UPDATE events
			SET summary = $3, start_at = $4, end_at = $5, version = version + 1, updated_at = now()
			WHERE calendar = $1 AND id = $2 AND version = $6
			RETURNING `+eventColumns, cal, id, next.Summary, next.Start, next.End, cur.Version))
		if err != nil {
			return err
		}
		out = jsonOutcome(http.StatusOK, updated, map[string]string{"ETag": updated.etag()})
		return nil
	})
	return out, err
}

// deleteEvent removes an event, honouring If-Match when given.
func (s *store) deleteEvent(ctx context.Context, cal, id string, pre precondition) (outcome, error) {
	var out outcome
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		cur, err := scanEvent(tx.QueryRow(ctx, "SELECT "+eventColumns+" FROM events WHERE calendar = $1 AND id = $2", cal, id))
		if errors.Is(err, pgx.ErrNoRows) {
			out = errorOutcome(http.StatusNotFound, "event not found")
			return nil
		}
		if err != nil {
			return err
		}
		if !pre.matches(cur.etag()) {
			out = jsonOutcome(http.StatusPreconditionFailed, map[string]string{"error": "event was modified; re-read it and retry"},
				map[string]string{"ETag": cur.etag()})
			return nil
		}
		if _, err := tx.Exec(ctx, "DELETE FROM events WHERE calendar = $1 AND id = $2", cal, id); err != nil {
			return err
		}
		out = outcome{Status: http.StatusNoContent}
		return nil
	})
	return out, err
}

type span struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// freeBusy returns the busy spans overlapping [start, end). ok is false when
// the calendar does not exist.
func (s *store) freeBusy(ctx context.Context, cal string, start, end time.Time) ([]span, bool, error) {
	items, ok, err := s.listEvents(ctx, cal, start, end)
	if err != nil || !ok {
		return nil, ok, err
	}
	busy := make([]span, 0, len(items))
	for _, e := range items {
		busy = append(busy, span{e.Start, e.End})
	}
	return busy, true, nil
}

// reset removes every calendar, event and stored key.
func (s *store) reset(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "TRUNCATE calendars CASCADE")
	return err
}
