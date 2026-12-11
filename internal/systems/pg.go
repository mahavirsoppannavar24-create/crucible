package systems

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/secret"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
)

const (
	// poolSize is the number of connections per database. Probes and steps
	// of concurrent trials share the pool; four is plenty for statements that
	// each run for milliseconds.
	poolSize = 4
	// maxRows bounds one probe result. A probe that needs more is almost
	// certainly missing a WHERE clause, and its snapshot would be stored in
	// full in the journal.
	maxRows = 100_000
)

// database is one system of record reached over SQL.
type database struct {
	name string
	pool *pgxpool.Pool
	// dsn is kept only to scrub it from error text.
	dsn string
}

// openDatabase creates the pool of one declared database. Connections are
// established lazily, so an unreachable database fails the probe or step that
// needs it rather than the whole run.
func openDatabase(ctx context.Context, d *spec.Database, secrets secret.Provider) (*database, error) {
	switch d.Driver {
	case "", "postgres":
	default:
		return nil, errs.Newf(errs.KindInvalidSpec, "systems.open", "database %q: driver %q is not supported", d.Name, d.Driver).
			WithHint(`the only supported driver is "postgres"`)
	}
	dsn, err := secret.Expand(ctx, secrets, d.DSN)
	if err != nil {
		return nil, errs.Wrap(errs.KindConfig, "systems.open", err, fmt.Sprintf("database %q: cannot resolve the dsn", d.Name))
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, &errs.Error{Kind: errs.KindConfig, Op: "systems.open", Subject: d.Name, Msg: "invalid dsn: " + scrub(err.Error(), dsn),
			Hint: "use a libpq URL such as postgres://user:password@host:5432/dbname?sslmode=require"}
	}
	cfg.MaxConns = poolSize
	cfg.MinConns = 0
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = 10 * time.Second
	}
	if _, ok := cfg.ConnConfig.RuntimeParams["application_name"]; !ok {
		cfg.ConnConfig.RuntimeParams["application_name"] = "crucible"
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, &errs.Error{Kind: errs.KindConfig, Op: "systems.open", Subject: d.Name, Msg: "cannot create the connection pool: " + scrub(err.Error(), dsn)}
	}
	return &database{name: d.Name, pool: pool, dsn: dsn}, nil
}

// scrub removes the DSN, and the password inside it, from text.
func scrub(s, dsn string) string {
	if dsn == "" {
		return s
	}
	s = strings.ReplaceAll(s, dsn, "[dsn]")
	if cfg, err := pgconn.ParseConfig(dsn); err == nil && cfg.Password != "" {
		s = strings.ReplaceAll(s, cfg.Password, "[password]")
	}
	return s
}

// fail classifies a database error. Cancellation and deadlines keep their
// own kinds (errs.Wrap does that); everything else is a probe failure, with
// the server's message and SQLSTATE but never the DSN.
func (d *database) fail(op, what string, err error) error {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		msg := fmt.Sprintf("%s: %s (SQLSTATE %s)", what, pe.Message, pe.Code)
		if pe.Detail != "" {
			msg += ": " + pe.Detail
		}
		return &errs.Error{Kind: errs.KindProbe, Op: op, Subject: d.name, Msg: msg}
	}
	return errs.Wrap(errs.KindProbe, op, scrubbed{scrub(err.Error(), d.dsn), err}, what+" (database "+d.name+")")
}

// scrubbed is an error whose text has been cleaned but whose chain is intact,
// so that errors.Is(err, context.DeadlineExceeded) still holds.
type scrubbed struct {
	msg string
	err error
}

func (e scrubbed) Error() string { return e.msg }
func (e scrubbed) Unwrap() error { return e.err }

// query runs q in a READ ONLY transaction and returns its rows, each a map
// from column name to normalized value.
func (d *database) query(ctx context.Context, q string, args []any) ([]state.Row, error) {
	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, d.fail("systems.sql", "cannot begin a read-only transaction", err)
	}
	// The transaction is never committed: a probe has nothing to keep, and
	// rolling back also covers every failure path below.
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rctx)
	}()
	rows, err := tx.Query(ctx, q, args...)
	if err != nil {
		return nil, d.fail("systems.sql", "query failed", err)
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	names := make([]string, len(fields))
	seen := make(map[string]bool, len(fields))
	for i, f := range fields {
		if seen[f.Name] {
			rows.Close()
			return nil, errs.Newf(errs.KindProbe, "systems.sql", "database %s: the query returns the column name %q more than once; alias the columns so that each name is unique", d.name, f.Name)
		}
		seen[f.Name] = true
		names[i] = f.Name
	}
	out := []state.Row{}
	for rows.Next() {
		if len(out) >= maxRows {
			return nil, errs.Newf(errs.KindProbe, "systems.sql", "database %s: the query returns more than %d rows", d.name, maxRows).
				WithHint("narrow the probe query with a WHERE clause")
		}
		vals, err := rows.Values()
		if err != nil {
			return nil, d.fail("systems.sql", "cannot decode a row", err)
		}
		row := make(state.Row, len(vals))
		for i, v := range vals {
			row[names[i]] = pgValue(v)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, d.fail("systems.sql", "reading rows failed", err)
	}
	rows.Close()
	return state.NormalizeRows(out), nil
}

// exec runs one statement in a transaction and commits it. Without
// arguments the simple protocol is used, so that a step may contain several
// statements (a seed script); with arguments the usual single statement
// applies.
func (d *database) exec(ctx context.Context, stmt string, args []any) (int64, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return 0, d.fail("systems.sql", "cannot begin a transaction", err)
	}
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rctx) // no-op after Commit
	}()
	var tag pgconn.CommandTag
	if len(args) == 0 {
		tag, err = tx.Exec(ctx, stmt, pgx.QueryExecModeSimpleProtocol)
	} else {
		tag, err = tx.Exec(ctx, stmt, args...)
	}
	if err != nil {
		return 0, d.fail("systems.sql", "statement failed", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, d.fail("systems.sql", "commit failed", err)
	}
	return tag.RowsAffected(), nil
}

func (d *database) close() { d.pool.Close() }

// sqlArgs converts templated spec arguments into driver arguments. Integral
// floats (what JSON decoding yields for 3) become int64 so that integer
// columns accept them.
func sqlArgs(args []any) []any {
	out := make([]any, len(args))
	for i, a := range args {
		out[i] = state.Normalize(a)
	}
	return out
}

// pgValue converts a value decoded by pgx into the JSON-compatible set.
// Normalize handles the common types; this covers those pgx decodes into
// structs or fixed arrays.
func pgValue(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case [16]byte: // uuid
		return uuidString(x)
	case pgtype.Numeric:
		return numericValue(x)
	case *pgtype.Numeric:
		if x == nil {
			return nil
		}
		return numericValue(*x)
	case pgtype.Time:
		if !x.Valid {
			return nil
		}
		d := time.Duration(x.Microseconds) * time.Microsecond
		return fmt.Sprintf("%02d:%02d:%02d.%06d", int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60, x.Microseconds%1_000_000)
	case pgtype.Interval:
		if !x.Valid {
			return nil
		}
		return fmt.Sprintf("%d months %d days %d microseconds", x.Months, x.Days, x.Microseconds)
	case pgtype.InfinityModifier:
		return x.String()
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = pgValue(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = pgValue(e)
		}
		return out
	}
	return state.Normalize(v)
}

func uuidString(b [16]byte) string {
	const hexd = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, c := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hexd[c>>4], hexd[c&15])
	}
	return string(out)
}

// numericValue renders a numeric as int64 or float64 when that is exact to
// the precision of a float64 (at most 15 significant digits), and as its
// decimal string otherwise. A string keeps the value exact for equality
// checks; a float would silently round it.
func numericValue(n pgtype.Numeric) any {
	switch {
	case !n.Valid:
		return nil
	case n.NaN:
		return "NaN"
	case n.InfinityModifier == pgtype.Infinity:
		return "Infinity"
	case n.InfinityModifier == pgtype.NegativeInfinity:
		return "-Infinity"
	}
	b, err := n.MarshalJSON()
	if err != nil {
		return fmt.Sprint(n)
	}
	s := string(b)
	digits := 0
	for _, c := range s {
		if c >= '0' && c <= '9' {
			digits++
		}
	}
	if digits > 15 {
		return s
	}
	return state.Normalize(json.Number(s))
}
