// Package state models business state read from systems of record: probe
// snapshots, their rows, and the delta between two snapshots.
//
// Values are normalized to a JSON-compatible set (nil, bool, int64,
// float64, string, []any, map[string]any) before snapshots are stored or
// compared, so an HTTP probe and a SQL probe reading the same record produce
// comparable rows, and CEL sees one consistent type for each value.
package state

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"sort"
	"time"
)

// Phase is when a snapshot was taken.
type Phase string

const (
	Before Phase = "before"
	After  Phase = "after"
)

// Row is one record. Keys are field or column names.
type Row map[string]any

// Snapshot is the result of one probe at one phase.
type Snapshot struct {
	Probe   string    `json:"probe"`
	Phase   Phase     `json:"phase"`
	TakenAt time.Time `json:"takenAt"`
	Key     []string  `json:"key,omitempty"`
	Rows    []Row     `json:"rows"`
}

// Change is a row present in both snapshots with different content.
type Change struct {
	Key    string   `json:"key"`
	Before Row      `json:"before"`
	After  Row      `json:"after"`
	Fields []string `json:"fields"`
}

// Delta is the difference between a before and an after snapshot.
type Delta struct {
	Probe     string   `json:"probe"`
	Added     []Row    `json:"added"`
	Removed   []Row    `json:"removed"`
	Changed   []Change `json:"changed"`
	Unchanged int      `json:"unchanged"`
}

// Empty reports whether nothing changed.
func (d Delta) Empty() bool { return len(d.Added) == 0 && len(d.Removed) == 0 && len(d.Changed) == 0 }

// Diff computes the delta from before to after.
//
// With a key, rows are matched by the canonical encoding of their key
// fields; a key that is missing from a row or duplicated within a snapshot is
// an error, because a silent merge would hide exactly the duplicate records
// verification is looking for. Without a key, rows are compared as a
// multiset of canonical encodings: duplicates are preserved and counted.
// Output order is deterministic (sorted by canonical key or encoding).
func Diff(before, after Snapshot) (Delta, error) {
	d := Delta{Probe: after.Probe, Added: []Row{}, Removed: []Row{}, Changed: []Change{}}
	if before.Probe != "" && after.Probe != "" && before.Probe != after.Probe {
		return d, fmt.Errorf("state: diff of different probes %q and %q", before.Probe, after.Probe)
	}
	key := after.Key
	if len(key) == 0 {
		key = before.Key
	}
	if len(key) > 0 {
		bm, err := index(before.Rows, key, "before")
		if err != nil {
			return d, err
		}
		am, err := index(after.Rows, key, "after")
		if err != nil {
			return d, err
		}
		for _, k := range sortedKeys(am) {
			a := am[k]
			b, ok := bm[k]
			if !ok {
				d.Added = append(d.Added, a)
				continue
			}
			if fields := changedFields(b, a); len(fields) > 0 {
				d.Changed = append(d.Changed, Change{Key: k, Before: b, After: a, Fields: fields})
			} else {
				d.Unchanged++
			}
		}
		for _, k := range sortedKeys(bm) {
			if _, ok := am[k]; !ok {
				d.Removed = append(d.Removed, bm[k])
			}
		}
		return d, nil
	}
	bc := multiset(before.Rows)
	ac := multiset(after.Rows)
	for _, enc := range sortedKeys(ac) {
		e := ac[enc]
		matched := min(e.count, bc[enc].count)
		d.Unchanged += matched
		for i := 0; i < e.count-matched; i++ {
			d.Added = append(d.Added, e.row)
		}
	}
	for _, enc := range sortedKeys(bc) {
		e := bc[enc]
		n := e.count - ac[enc].count
		for i := 0; i < n; i++ {
			d.Removed = append(d.Removed, e.row)
		}
	}
	return d, nil
}

type counted struct {
	row   Row
	count int
}

func multiset(rows []Row) map[string]counted {
	m := map[string]counted{}
	for _, r := range rows {
		enc := Canonical(r)
		c := m[enc]
		c.row = r
		c.count++
		m[enc] = c
	}
	return m
}

func index(rows []Row, key []string, phase string) (map[string]Row, error) {
	m := make(map[string]Row, len(rows))
	for i, r := range rows {
		k, err := RowKey(r, key)
		if err != nil {
			return nil, fmt.Errorf("state: %s row %d: %w", phase, i, err)
		}
		if _, dup := m[k]; dup {
			return nil, fmt.Errorf("state: %s snapshot has two rows with key %s; the probe key does not identify rows uniquely", phase, k)
		}
		m[k] = r
	}
	return m, nil
}

// RowKey returns the canonical encoding of the key fields of r.
func RowKey(r Row, key []string) (string, error) {
	vals := make([]any, len(key))
	for i, f := range key {
		v, ok := r[f]
		if !ok {
			return "", fmt.Errorf("key field %q is missing", f)
		}
		vals[i] = v
	}
	return Canonical(vals), nil
}

func changedFields(b, a Row) []string {
	var fields []string
	seen := map[string]bool{}
	for k, av := range a {
		seen[k] = true
		bv, ok := b[k]
		if !ok || Canonical(av) != Canonical(bv) {
			fields = append(fields, k)
		}
	}
	for k := range b {
		if !seen[k] {
			fields = append(fields, k)
		}
	}
	sort.Strings(fields)
	return fields
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// Canonical returns a deterministic JSON encoding of a normalized value
// (encoding/json sorts map keys).
func Canonical(v any) string {
	b, err := json.Marshal(Normalize(v))
	if err != nil {
		return fmt.Sprintf("%#v", v)
	}
	return string(b)
}

// Normalize converts v into the JSON-compatible value set used for rows:
// integers (including json.Number and big integers that fit) become int64,
// other numbers float64, times RFC 3339 strings in UTC with nanoseconds,
// byte slices base64 strings, and maps/slices are normalized recursively.
// Unknown types are rendered with fmt.Sprint so that nothing is dropped.
func Normalize(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case bool, string, int64:
		return x
	case int:
		return int64(x)
	case int8:
		return int64(x)
	case int16:
		return int64(x)
	case int32:
		return int64(x)
	case uint8:
		return int64(x)
	case uint16:
		return int64(x)
	case uint32:
		return int64(x)
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return int64(x)
		}
		return float64(x)
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x)
		}
		return float64(x)
	case float32:
		return normFloat(float64(x))
	case float64:
		return normFloat(x)
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case *big.Int:
		if x.IsInt64() {
			return x.Int64()
		}
		return x.String()
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case Row:
		return normMap(x)
	case map[string]any:
		return normMap(x)
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = Normalize(e)
		}
		return out
	case []Row:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normMap(e)
		}
		return out
	case fmt.Stringer:
		return x.String()
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		out := make([]any, rv.Len())
		for i := range out {
			out[i] = Normalize(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.Type().Key().Kind() == reflect.String {
			out := make(map[string]any, rv.Len())
			it := rv.MapRange()
			for it.Next() {
				out[it.Key().String()] = Normalize(it.Value().Interface())
			}
			return out
		}
	case reflect.Pointer:
		if rv.IsNil() {
			return nil
		}
		return Normalize(rv.Elem().Interface())
	}
	return fmt.Sprint(v)
}

// normFloat keeps integral floats as int64 so that 3 and 3.0 from two
// different probes compare equal and CEL integer arithmetic applies.
func normFloat(f float64) any {
	if f == math.Trunc(f) && !math.IsInf(f, 0) && math.Abs(f) < 1<<53 {
		return int64(f)
	}
	return f
}

func normMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = Normalize(v)
	}
	return out
}

// NormalizeRows normalizes every row.
func NormalizeRows(rows []Row) []Row {
	out := make([]Row, len(rows))
	for i, r := range rows {
		out[i] = Row(normMap(r))
	}
	return out
}
