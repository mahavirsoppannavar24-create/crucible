package analyze

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/trace"
)

// sessionKeys returns every session key of the trace: declaration order
// first, then sessions seen only in events (sorted).
func sessionKeys(tr *trace.Trace) []string {
	keys := append([]string(nil), tr.SessionKeys...)
	seen := map[string]bool{}
	for _, k := range keys {
		seen[k] = true
	}
	var extra []string
	for k := range tr.Sessions {
		if !seen[k] {
			extra = append(extra, k)
		}
	}
	for _, x := range tr.Exchanges {
		if x.Session != "" && !seen[x.Session] && tr.Sessions[x.Session] == nil {
			seen[x.Session] = true
			extra = append(extra, x.Session)
		}
	}
	sort.Strings(extra)
	return append(keys, extra...)
}

// opKey groups exchanges by operation. Unclassified exchanges fall back to
// upstream, method and path so that, for example, two POSTs to the same
// unconfigured endpoint still group together.
func opKey(x *trace.Exchange) string {
	if x.Operation != "" {
		return "op:" + x.Operation
	}
	return "raw:" + x.Upstream + " " + x.Method + " " + x.Path
}

// opLabel names an exchange's operation for messages.
func opLabel(x *trace.Exchange) string {
	if x.Operation != "" {
		return x.Operation
	}
	return x.Method + " " + x.Path
}

// isUnsafeWrite: a write that is not idempotent, so repeating it may repeat
// its effect.
func isUnsafeWrite(x *trace.Exchange) bool { return x.IsWrite() && !x.Idempotent }

var (
	uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
)

// bodies computes equivalence keys for request bodies, memoized per
// exchange because analyzers compare the same exchanges repeatedly.
type bodies struct {
	scenario *spec.Scenario
	memo     map[uint64]string
}

func newBodies(s *spec.Scenario) *bodies { return &bodies{scenario: s, memo: map[uint64]string{}} }

// key returns the equivalence key of an exchange's request: path, sorted
// query, and the body (canonical JSON with the idempotency-key pointer
// removed and volatile values masked, or raw bytes for non-JSON).
func (b *bodies) key(x *trace.Exchange) string {
	if k, ok := b.memo[x.ID]; ok {
		return k
	}
	var sb strings.Builder
	sb.WriteString(x.Path)
	if len(x.Query) > 0 {
		sb.WriteString("?")
		sb.WriteString(url.Values(x.Query).Encode())
	}
	sb.WriteString("\n")
	if x.JSON != nil {
		doc := x.JSON
		if ptr := b.keyPointer(x); ptr != "" {
			doc = removePointer(doc, ptr)
		}
		sb.WriteString("json:")
		sb.WriteString(state.Canonical(mask(doc)))
	} else {
		sb.WriteString("raw:")
		sb.Write(x.Body)
	}
	k := sb.String()
	b.memo[x.ID] = k
	return k
}

func (b *bodies) keyPointer(x *trace.Exchange) string {
	if b.scenario == nil || x.Operation == "" {
		return ""
	}
	op, ok := b.scenario.Operation(x.Operation)
	if !ok || op.IdempotencyKey == nil {
		return ""
	}
	return op.IdempotencyKey.JSONPointer
}

// mask replaces UUID and RFC 3339 timestamp strings with placeholders.
func mask(v any) any {
	switch t := v.(type) {
	case string:
		if uuidPattern.MatchString(t) {
			return "<uuid>"
		}
		if isTimestamp(t) {
			return "<timestamp>"
		}
		return t
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[k] = mask(e)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = mask(e)
		}
		return out
	}
	return v
}

func isTimestamp(s string) bool {
	if len(s) < len("2006-01-02T15:04:05Z") || s[4] != '-' || (s[10] != 'T' && s[10] != 't') {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, s)
	return err == nil
}

// removePointer returns a copy of doc without the value at the RFC 6901
// pointer (unchanged when the pointer does not resolve).
func removePointer(doc any, ptr string) any {
	if !strings.HasPrefix(ptr, "/") {
		return doc
	}
	toks := strings.Split(ptr[1:], "/")
	for i, t := range toks {
		toks[i] = strings.ReplaceAll(strings.ReplaceAll(t, "~1", "/"), "~0", "~")
	}
	var rm func(v any, toks []string) any
	rm = func(v any, toks []string) any {
		switch t := v.(type) {
		case map[string]any:
			if _, ok := t[toks[0]]; !ok {
				return v
			}
			out := make(map[string]any, len(t))
			for k, e := range t {
				out[k] = e
			}
			if len(toks) == 1 {
				delete(out, toks[0])
			} else {
				out[toks[0]] = rm(t[toks[0]], toks[1:])
			}
			return out
		case []any:
			i, err := strconv.Atoi(toks[0])
			if err != nil || i < 0 || i >= len(t) {
				return v
			}
			out := append([]any(nil), t...)
			if len(toks) == 1 {
				out = append(out[:i], out[i+1:]...)
			} else {
				out[i] = rm(t[i], toks[1:])
			}
			return out
		}
		return v
	}
	return rm(doc, toks)
}

// createdID returns the identifier of the resource a write created: the
// response JSON's top-level "id", else the last path segment of the
// Location response header.
func createdID(x *trace.Exchange) string {
	if m, ok := x.ResponseJSON.(map[string]any); ok {
		if s := scalarString(m["id"]); s != "" {
			return s
		}
	}
	if loc := x.UpstreamHeader.Get("Location"); loc != "" {
		if u, err := url.Parse(loc); err == nil {
			p := strings.TrimRight(u.Path, "/")
			if i := strings.LastIndexByte(p, '/'); i >= 0 && i+1 < len(p) {
				seg, err := url.PathUnescape(p[i+1:])
				if err == nil {
					return seg
				}
			}
		}
	}
	return ""
}

func scalarString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	}
	return ""
}

// pathHasSegment reports whether id is one of the path's segments.
func pathHasSegment(path, id string) bool {
	for _, seg := range strings.Split(path, "/") {
		if seg == "" {
			continue
		}
		if s, err := url.PathUnescape(seg); err == nil && s == id {
			return true
		}
	}
	return false
}

// jsonContains reports whether any scalar in doc renders as id.
func jsonContains(doc any, id string) bool {
	switch t := doc.(type) {
	case map[string]any:
		for _, v := range t {
			if jsonContains(v, id) {
				return true
			}
		}
	case []any:
		for _, v := range t {
			if jsonContains(v, id) {
				return true
			}
		}
	default:
		return scalarString(t) == id
	}
	return false
}

// references reports whether a request refers to id: as a path segment,
// as a JSON value of its body, or (for non-JSON bodies) as a substring.
func references(x *trace.Exchange, id string) bool {
	if id == "" {
		return false
	}
	if pathHasSegment(x.Path, id) {
		return true
	}
	for _, vs := range x.Query {
		for _, v := range vs {
			if v == id {
				return true
			}
		}
	}
	if x.JSON != nil {
		return jsonContains(x.JSON, id)
	}
	return len(x.Body) > 0 && bytes.Contains(x.Body, []byte(id))
}

// at renders an exchange's start time relative to the trial start.
func at(ns int64) string {
	return "+" + time.Duration(ns).Round(time.Millisecond).String()
}

// describe renders one exchange for a finding message: id, time, and both
// the ground truth and what the client observed.
func describe(x *trace.Exchange) string {
	var b strings.Builder
	fmt.Fprintf(&b, "exchange %d at %s: ", x.ID, at(x.StartNs))
	switch {
	case !x.Forwarded && x.UpstreamError != "":
		fmt.Fprintf(&b, "not sent (upstream error %s)", x.UpstreamError)
	case !x.Forwarded:
		b.WriteString("not forwarded")
	case x.UpstreamStatus > 0:
		fmt.Fprintf(&b, "upstream %d", x.UpstreamStatus)
	case x.UpstreamError != "":
		fmt.Fprintf(&b, "upstream error %s after the request was sent (outcome unknown)", x.UpstreamError)
	default:
		b.WriteString("sent, upstream gave no answer (outcome unknown)")
	}
	b.WriteString(", client ")
	if x.ClientStatus > 0 && (x.Delivery == "delivered" || x.Delivery == "synthesized") {
		fmt.Fprintf(&b, "got %d", x.ClientStatus)
	} else if x.Delivery != "" {
		b.WriteString(string(x.Delivery))
	} else {
		b.WriteString("saw no response")
	}
	if x.Fault != nil {
		fmt.Fprintf(&b, " (fault %s)", x.Fault.Rule)
	}
	return b.String()
}

func describeAll(xs []*trace.Exchange) string {
	parts := make([]string, len(xs))
	for i, x := range xs {
		parts[i] = describe(x)
	}
	return strings.Join(parts, "; ")
}

func exchangeIDs(xs []*trace.Exchange) []uint64 {
	out := make([]uint64, len(xs))
	for i, x := range xs {
		out[i] = x.ID
	}
	return out
}

// exchangeEvidence renders the facts of an exchange for Finding.Evidence.
func exchangeEvidence(x *trace.Exchange) map[string]any {
	m := map[string]any{
		"id":             x.ID,
		"method":         x.Method,
		"path":           x.Path,
		"startMs":        x.StartNs / 1e6,
		"endMs":          x.EndNs / 1e6,
		"forwarded":      x.Forwarded,
		"committed":      x.Committed,
		"commitState":    string(x.CommitState),
		"upstreamStatus": x.UpstreamStatus,
		"clientStatus":   x.ClientStatus,
		"delivery":       string(x.Delivery),
		"outcome":        string(x.Outcome),
	}
	if x.IdempotencyKey != "" {
		m["idempotencyKey"] = x.IdempotencyKey
	}
	if id := createdID(x); id != "" && x.Committed {
		m["createdId"] = id
	}
	if x.Fault != nil {
		m["fault"] = x.Fault.Rule
	}
	return m
}

func exchangesEvidence(xs []*trace.Exchange) []any {
	out := make([]any, len(xs))
	for i, x := range xs {
		out[i] = exchangeEvidence(x)
	}
	return out
}

// retryAfter returns the delay the client was told to wait by a 429 or 503
// it received. For a throttle injected by Crucible the planned delay is
// ground truth; for an upstream answer the Retry-After header is parsed as
// delay-seconds or as an HTTP-date relative to the response's Date header
// (RFC 9110 section 10.2.3). ok is false when no usable value exists.
func retryAfter(x *trace.Exchange) (time.Duration, bool) {
	if x.ClientStatus != http.StatusTooManyRequests && x.ClientStatus != http.StatusServiceUnavailable {
		return 0, false
	}
	if x.Delivery != "delivered" && x.Delivery != "synthesized" {
		return 0, false
	}
	if f := x.Fault; f != nil && !f.Forwards() {
		if f.Type == spec.FaultThrottle && f.RetryAfter > 0 {
			return f.RetryAfter, true
		}
		for k, v := range f.Headers {
			if strings.EqualFold(k, "Retry-After") {
				return parseRetryAfter(v, "")
			}
		}
		return 0, false
	}
	return parseRetryAfter(x.UpstreamHeader.Get("Retry-After"), x.UpstreamHeader.Get("Date"))
}

func parseRetryAfter(v, date string) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n < 0 {
			return 0, false
		}
		return time.Duration(n) * time.Second, true
	}
	when, err := http.ParseTime(v)
	if err != nil || date == "" {
		return 0, false
	}
	ref, err := http.ParseTime(date)
	if err != nil {
		return 0, false
	}
	d := when.Sub(ref)
	if d < 0 {
		d = 0
	}
	return d, true
}

// claimsBySeq returns a session's claims that carry a journal position, in
// journal order. Claims without one (Seq 0) cannot be placed relative to
// exchanges and are excluded from temporal checks.
func claimsBySeq(tr *trace.Trace, session string) []model.Claim {
	var out []model.Claim
	for _, c := range tr.ClaimsOf(session) {
		if c.Seq > 0 {
			out = append(out, c)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}
