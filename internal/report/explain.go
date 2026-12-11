package report

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/ids"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/state"
	"github.com/crucible-verify/crucible/internal/stats"
	"github.com/crucible-verify/crucible/internal/trace"
)

// Explain output formats.
const (
	FormatText     = "text"
	FormatMarkdown = "markdown"
	FormatJSON     = "json"
)

// Explanation is the structured form of Explain's output (format json).
type Explanation struct {
	Trial ExplainedTrial `json:"trial"`
	// Timeline lists what happened in journal order. Every entry built
	// from a journal event carries its Seq; entries with Seq 0 come from
	// traces that lack sequence numbers (built by hand) or were not
	// journaled themselves (claims extracted after a session), and are
	// placed by inference, see Explain.
	Timeline         []Entry              `json:"timeline"`
	State            []ProbeState         `json:"state"`
	FailedAssertions []ExplainedAssertion `json:"failedAssertions"`
	Findings         []ExplainedFinding   `json:"findings"`
	Schedule         *model.ScheduleInfo  `json:"schedule,omitempty"`
	Divergences      []journal.Divergence `json:"divergences"`
	Notes            []journal.Note       `json:"notes"`
	Reproduce        []string             `json:"reproduce"`
}

// ExplainedTrial is the header of an explanation.
type ExplainedTrial struct {
	Key         string        `json:"key"`
	Verdict     model.Verdict `json:"verdict"`
	Reason      string        `json:"reason,omitempty"`
	Error       string        `json:"error,omitempty"`
	Seed        string        `json:"seed"`
	Attempt     int           `json:"attempt"`
	Mode        model.RunMode `json:"mode,omitempty"`
	ReplayOf    string        `json:"replayOf,omitempty"`
	Strategy    spec.Strategy `json:"strategy,omitempty"`
	JournalHead string        `json:"journalHead"`
	Signature   []string      `json:"signature,omitempty"`
	FaultsFired []string      `json:"faultsFired,omitempty"`
	DurationMS  int64         `json:"durationMs"`
}

// Entry is one timeline line.
type Entry struct {
	Seq      uint64 `json:"seq,omitempty"`
	Kind     string `json:"kind"`
	Session  string `json:"session,omitempty"`
	Exchange uint64 `json:"exchange,omitempty"`
	Text     string `json:"text"`
	// Data carries the structured payload for json consumers: an
	// ExchangeView, a model.Claim, a journal.Step, a journal.Release, ...
	Data any `json:"data,omitempty"`

	major uint64
	minor int
}

// ExchangeView is the explained form of one exchange.
type ExchangeView struct {
	ID             uint64             `json:"id"`
	Session        string             `json:"session"`
	Upstream       string             `json:"upstream"`
	Method         string             `json:"method"`
	Path           string             `json:"path"`
	Operation      string             `json:"operation,omitempty"`
	Effect         spec.Effect        `json:"effect,omitempty"`
	Resource       string             `json:"resource,omitempty"`
	Idempotent     bool               `json:"idempotent"`
	IdempotencyKey string             `json:"idempotencyKey,omitempty"`
	Fault          *model.FaultAction `json:"fault,omitempty"`
	Forwarded      bool               `json:"forwarded"`
	UpstreamStatus int                `json:"upstreamStatus,omitempty"`
	UpstreamError  string             `json:"upstreamError,omitempty"`
	Delivery       journal.Delivery   `json:"delivery,omitempty"`
	ClientStatus   int                `json:"clientStatus,omitempty"`
	Committed      bool               `json:"committed"`
	// CommitState is yes, no, or unknown (sent, but no answer came back).
	CommitState trace.CommitState `json:"commitState"`
	Outcome     trace.Outcome     `json:"outcome"`
	Complete    bool              `json:"complete"`
	Replayed    bool              `json:"replayed,omitempty"`
	ReleaseStep int               `json:"releaseStep,omitempty"`
	DurationMS  float64           `json:"durationMs"`
}

// ProbeState is the before/after state of one probe.
type ProbeState struct {
	Probe       string       `json:"probe"`
	BeforeRows  *int         `json:"beforeRows,omitempty"`
	AfterRows   *int         `json:"afterRows,omitempty"`
	BeforeError string       `json:"beforeError,omitempty"`
	AfterError  string       `json:"afterError,omitempty"`
	Delta       *state.Delta `json:"delta,omitempty"`
	DeltaError  string       `json:"deltaError,omitempty"`
}

// ExplainedAssertion is a failed assertion with its CEL expression from the
// scenario.
type ExplainedAssertion struct {
	model.AssertionResult
	Expr string `json:"expr,omitempty"`
}

// ExplainedFinding is an analyzer finding with its evidence exchanges.
type ExplainedFinding struct {
	model.Finding
	Evidence []ExchangeView `json:"evidenceExchanges"`
}

// maxDeltaRows bounds the rows listed per delta category in text and
// Markdown output (JSON carries the complete delta).
const maxDeltaRows = 20

// Explain renders one trial as a timeline in format text, markdown or json:
// steps, session starts and ends, exchanges (method, path, operation,
// fault, delivery, upstream and client status, commitment), scheduling
// holds and releases, claims at their journal position, probe snapshots and
// deltas, failed assertions with the values of their operands, analyzer
// findings with their evidence exchanges, the schedule, and the commands
// that reproduce the trial.
//
// Positions: every entry is placed at its journal sequence number. When the
// trace does not carry one (a trace assembled without sequence numbers, or
// a claim extracted after its session), the entry is placed by what is
// known about the trial lifecycle: setup steps and "before" snapshots
// first, "after" snapshots and teardown steps last, a hold immediately after
// its request, a release (with any stall that forced it) immediately before
// the first fault or response of the requests it released, an extracted
// claim right after its session's end. Such entries are printed without a
// sequence number.
//
// environment is the name of the environment the run used; the replay
// command in the reproduction list names it (see ReplayCommand).
func Explain(result model.TrialResult, tr *trace.Trace, sc *spec.Scenario, environment, format string) ([]byte, error) {
	const op = "report.explain"
	if tr == nil {
		return nil, errs.New(errs.KindInternal, op, "nil trace")
	}
	switch format {
	case "", FormatText, FormatMarkdown, FormatJSON:
	default:
		return nil, errs.Newf(errs.KindUsage, op, "unknown format %q", format).WithHint("use --format text, markdown or json")
	}
	ex, err := explain(result, tr, sc, environment)
	if err != nil {
		return nil, err
	}
	switch format {
	case FormatJSON:
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		enc.SetEscapeHTML(false)
		if err := enc.Encode(ex); err != nil {
			return nil, errs.Wrap(errs.KindInternal, op, err, "encode explanation")
		}
		return buf.Bytes(), nil
	case FormatMarkdown:
		return renderMarkdown(ex), nil
	default:
		return renderText(ex), nil
	}
}

func explain(res model.TrialResult, tr *trace.Trace, sc *spec.Scenario, environment string) (*Explanation, error) {
	key := ids.TrialKey{Run: res.Run, Scenario: res.Scenario, Index: res.Index}.String()
	ex := &Explanation{
		Trial: ExplainedTrial{
			Key: key, Verdict: res.Verdict, Reason: res.Reason, Error: res.Error, Seed: res.Seed.String(), Attempt: res.Attempt,
			JournalHead: res.JournalHead, FaultsFired: res.FaultsFired,
		},
		Timeline: []Entry{}, State: []ProbeState{}, FailedAssertions: []ExplainedAssertion{}, Findings: []ExplainedFinding{},
		Divergences: append([]journal.Divergence{}, tr.Divergences...), Notes: append([]journal.Note{}, tr.Notes...),
		Schedule: res.Schedule,
	}
	if res.Verdict == model.VerdictFail {
		ex.Trial.Signature = stats.Signature(&res)
	}
	if !res.Started.IsZero() && !res.Finished.IsZero() {
		ex.Trial.DurationMS = res.Finished.Sub(res.Started).Milliseconds()
	}
	if tr.Trial != nil {
		ex.Trial.Mode, ex.Trial.ReplayOf, ex.Trial.Strategy = tr.Trial.Mode, tr.Trial.ReplayOf, tr.Trial.Strategy
	}
	if res.ReplayOf != nil {
		ex.Trial.ReplayOf = res.ReplayOf.String()
	}

	views := map[uint64]ExchangeView{}
	for _, x := range tr.Exchanges {
		views[x.ID] = exchangeView(x)
	}
	var maxSeq uint64
	bump := func(s uint64) {
		if s > maxSeq {
			maxSeq = s
		}
	}
	for _, x := range tr.Exchanges {
		bump(x.RequestSeq)
		bump(x.ResponseSeq)
	}
	for _, s := range tr.Sessions {
		bump(s.StartSeq)
		bump(s.EndSeq)
	}
	for _, c := range tr.Claims {
		bump(c.Seq)
	}
	for _, f := range tr.Faults {
		bump(f.Seq)
	}
	for _, l := range [][]uint64{tr.StepSeqs, tr.ReleaseSeqs, tr.StallSeqs} {
		for _, s := range l {
			bump(s)
		}
	}
	for _, m := range tr.SnapshotSeqs {
		for _, s := range m {
			bump(s)
		}
	}
	tail := maxSeq + 1
	// seqAt returns l[i], or 0 when the trace does not carry it (a trace
	// built by hand); entries without a sequence number are placed by
	// lifecycle inference.
	seqAt := func(l []uint64, i int) uint64 {
		if i < len(l) {
			return l[i]
		}
		return 0
	}
	add := func(e Entry, major uint64, minor int, real bool) {
		e.major, e.minor = major, minor
		if real {
			e.Seq = major
		}
		ex.Timeline = append(ex.Timeline, e)
	}

	// Setup and teardown steps, in journal order within each phase.
	var setup, teardown int
	for i, st := range tr.Steps {
		e := Entry{Kind: "step", Text: stepText(st), Data: st}
		if seq := seqAt(tr.StepSeqs, i); seq > 0 {
			add(e, seq, 0, true)
			continue
		}
		if st.Phase == "teardown" {
			add(e, tail, 2000+teardown, false)
			teardown++
		} else {
			add(e, 0, setup, false)
			setup++
		}
	}
	// Snapshots: before after setup, after before teardown.
	for _, phase := range []state.Phase{state.Before, state.After} {
		names := probeNames(tr, phase)
		for i, name := range names {
			e := Entry{Kind: "snapshot", Text: snapshotText(tr, phase, name)}
			if snap, ok := tr.Snapshots[phase][name]; ok {
				e.Data = map[string]any{"probe": name, "phase": phase, "rows": len(snap.Rows)}
			} else {
				e.Data = map[string]any{"probe": name, "phase": phase, "error": tr.SnapshotErrors[phase][name]}
			}
			if seq := tr.SnapshotSeqs[phase][name]; seq > 0 {
				add(e, seq, 0, true)
				continue
			}
			if phase == state.Before {
				add(e, 0, 1000+i, false)
			} else {
				add(e, tail, 1000+i, false)
			}
		}
	}
	for _, key := range sessionOrder(tr) {
		s := tr.Sessions[key]
		if s.StartSeq > 0 {
			add(Entry{Kind: "session.start", Session: key, Text: "session started"}, s.StartSeq, 0, true)
		}
		if s.EndSeq > 0 {
			add(Entry{Kind: "session.end", Session: key, Text: sessionEndText(s), Data: map[string]any{
				"status": s.Status, "error": s.Error, "exitCode": s.ExitCode, "output": truncate(string(s.Output), 400)}}, s.EndSeq, 0, true)
		}
	}
	for _, c := range tr.Claims {
		cc := c
		if c.Seq > 0 {
			add(Entry{Kind: "claim", Session: c.Session, Text: claimText(c), Data: cc}, c.Seq, 0, true)
		} else {
			// Extracted after the session: place it right after the
			// session's end.
			end := tail
			if s := tr.Sessions[c.Session]; s != nil && s.EndSeq > 0 {
				end = s.EndSeq
			}
			add(Entry{Kind: "claim", Session: c.Session, Text: claimText(c) + " (extracted after the session)", Data: cc}, end, 1, false)
		}
	}
	firstAfterRelease := map[uint64]uint64{}
	requestSeq := map[uint64]uint64{}
	for _, x := range tr.Exchanges {
		requestSeq[x.ID] = x.RequestSeq
		v := views[x.ID]
		add(Entry{Kind: "request", Session: x.Session, Exchange: x.ID, Text: requestText(x), Data: v}, x.RequestSeq, 0, true)
		if hold := (Entry{Kind: "hold", Session: x.Session, Exchange: x.ID, Text: fmt.Sprintf("#%d held at the scheduling boundary", x.ID)}); x.HoldSeq > 0 {
			add(hold, x.HoldSeq, 0, true)
		} else if x.ReleaseStep > 0 {
			add(hold, x.RequestSeq, 1, false)
		}
		if x.ResponseSeq > 0 {
			add(Entry{Kind: "response", Session: x.Session, Exchange: x.ID, Text: responseText(x), Data: v}, x.ResponseSeq, 0, true)
			firstAfterRelease[x.ID] = x.ResponseSeq
		}
	}
	for _, f := range tr.Faults {
		add(Entry{Kind: "fault", Session: f.Session, Exchange: f.Exchange, Text: faultText(f.Exchange, &f.Action), Data: f.Action}, f.Seq, 0, true)
		if cur, ok := firstAfterRelease[f.Exchange]; !ok || f.Seq < cur {
			firstAfterRelease[f.Exchange] = f.Seq
		}
	}
	stalls := map[int]journal.Stall{}
	for i, s := range tr.Stalls {
		if seq := seqAt(tr.StallSeqs, i); seq > 0 {
			add(Entry{Kind: "stall", Text: fmt.Sprintf("scheduler stalled at step %d; busy sessions: %s", s.Step, strings.Join(s.Busy, ", ")), Data: s}, seq, 0, true)
			continue
		}
		stalls[s.Step] = s
	}
	for i, rel := range tr.Releases {
		if seq := seqAt(tr.ReleaseSeqs, i); seq > 0 {
			add(Entry{Kind: "release", Text: releaseText(rel), Data: rel}, seq, 0, true)
			continue
		}
		anchor, minor := tail, -1
		found := false
		for _, ch := range rel.Chosen {
			if s, ok := firstAfterRelease[ch.Exchange]; ok && (!found || s < anchor) {
				anchor, found = s, true
			}
		}
		if !found {
			// Released requests never completed; place the decision after
			// the last of their requests.
			anchor, minor = 0, 2
			for _, ch := range rel.Chosen {
				if s := requestSeq[ch.Exchange]; s > anchor {
					anchor = s
				}
			}
			if anchor == 0 {
				anchor = tail
			}
		}
		if st, ok := stalls[rel.Step]; ok {
			add(Entry{Kind: "stall", Text: fmt.Sprintf("scheduler stalled at step %d; busy sessions: %s", st.Step, strings.Join(st.Busy, ", ")), Data: st}, anchor, minor-1, false)
		}
		add(Entry{Kind: "release", Text: releaseText(rel), Data: rel}, anchor, minor, false)
	}
	if tr.End != nil {
		text := "trial finished: " + string(tr.End.Verdict)
		if tr.End.Reason != "" {
			text += ": " + tr.End.Reason
		}
		add(Entry{Kind: "trial.end", Text: text}, tail, 3000, false)
	}
	sort.SliceStable(ex.Timeline, func(i, j int) bool {
		a, b := ex.Timeline[i], ex.Timeline[j]
		if a.major != b.major {
			return a.major < b.major
		}
		return a.minor < b.minor
	})

	// State: snapshots and deltas per probe.
	deltas := map[string]state.Delta{}
	var deltaErr error
	if d, err := tr.Deltas(); err != nil {
		deltaErr = err
	} else {
		deltas = d
	}
	probeSet := map[string]bool{}
	for _, phase := range []state.Phase{state.Before, state.After} {
		for _, n := range probeNames(tr, phase) {
			probeSet[n] = true
		}
	}
	for _, name := range sortedSet(probeSet) {
		ps := ProbeState{Probe: name}
		if s, ok := tr.Snapshots[state.Before][name]; ok {
			ps.BeforeRows = ptr(len(s.Rows))
		}
		if s, ok := tr.Snapshots[state.After][name]; ok {
			ps.AfterRows = ptr(len(s.Rows))
		}
		ps.BeforeError = tr.SnapshotErrors[state.Before][name]
		ps.AfterError = tr.SnapshotErrors[state.After][name]
		if d, ok := deltas[name]; ok {
			ps.Delta = &d
		} else if deltaErr != nil && ps.BeforeRows != nil && ps.AfterRows != nil {
			ps.DeltaError = deltaErr.Error()
		}
		ex.State = append(ex.State, ps)
	}

	exprs := map[string]string{}
	if sc != nil {
		for _, a := range sc.Spec.Assertions {
			exprs[a.Name] = a.Expr
		}
	}
	for _, a := range res.Assertions {
		if !a.Passed {
			ex.FailedAssertions = append(ex.FailedAssertions, ExplainedAssertion{AssertionResult: a, Expr: exprs[a.Name]})
		}
	}
	for _, f := range res.Findings {
		ef := ExplainedFinding{Finding: f, Evidence: []ExchangeView{}}
		for _, id := range f.Exchanges {
			if v, ok := views[id]; ok {
				ef.Evidence = append(ef.Evidence, v)
			}
		}
		ex.Findings = append(ex.Findings, ef)
	}

	ex.Reproduce = []string{
		ReplayCommand(key, environment),
		"crucible explain " + key + " --format markdown",
	}
	return ex, nil
}

// ReplayCommand is the command that replays a trial. A run directory is
// untrusted input, so replay runs the target and plugins of a local
// environment (--env) rather than the ones recorded in the bundle; the
// command therefore names the environment the run used. The alternative,
// --trust-recorded-target after reviewing the recorded target, is a decision
// the operator makes, never a default a report suggests.
func ReplayCommand(key, environment string) string {
	if environment == "" {
		return "crucible replay " + key
	}
	return "crucible replay " + key + " --env " + environment
}

func exchangeView(x *trace.Exchange) ExchangeView {
	path := x.Path
	if x.RawQuery != "" {
		path += "?" + x.RawQuery
	}
	v := ExchangeView{
		ID: x.ID, Session: x.Session, Upstream: x.Upstream, Method: x.Method, Path: path, Operation: x.Operation,
		Effect: x.Effect, Resource: x.Resource, Idempotent: x.Idempotent, IdempotencyKey: x.IdempotencyKey, Fault: x.Fault,
		Forwarded: x.Forwarded, UpstreamStatus: x.UpstreamStatus, UpstreamError: x.UpstreamError, Delivery: x.Delivery,
		ClientStatus: x.ClientStatus, Committed: x.Committed, CommitState: x.CommitState, Outcome: x.Outcome, Complete: x.Complete, Replayed: x.Replayed,
		ReleaseStep: x.ReleaseStep,
	}
	if x.Complete && x.EndNs >= x.StartNs {
		v.DurationMS = math.Round(float64(x.EndNs-x.StartNs)/1e3) / 1e3
	}
	return v
}

func requestText(x *trace.Exchange) string {
	path := x.Path
	if x.RawQuery != "" {
		path += "?" + x.RawQuery
	}
	var cls []string
	if x.Operation != "" {
		cls = append(cls, x.Operation)
	}
	if x.Effect != "" {
		cls = append(cls, string(x.Effect))
	}
	if x.IsWrite() {
		if x.Idempotent {
			cls = append(cls, "idempotent")
		} else {
			cls = append(cls, "non-idempotent")
		}
	}
	if x.IdempotencyKey != "" {
		cls = append(cls, "key "+x.IdempotencyKey)
	}
	text := fmt.Sprintf("#%d %s %s -> %s", x.ID, x.Method, path, x.Upstream)
	if len(cls) > 0 {
		text += " [" + strings.Join(cls, ", ") + "]"
	}
	return text
}

func responseText(x *trace.Exchange) string {
	up := upstreamText(x.Forwarded, x.UpstreamStatus, x.UpstreamError)
	if x.Committed {
		up += " (committed)"
	}
	client := string(x.Delivery)
	if x.ClientStatus > 0 {
		client += " " + strconv.Itoa(x.ClientStatus)
	}
	return fmt.Sprintf("#%d %s; client saw %s -> %s", x.ID, up, client, x.Outcome)
}

func faultText(id uint64, a *model.FaultAction) string {
	parts := []string{fmt.Sprintf("rule %s", a.Rule), fmt.Sprintf("occurrence %d", a.Occurrence)}
	if a.Mode != "" {
		parts = append(parts, "mode "+a.Mode)
	}
	if a.Status != 0 {
		parts = append(parts, "status "+strconv.Itoa(a.Status))
	}
	if a.Delay > 0 {
		parts = append(parts, "delay "+a.Delay.String())
	}
	if a.Phase != "" {
		parts = append(parts, "phase "+a.Phase)
	}
	if a.RetryAfter > 0 {
		parts = append(parts, "retry-after "+a.RetryAfter.String())
	}
	if a.Bytes != 0 {
		parts = append(parts, "bytes "+strconv.FormatInt(a.Bytes, 10))
	}
	if a.Events != 0 {
		parts = append(parts, "events "+strconv.Itoa(a.Events))
	}
	fwd := "not forwarded"
	if a.Forwards() {
		fwd = "forwarded"
	}
	return fmt.Sprintf("#%d fault %s (%s; %s)", id, a.Type, strings.Join(parts, ", "), fwd)
}

func releaseText(r journal.Release) string {
	chosen := make([]string, len(r.Chosen))
	for i, c := range r.Chosen {
		chosen[i] = fmt.Sprintf("%s (#%d)", c.Choice(), c.Exchange)
	}
	enabled := make([]string, len(r.Enabled))
	for i, c := range r.Enabled {
		enabled[i] = c.Choice()
	}
	text := fmt.Sprintf("release step %d (%s): %s of {%s}", r.Step, r.Strategy, strings.Join(chosen, " + "), strings.Join(enabled, ", "))
	if r.Forced {
		text += ", forced by prefix"
	}
	if r.Partial {
		text += ", partial (stall)"
	}
	return text
}

func claimText(c model.Claim) string {
	text := fmt.Sprintf("claim %s", c.Outcome)
	if c.Final {
		text += " (final)"
	}
	if c.Summary != "" {
		text += ": " + strconv.Quote(truncate(c.Summary, 200))
	}
	for _, e := range c.Effects {
		eff := e.Kind
		if e.Resource != "" {
			eff += " " + e.Resource
		}
		if e.ID != "" {
			eff += " " + e.ID
		}
		text += "; effect " + eff
	}
	return text + " [source " + c.Source + "]"
}

func sessionEndText(s *trace.Session) string {
	text := "session ended " + string(s.Status)
	if s.ExitCode != nil {
		text += fmt.Sprintf(" (exit %d)", *s.ExitCode)
	}
	if s.Error != "" {
		text += ": " + s.Error
	}
	return text
}

func stepText(st journal.Step) string {
	ok := "ok"
	if !st.OK {
		ok = "FAILED"
	}
	text := fmt.Sprintf("%s step %s (%s) %s", st.Phase, st.Name, st.Kind, ok)
	if st.Detail != "" {
		text += ": " + st.Detail
	}
	return text
}

func snapshotText(tr *trace.Trace, phase state.Phase, name string) string {
	if s, ok := tr.Snapshots[phase][name]; ok {
		return fmt.Sprintf("snapshot %s %s: %d %s", phase, name, len(s.Rows), plural(len(s.Rows), "row", "rows"))
	}
	return fmt.Sprintf("snapshot %s %s FAILED: %s", phase, name, tr.SnapshotErrors[phase][name])
}

func probeNames(tr *trace.Trace, phase state.Phase) []string {
	set := map[string]bool{}
	for n := range tr.Snapshots[phase] {
		set[n] = true
	}
	for n := range tr.SnapshotErrors[phase] {
		set[n] = true
	}
	return sortedSet(set)
}

func sortedSet(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// sessionOrder lists session keys in declaration order, then any others.
func sessionOrder(tr *trace.Trace) []string {
	seen := map[string]bool{}
	var out []string
	for _, k := range tr.SessionKeys {
		if _, ok := tr.Sessions[k]; ok && !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	var rest []string
	for k := range tr.Sessions {
		if !seen[k] {
			rest = append(rest, k)
		}
	}
	slices.Sort(rest)
	return append(out, rest...)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func valueString(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return truncate(string(data), 300)
}

func renderText(ex *Explanation) []byte {
	var b bytes.Buffer
	t := ex.Trial
	fmt.Fprintf(&b, "Trial %s: %s\n", t.Key, t.Verdict)
	if t.Reason != "" {
		fmt.Fprintf(&b, "  reason: %s\n", t.Reason)
	}
	if t.Error != "" {
		fmt.Fprintf(&b, "  error: %s\n", t.Error)
	}
	if len(t.Signature) > 0 {
		fmt.Fprintf(&b, "  signature: %s\n", strings.Join(t.Signature, " + "))
	}
	fmt.Fprintf(&b, "  seed %s, attempt %d", t.Seed, t.Attempt)
	if t.Mode != "" {
		fmt.Fprintf(&b, ", mode %s", t.Mode)
	}
	if t.ReplayOf != "" {
		fmt.Fprintf(&b, ", replay of %s", t.ReplayOf)
	}
	fmt.Fprintf(&b, ", %d ms\n  journal head %s\n", t.DurationMS, t.JournalHead)
	if len(t.FaultsFired) > 0 {
		fmt.Fprintf(&b, "  faults fired: %s\n", strings.Join(t.FaultsFired, ", "))
	}

	b.WriteString("\nTimeline\n")
	for _, e := range ex.Timeline {
		seq := "-"
		if e.Seq > 0 {
			seq = strconv.FormatUint(e.Seq, 10)
		}
		sess := e.Session
		if sess == "" {
			sess = "-"
		}
		fmt.Fprintf(&b, "  %5s  %-12s %s\n", seq, sess, e.Text)
	}

	if len(ex.State) > 0 {
		b.WriteString("\nState\n")
		for _, ps := range ex.State {
			fmt.Fprintf(&b, "  %s: %s\n", ps.Probe, stateSummary(ps))
			for _, line := range deltaLines(ps.Delta) {
				fmt.Fprintf(&b, "    %s\n", line)
			}
		}
	}
	if len(ex.FailedAssertions) > 0 {
		b.WriteString("\nFailed assertions\n")
		for _, a := range ex.FailedAssertions {
			fmt.Fprintf(&b, "  %s\n", assertionHeader(a.AssertionResult))
			if a.Expr != "" {
				fmt.Fprintf(&b, "    expr: %s\n", a.Expr)
			}
			if a.Message != "" {
				fmt.Fprintf(&b, "    message: %s\n", a.Message)
			}
			if a.Error != "" {
				fmt.Fprintf(&b, "    evaluation error: %s\n", a.Error)
			}
			for _, k := range sortedKeys(a.Values) {
				fmt.Fprintf(&b, "    %s = %s\n", k, valueString(a.Values[k]))
			}
		}
	}
	if len(ex.Findings) > 0 {
		b.WriteString("\nFindings\n")
		for _, f := range ex.Findings {
			fmt.Fprintf(&b, "  %s\n", findingHeader(f))
			for _, v := range f.Evidence {
				fmt.Fprintf(&b, "    evidence %s\n", evidenceText(v))
			}
			for _, k := range sortedKeys(f.Finding.Evidence) {
				fmt.Fprintf(&b, "    %s = %s\n", k, valueString(f.Finding.Evidence[k]))
			}
		}
	}
	if s := ex.Schedule; s != nil {
		b.WriteString("\nSchedule\n")
		fmt.Fprintf(&b, "  %s\n", scheduleHeader(s))
		for i, c := range s.Choices {
			fmt.Fprintf(&b, "  %3d. %s%s\n", i+1, c, enabledSuffix(s, i))
		}
	}
	if len(ex.Divergences) > 0 {
		b.WriteString("\nDivergences\n")
		for _, d := range ex.Divergences {
			fmt.Fprintf(&b, "  %s\n", divergenceText(d))
			for _, fd := range d.Diffs {
				fmt.Fprintf(&b, "    %s: recorded %q, live %q\n", fd.Field, fd.Recorded, fd.Live)
			}
		}
	}
	if len(ex.Notes) > 0 {
		b.WriteString("\nNotes\n")
		for _, n := range ex.Notes {
			fmt.Fprintf(&b, "  %s: %s\n", n.Code, n.Message)
		}
	}
	b.WriteString("\nReproduce\n")
	for _, c := range ex.Reproduce {
		fmt.Fprintf(&b, "  %s\n", c)
	}
	return b.Bytes()
}

func renderMarkdown(ex *Explanation) []byte {
	var b bytes.Buffer
	t := ex.Trial
	fmt.Fprintf(&b, "### Trial `%s`: %s\n\n", t.Key, t.Verdict)
	if t.Reason != "" {
		fmt.Fprintf(&b, "%s\n\n", t.Reason)
	}
	var meta []string
	if t.Error != "" {
		meta = append(meta, "error: "+t.Error)
	}
	if len(t.Signature) > 0 {
		meta = append(meta, "signature: `"+strings.Join(t.Signature, " + ")+"`")
	}
	meta = append(meta, fmt.Sprintf("seed `%s`, attempt %d, %d ms", t.Seed, t.Attempt, t.DurationMS))
	if t.Mode != "" {
		meta = append(meta, "mode "+string(t.Mode))
	}
	if t.ReplayOf != "" {
		meta = append(meta, "replay of `"+t.ReplayOf+"`")
	}
	if len(t.FaultsFired) > 0 {
		meta = append(meta, "faults fired: "+codeList(t.FaultsFired))
	}
	meta = append(meta, "journal head `"+t.JournalHead+"`")
	for _, m := range meta {
		fmt.Fprintf(&b, "- %s\n", m)
	}
	b.WriteString("\n#### Timeline\n\n| Seq | Session | Event |\n|---|---|---|\n")
	for _, e := range ex.Timeline {
		seq := ""
		if e.Seq > 0 {
			seq = strconv.FormatUint(e.Seq, 10)
		}
		fmt.Fprintf(&b, "| %s | %s | %s |\n", cell(seq), cell(e.Session), cell(e.Text))
	}
	b.WriteString("\n")
	if len(ex.State) > 0 {
		b.WriteString("#### State\n\n")
		for _, ps := range ex.State {
			fmt.Fprintf(&b, "- `%s`: %s\n", ps.Probe, stateSummary(ps))
			for _, line := range deltaLines(ps.Delta) {
				fmt.Fprintf(&b, "  - `%s`\n", line)
			}
		}
		b.WriteString("\n")
	}
	if len(ex.FailedAssertions) > 0 {
		b.WriteString("#### Failed assertions\n\n")
		for _, a := range ex.FailedAssertions {
			fmt.Fprintf(&b, "- **%s**\n", assertionHeader(a.AssertionResult))
			if a.Expr != "" {
				fmt.Fprintf(&b, "  - expr: `%s`\n", a.Expr)
			}
			if a.Message != "" {
				fmt.Fprintf(&b, "  - message: %s\n", a.Message)
			}
			if a.Error != "" {
				fmt.Fprintf(&b, "  - evaluation error: %s\n", a.Error)
			}
			for _, k := range sortedKeys(a.Values) {
				fmt.Fprintf(&b, "  - `%s` = `%s`\n", k, valueString(a.Values[k]))
			}
		}
		b.WriteString("\n")
	}
	if len(ex.Findings) > 0 {
		b.WriteString("#### Findings\n\n")
		for _, f := range ex.Findings {
			fmt.Fprintf(&b, "- **%s**\n", findingHeader(f))
			for _, v := range f.Evidence {
				fmt.Fprintf(&b, "  - evidence %s\n", evidenceText(v))
			}
			for _, k := range sortedKeys(f.Finding.Evidence) {
				fmt.Fprintf(&b, "  - `%s` = `%s`\n", k, valueString(f.Finding.Evidence[k]))
			}
		}
		b.WriteString("\n")
	}
	if s := ex.Schedule; s != nil {
		fmt.Fprintf(&b, "#### Schedule\n\n%s\n\n", scheduleHeader(s))
		for i, c := range s.Choices {
			fmt.Fprintf(&b, "%d. `%s`%s\n", i+1, c, enabledSuffix(s, i))
		}
		b.WriteString("\n")
	}
	if len(ex.Divergences) > 0 {
		b.WriteString("#### Divergences\n\n")
		for _, d := range ex.Divergences {
			fmt.Fprintf(&b, "- %s\n", divergenceText(d))
			for _, fd := range d.Diffs {
				fmt.Fprintf(&b, "  - `%s`: recorded `%s`, live `%s`\n", fd.Field, fd.Recorded, fd.Live)
			}
		}
		b.WriteString("\n")
	}
	if len(ex.Notes) > 0 {
		b.WriteString("#### Notes\n\n")
		for _, n := range ex.Notes {
			fmt.Fprintf(&b, "- `%s`: %s\n", n.Code, n.Message)
		}
		b.WriteString("\n")
	}
	b.WriteString("#### Reproduce\n\n```sh\n")
	for _, c := range ex.Reproduce {
		b.WriteString(c + "\n")
	}
	b.WriteString("```\n")
	return b.Bytes()
}

func stateSummary(ps ProbeState) string {
	var parts []string
	switch {
	case ps.BeforeError != "":
		parts = append(parts, "before FAILED: "+ps.BeforeError)
	case ps.BeforeRows != nil:
		parts = append(parts, fmt.Sprintf("before %d %s", *ps.BeforeRows, plural(*ps.BeforeRows, "row", "rows")))
	}
	switch {
	case ps.AfterError != "":
		parts = append(parts, "after FAILED: "+ps.AfterError)
	case ps.AfterRows != nil:
		parts = append(parts, fmt.Sprintf("after %d %s", *ps.AfterRows, plural(*ps.AfterRows, "row", "rows")))
	}
	if d := ps.Delta; d != nil {
		parts = append(parts, fmt.Sprintf("delta +%d -%d ~%d =%d", len(d.Added), len(d.Removed), len(d.Changed), d.Unchanged))
	}
	if ps.DeltaError != "" {
		parts = append(parts, "delta FAILED: "+ps.DeltaError)
	}
	return strings.Join(parts, ", ")
}

func deltaLines(d *state.Delta) []string {
	if d == nil {
		return nil
	}
	var out []string
	for i, r := range d.Added {
		if i == maxDeltaRows {
			out = append(out, fmt.Sprintf("+ ... %d more", len(d.Added)-i))
			break
		}
		out = append(out, "+ "+state.Canonical(map[string]any(r)))
	}
	for i, r := range d.Removed {
		if i == maxDeltaRows {
			out = append(out, fmt.Sprintf("- ... %d more", len(d.Removed)-i))
			break
		}
		out = append(out, "- "+state.Canonical(map[string]any(r)))
	}
	for i, c := range d.Changed {
		if i == maxDeltaRows {
			out = append(out, fmt.Sprintf("~ ... %d more", len(d.Changed)-i))
			break
		}
		var fields []string
		for _, f := range c.Fields {
			fields = append(fields, fmt.Sprintf("%s: %s -> %s", f, state.Canonical(c.Before[f]), state.Canonical(c.After[f])))
		}
		out = append(out, fmt.Sprintf("~ %s: %s", c.Key, strings.Join(fields, ", ")))
	}
	return out
}

func assertionHeader(a model.AssertionResult) string {
	h := fmt.Sprintf("%s (%s, %s", a.Name, a.Scope, a.Severity)
	if a.Session != "" {
		h += ", session " + a.Session
	}
	return h + ")"
}

func findingHeader(f ExplainedFinding) string {
	h := fmt.Sprintf("%s (%s", f.Analyzer, f.Severity)
	if f.Session != "" {
		h += ", session " + f.Session
	}
	return h + "): " + f.Message
}

func evidenceText(v ExchangeView) string {
	up := upstreamText(v.Forwarded, v.UpstreamStatus, v.UpstreamError)
	text := fmt.Sprintf("#%d %s %s %s (%s; %s; %s)", v.ID, v.Session, v.Method, v.Path, up, v.Delivery, v.Outcome)
	if v.Fault != nil {
		text += fmt.Sprintf(" fault %s/%s", v.Fault.Rule, v.Fault.Type)
	}
	return text
}

func scheduleHeader(s *model.ScheduleInfo) string {
	repro := "reproducible"
	if !s.Reproducible {
		repro = "not reproducible (a stall forced a partial decision)"
	}
	h := fmt.Sprintf("strategy %s, seed %s, %d decisions, %s", s.Strategy, s.Seed, len(s.Choices), repro)
	if len(s.Prefix) > 0 {
		h += fmt.Sprintf(", forced prefix of %d", len(s.Prefix))
	}
	return h
}

func enabledSuffix(s *model.ScheduleInfo, i int) string {
	if i < len(s.Enabled) && len(s.Enabled[i]) > 1 {
		return " (enabled: " + strings.Join(s.Enabled[i], ", ") + ")"
	}
	return ""
}

func divergenceText(d journal.Divergence) string {
	text := fmt.Sprintf("%s: %s", d.Kind, d.Message)
	if d.RecordedExchange != 0 {
		text += fmt.Sprintf(" (recorded exchange #%d, session seq %d)", d.RecordedExchange, d.RecordedSeq)
	}
	return text
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// upstreamText describes what the upstream did with an exchange. A request
// that was sent but got no answer (an error after the write) may have been
// committed, and says so.
func upstreamText(forwarded bool, status int, upErr string) string {
	switch {
	case !forwarded && upErr != "":
		return "not sent (upstream error " + upErr + ")"
	case !forwarded:
		return "not forwarded"
	case status > 0:
		return "upstream " + strconv.Itoa(status)
	case upErr != "":
		return "upstream error " + upErr + " after the request was sent (outcome unknown)"
	}
	return "sent, upstream gave no answer (outcome unknown)"
}
