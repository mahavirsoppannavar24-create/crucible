package target

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/state"
)

// wireClaim is the claim JSON as it appears on every channel (HTTP
// response, claims file, plugin notification):
//
//	{"outcome": "success|failure|partial|pending|unknown", "summary": "...",
//	 "effects": [{"kind": "create|update|delete|action", "resource": "event",
//	              "id": "evt_1", "attributes": {}}],
//	 "data": {}, "final": true}
//
// The last final claim of a session (or its last claim) is the session's
// claim.
type wireClaim struct {
	Outcome string         `json:"outcome"`
	Summary string         `json:"summary"`
	Effects []wireEffect   `json:"effects"`
	Data    map[string]any `json:"data"`
	Final   bool           `json:"final"`
}

type wireEffect struct {
	Kind       string         `json:"kind"`
	Resource   string         `json:"resource"`
	ID         string         `json:"id"`
	Attributes map[string]any `json:"attributes"`
}

var validEffectKinds = map[string]bool{"create": true, "update": true, "delete": true, "action": true}

// decodeClaim parses and validates one claim. Decoding is strict: an unknown
// member is almost always a misspelt "effects" or "outcome" whose silent
// loss would turn a claim-versus-effect check into a pass.
func decodeClaim(raw []byte) (model.Claim, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	var w wireClaim
	if err := dec.Decode(&w); err != nil {
		return model.Claim{}, fmt.Errorf("not a valid claim object: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return model.Claim{}, errors.New("not a valid claim object: trailing data after the JSON value")
	}
	outcome := model.ClaimOutcome(w.Outcome)
	if !outcome.Valid() {
		if w.Outcome == "" {
			return model.Claim{}, errors.New(`"outcome" is required (one of success, failure, partial, pending, unknown)`)
		}
		return model.Claim{}, fmt.Errorf("outcome %q is not one of success, failure, partial, pending, unknown", w.Outcome)
	}
	c := model.Claim{Final: w.Final, Outcome: outcome, Summary: w.Summary}
	for i, e := range w.Effects {
		if !validEffectKinds[e.Kind] {
			if e.Kind == "" {
				return model.Claim{}, fmt.Errorf(`effects[%d]: "kind" is required (one of create, update, delete, action)`, i)
			}
			return model.Claim{}, fmt.Errorf("effects[%d]: kind %q is not one of create, update, delete, action", i, e.Kind)
		}
		ce := model.ClaimedEffect{Kind: e.Kind, Resource: e.Resource, ID: e.ID}
		if e.Attributes != nil {
			ce.Attributes = normalizeMap(e.Attributes)
		}
		c.Effects = append(c.Effects, ce)
	}
	if w.Data != nil {
		c.Data = normalizeMap(w.Data)
	}
	return c, nil
}

func normalizeMap(m map[string]any) map[string]any {
	n, _ := state.Normalize(m).(map[string]any)
	return n
}

// redactClaim removes secrets from the free-form parts of a claim. Claims
// are agent output and may echo credentials the agent saw.
func redactClaim(r journal.Redactor, c model.Claim) model.Claim {
	c.Summary = r.Text(c.Summary)
	if c.Data != nil {
		c.Data = redactMap(r, c.Data)
	}
	if len(c.Effects) > 0 {
		effects := make([]model.ClaimedEffect, len(c.Effects))
		for i, e := range c.Effects {
			e.Resource = r.Text(e.Resource)
			e.ID = r.Text(e.ID)
			if e.Attributes != nil {
				e.Attributes = redactMap(r, e.Attributes)
			}
			effects[i] = e
		}
		c.Effects = effects
	}
	return c
}

func redactMap(r journal.Redactor, m map[string]any) map[string]any {
	b, err := json.Marshal(m)
	if err != nil {
		return m
	}
	rb, changed := r.Body("application/json", b)
	if !changed {
		return m
	}
	dec := json.NewDecoder(bytes.NewReader(rb))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		// Redaction produced text that is not a JSON object; keep nothing
		// rather than the unredacted original.
		return map[string]any{"redacted": string(rb)}
	}
	return normalizeMap(out)
}

// claimPump validates, redacts and delivers the claims of one session. It is
// shared by the three adapters: each feeds it raw claim JSON as the channel
// delivers it.
//
// Two failure classes are kept apart. An invalid claim is the agent's
// misbehaviour: it is remembered as the session's error (and later makes the
// session fail) but the session keeps running and later valid claims are
// still delivered. A sink error means the journal cannot be written, which
// makes the trial unverifiable: it is fatal and aborts the session.
type claimPump struct {
	sink   core.ClaimSink
	red    journal.Redactor
	ctx    context.Context
	key    string
	source string
	fatal  chan struct{}

	mu      sync.Mutex
	n       int
	claims  []model.Claim
	invalid []string
	sinkErr error
	closed  bool
}

func newClaimPump(ctx context.Context, sink core.ClaimSink, red journal.Redactor, key, source string) *claimPump {
	return &claimPump{
		// Claims reported before a deadline or cancellation are evidence and
		// must still be journaled while the session is being torn down.
		ctx:    context.WithoutCancel(ctx),
		sink:   sink,
		red:    red,
		key:    key,
		source: source,
		fatal:  make(chan struct{}),
	}
}

// feed handles one raw claim. Blank input is ignored.
func (p *claimPump) feed(raw []byte) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.sinkErr != nil {
		return
	}
	p.n++
	c, err := decodeClaim(raw)
	if err != nil {
		p.invalid = append(p.invalid, fmt.Sprintf("claim #%d from %s is invalid: %v", p.n, p.source, err))
		return
	}
	c.Session = p.key
	c.Source = p.source
	c = redactClaim(p.red, c)
	if err := p.sink.Claim(p.ctx, c); err != nil {
		p.sinkErr = err
		close(p.fatal)
		return
	}
	p.claims = append(p.claims, c)
}

// reject records a protocol-level problem with the claim channel itself (a
// truncated claims file, an oversized line) as a session error.
func (p *claimPump) reject(msg string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.invalid = append(p.invalid, msg)
	}
}

// close stops delivery; it waits for a feed in progress.
func (p *claimPump) close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
}

// result returns the delivered claims, the session error caused by invalid
// claims (empty if none), and the fatal sink error.
func (p *claimPump) result() (claims []model.Claim, invalid string, sinkErr error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.invalid) > 0 {
		invalid = strings.Join(p.invalid, "; ")
	}
	return append([]model.Claim(nil), p.claims...), invalid, p.sinkErr
}

// rawOutput converts an output value to the bytes of SessionOutcome.Output:
// a JSON string yields its text, anything else its compact JSON encoding.
func rawOutput(v json.RawMessage) []byte {
	v = bytes.TrimSpace(v)
	if len(v) == 0 || string(v) == "null" {
		return nil
	}
	if v[0] == '"' {
		var s string
		if err := json.Unmarshal(v, &s); err == nil {
			return []byte(s)
		}
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, v); err != nil {
		return append([]byte(nil), v...)
	}
	return buf.Bytes()
}

// finishOutput redacts raw output and derives OutputJSON from the redacted
// bytes, so that what assertions see equals what the journal holds (and what
// replay will see).
func finishOutput(red journal.Redactor, raw []byte, o *model.SessionOutcome) {
	if len(raw) == 0 {
		return
	}
	ct := "text/plain"
	if json.Valid(raw) {
		ct = "application/json"
	}
	out, _ := red.Body(ct, raw)
	o.Output = out
	if !json.Valid(out) {
		return
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err == nil {
		o.OutputJSON = state.Normalize(v)
	}
}

// snippet renders at most n bytes of b (its end when tail is set, else its
// start) as redacted, valid UTF-8 for use in error messages.
func snippet(red journal.Redactor, b []byte, n int, tail bool) string {
	if len(b) > n {
		if tail {
			b = b[len(b)-n:]
		} else {
			b = b[:n]
		}
	}
	s := strings.ToValidUTF8(string(b), "\uFFFD")
	return strings.TrimSpace(red.Text(s))
}
