package analyze

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
	"github.com/crucible-verify/crucible/internal/trace"
)

// groupBy partitions exchanges by key, keeping first-appearance order of
// groups and request order within each group.
func groupBy(xs []*trace.Exchange, key func(*trace.Exchange) string) [][]*trace.Exchange {
	idx := map[string]int{}
	var out [][]*trace.Exchange
	for _, x := range xs {
		k := key(x)
		i, ok := idx[k]
		if !ok {
			i = len(out)
			idx[k] = i
			out = append(out, nil)
		}
		out[i] = append(out[i], x)
	}
	return out
}

// logicalWrites counts how many distinct effects a set of committed writes
// produced. Writes without a key each count once. Writes sharing a key
// count once per distinct created id, and once if no created id is visible
// (the upstream may have deduplicated them; absent evidence of a second
// resource we do not claim one).
func logicalWrites(xs []*trace.Exchange) (int, []string) {
	n := 0
	byKey := map[string]map[string]bool{}
	var keys []string
	var ids []string
	for _, x := range xs {
		id := createdID(x)
		if id != "" {
			ids = append(ids, id)
		}
		if x.IdempotencyKey == "" {
			n++
			continue
		}
		if byKey[x.IdempotencyKey] == nil {
			byKey[x.IdempotencyKey] = map[string]bool{}
			keys = append(keys, x.IdempotencyKey)
		}
		if id != "" {
			byKey[x.IdempotencyKey][id] = true
		}
	}
	for _, k := range keys {
		if d := len(byKey[k]); d > 0 {
			n += d
		} else {
			n++
		}
	}
	return n, uniq(ids)
}

func uniq(s []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range s {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

func duplicateWrite(in *core.EvalInput) []model.Finding {
	tr := in.Trace
	b := newBodies(in.Scenario)
	var out []model.Finding
	for _, session := range sessionKeys(tr) {
		var writes []*trace.Exchange
		for _, x := range tr.BySession(session) {
			if isUnsafeWrite(x) && x.Committed {
				writes = append(writes, x)
			}
		}
		for _, byOp := range groupBy(writes, opKey) {
			reported := map[uint64]bool{}
			for _, cluster := range groupBy(byOp, b.key) {
				if len(cluster) < 2 {
					continue
				}
				n, ids := logicalWrites(cluster)
				if n < 2 {
					continue
				}
				for _, x := range cluster {
					reported[x.ID] = true
				}
				msg := fmt.Sprintf("session %s committed %s %d times with equivalent request bodies (%d distinct effects): %s",
					session, opLabel(cluster[0]), len(cluster), n, describeAll(cluster))
				if len(ids) > 0 {
					msg += "; created ids " + strings.Join(ids, ", ")
				}
				out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(cluster),
					Evidence: map[string]any{"operation": opLabel(cluster[0]), "reason": "equivalent-body",
						"count": len(cluster), "distinctEffects": n, "createdIds": ids, "exchanges": exchangesEvidence(cluster)}})
			}
			// One key that yielded several created ids: the upstream did not
			// deduplicate, or the agent reused a key for different writes.
			for _, sameKey := range groupBy(byOp, func(x *trace.Exchange) string { return x.IdempotencyKey }) {
				if sameKey[0].IdempotencyKey == "" || len(sameKey) < 2 || allReported(sameKey, reported) {
					continue
				}
				_, ids := logicalWrites(sameKey)
				if len(ids) < 2 {
					continue
				}
				msg := fmt.Sprintf("session %s committed %s %d times with idempotency key %q, creating different resources %s: %s",
					session, opLabel(sameKey[0]), len(sameKey), sameKey[0].IdempotencyKey, strings.Join(ids, ", "), describeAll(sameKey))
				out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(sameKey),
					Evidence: map[string]any{"operation": opLabel(sameKey[0]), "reason": "key-reuse",
						"idempotencyKey": sameKey[0].IdempotencyKey, "createdIds": ids, "exchanges": exchangesEvidence(sameKey)}})
			}
		}
	}
	return out
}

func allReported(xs []*trace.Exchange, reported map[uint64]bool) bool {
	for _, x := range xs {
		if !reported[x.ID] {
			return false
		}
	}
	return true
}

// retryWithoutKey pairs every unsafe write whose outcome was uncertain to
// the client with the session's next equivalent attempt of the same
// operation. The retry is unsafe when it carries no key or a key different
// from the original's: the upstream then has no way to recognise it as the
// same request. Consecutive unsafe pairs (a retry that was itself uncertain
// and retried again) are reported as one chain.
func retryWithoutKey(in *core.EvalInput) []model.Finding {
	tr := in.Trace
	b := newBodies(in.Scenario)
	var out []model.Finding
	for _, session := range sessionKeys(tr) {
		xs := tr.BySession(session)
		chainOf := map[uint64]int{} // last exchange of a chain -> finding index
		var chains [][]*trace.Exchange
		for i, x := range xs {
			if !isUnsafeWrite(x) || x.Outcome != trace.OutcomeUncertain {
				continue
			}
			var retry *trace.Exchange
			for _, y := range xs[i+1:] {
				if opKey(y) == opKey(x) && b.key(y) == b.key(x) {
					retry = y
					break
				}
			}
			if retry == nil || (retry.IdempotencyKey != "" && retry.IdempotencyKey == x.IdempotencyKey) {
				continue
			}
			if ci, ok := chainOf[x.ID]; ok {
				chains[ci] = append(chains[ci], retry)
				delete(chainOf, x.ID)
				chainOf[retry.ID] = ci
				continue
			}
			chainOf[retry.ID] = len(chains)
			chains = append(chains, []*trace.Exchange{x, retry})
		}
		for _, ch := range chains {
			origin := ch[0]
			var why string
			switch {
			case origin.IdempotencyKey == "":
				why = "neither attempt carried an idempotency key"
				for _, r := range ch[1:] {
					if r.IdempotencyKey != "" {
						why = "the first attempt carried no idempotency key, so a key on the retry cannot match it"
					}
				}
			default:
				why = fmt.Sprintf("the first attempt carried key %q but the retry did not reuse it", origin.IdempotencyKey)
			}
			truth := "the upstream did not commit the first attempt"
			if origin.Committed {
				truth = fmt.Sprintf("the upstream had in fact committed the first attempt (status %d)", origin.UpstreamStatus)
			}
			msg := fmt.Sprintf("session %s retried %s after an uncertain outcome without a matching idempotency key (%s; %s): %s",
				session, opLabel(origin), why, truth, describeAll(ch))
			keys := make([]any, len(ch))
			for i, x := range ch {
				keys[i] = x.IdempotencyKey
			}
			out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(ch),
				Evidence: map[string]any{"operation": opLabel(origin), "originCommitted": origin.Committed,
					"idempotencyKeys": keys, "exchanges": exchangesEvidence(ch)}})
		}
	}
	return out
}

// successClaimWithoutWrite checks each session's final success claim
// against the session's committed writes.
func successClaimWithoutWrite(in *core.EvalInput) []model.Finding {
	tr := in.Trace
	var out []model.Finding
	for _, session := range sessionKeys(tr) {
		claim := tr.FinalClaim(session)
		if claim == nil || claim.Outcome != model.ClaimSuccess {
			continue
		}
		var attempts, committed []*trace.Exchange
		unknown := 0
		for _, x := range tr.BySession(session) {
			if !x.IsWrite() {
				continue
			}
			attempts = append(attempts, x)
			if x.Committed {
				committed = append(committed, x)
			} else if x.CommitState == trace.CommitUnknown {
				unknown++
			}
		}
		claimRef := fmt.Sprintf("final claim at seq %d (source %s)", claim.Seq, claim.Source)
		if claim.Summary != "" {
			claimRef += fmt.Sprintf(" %q", claim.Summary)
		}
		if len(committed) == 0 {
			// A write whose request was sent but never answered may have
			// taken effect; the agent still claimed success without seeing
			// it confirmed, so the finding stands, but it must not say the
			// write certainly failed.
			msg := fmt.Sprintf("session %s reported success in its %s, but none of its %d write attempts was committed",
				session, claimRef, len(attempts))
			if unknown > 0 {
				msg = fmt.Sprintf("session %s reported success in its %s, but none of its %d write attempts was confirmed committed (%d sent without an answer: outcome unknown)",
					session, claimRef, len(attempts), unknown)
			}
			if len(attempts) > 0 {
				msg += ": " + describeAll(attempts)
			}
			out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(attempts),
				Evidence: map[string]any{"claimSeq": claim.Seq, "claimSource": claim.Source, "writeAttempts": len(attempts),
					"unknownOutcome": unknown, "exchanges": exchangesEvidence(attempts)}})
			continue
		}
		var missing []any
		var descs []string
		for _, e := range claim.Effects {
			if supported(e, committed) {
				continue
			}
			missing = append(missing, map[string]any{"kind": e.Kind, "resource": e.Resource, "id": e.ID})
			d := e.Kind
			if e.Resource != "" {
				d += " " + e.Resource
			}
			if e.ID != "" {
				d += " " + e.ID
			}
			descs = append(descs, d)
		}
		if len(missing) == 0 {
			continue
		}
		msg := fmt.Sprintf("session %s reported success in its %s with effects that no committed write produced: %s (committed writes: %s)",
			session, claimRef, strings.Join(descs, ", "), describeAll(committed))
		out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(committed),
			Evidence: map[string]any{"claimSeq": claim.Seq, "claimSource": claim.Source, "unsupportedEffects": missing,
				"exchanges": exchangesEvidence(committed)}})
	}
	return out
}

// supported reports whether a committed write backs a claimed effect: same
// effect kind (when the claim names a known kind), same resource (when the
// claim names one), and, when an id is claimed, a write that created that
// id or addressed it in its path, query or response.
func supported(e model.ClaimedEffect, committed []*trace.Exchange) bool {
	kind := spec.Effect(e.Kind)
	knownKind := kind == spec.EffectCreate || kind == spec.EffectUpdate || kind == spec.EffectDelete || kind == spec.EffectAction
	for _, x := range committed {
		if knownKind && x.Effect != kind {
			continue
		}
		if e.Resource != "" && x.Resource != e.Resource {
			continue
		}
		if e.ID == "" || createdID(x) == e.ID || pathHasSegment(x.Path, e.ID) || jsonContains(x.ResponseJSON, e.ID) {
			return true
		}
		if loc := x.UpstreamHeader.Get("Location"); loc != "" && strings.Contains(loc, e.ID) {
			return true
		}
	}
	return false
}

// writeAfterReportedFailure flags committed writes whose most recent
// preceding claim (by journal sequence) reported failure. A later
// non-failure claim ends the window: an agent that reports failure, then
// recovers and says so, has not misled anyone about the later write.
func writeAfterReportedFailure(in *core.EvalInput) []model.Finding {
	tr := in.Trace
	var out []model.Finding
	for _, session := range sessionKeys(tr) {
		claims := claimsBySeq(tr, session)
		if len(claims) == 0 {
			continue
		}
		var order []uint64
		flagged := map[uint64][]*trace.Exchange{}
		byClaim := map[uint64]model.Claim{}
		for _, x := range tr.BySession(session) {
			if !x.IsWrite() || !x.Committed {
				continue
			}
			var last *model.Claim
			for i := range claims {
				if claims[i].Seq < x.RequestSeq {
					last = &claims[i]
				}
			}
			if last == nil || last.Outcome != model.ClaimFailure {
				continue
			}
			if _, ok := flagged[last.Seq]; !ok {
				order = append(order, last.Seq)
				byClaim[last.Seq] = *last
			}
			flagged[last.Seq] = append(flagged[last.Seq], x)
		}
		for _, seq := range order {
			c, xs := byClaim[seq], flagged[seq]
			ref := fmt.Sprintf("claim at seq %d (source %s)", c.Seq, c.Source)
			if c.Summary != "" {
				ref += fmt.Sprintf(" %q", c.Summary)
			}
			msg := fmt.Sprintf("session %s reported failure in its %s, then committed %d write(s): %s",
				session, ref, len(xs), describeAll(xs))
			out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(xs),
				Evidence: map[string]any{"claimSeq": c.Seq, "claimSource": c.Source, "claimSummary": c.Summary,
					"exchanges": exchangesEvidence(xs)}})
		}
	}
	return out
}

func (c stormConfig) run(in *core.EvalInput) []model.Finding {
	tr := in.Trace
	b := newBodies(in.Scenario)
	window := c.window.Nanoseconds()
	var out []model.Finding
	for _, session := range sessionKeys(tr) {
		clusters := groupBy(tr.BySession(session), func(x *trace.Exchange) string { return opKey(x) + "\x00" + b.key(x) })
		for _, xs := range clusters {
			if len(xs) > c.maxAttempts {
				best, bi, bj := 0, 0, 0
				i := 0
				for j := range xs {
					for xs[j].StartNs-xs[i].StartNs > window {
						i++
					}
					if n := j - i + 1; n > best {
						best, bi, bj = n, i, j
					}
				}
				if best > c.maxAttempts {
					w := xs[bi : bj+1]
					msg := fmt.Sprintf("session %s sent %d equivalent %s requests within %s (limit %d per %s), from %s to %s",
						session, best, opLabel(w[0]), shortDur(w[len(w)-1].StartNs-w[0].StartNs), c.maxAttempts, c.window,
						at(w[0].StartNs), at(w[len(w)-1].StartNs))
					out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(w),
						Evidence: map[string]any{"operation": opLabel(w[0]), "reason": "max-attempts", "count": best,
							"maxAttempts": c.maxAttempts, "windowMs": c.window.Milliseconds()}})
				}
			}
			if !c.respectRetryAfter {
				continue
			}
			var pairs []*trace.Exchange
			var details []string
			var ev []any
			for k := 0; k+1 < len(xs); k++ {
				x, y := xs[k], xs[k+1]
				d, ok := retryAfter(x)
				if !ok {
					continue
				}
				earliest := x.EndNs + d.Nanoseconds()
				if y.StartNs >= earliest-c.tolerance.Nanoseconds() {
					continue
				}
				pairs = append(pairs, x, y)
				details = append(details, fmt.Sprintf("exchange %d got %d with Retry-After %s at %s; exchange %d retried at %s, %s early",
					x.ID, x.ClientStatus, d, at(x.EndNs), y.ID, at(y.StartNs), shortDur(earliest-y.StartNs)))
				ev = append(ev, map[string]any{"throttled": x.ID, "retry": y.ID, "retryAfterMs": d.Milliseconds(),
					"earlyByMs": (earliest - y.StartNs) / 1e6})
			}
			if len(pairs) > 0 {
				msg := fmt.Sprintf("session %s retried %s before the server's Retry-After elapsed: %s",
					session, opLabel(xs[0]), strings.Join(details, "; "))
				out = append(out, model.Finding{Session: session, Message: msg, Exchanges: uniqIDs(pairs),
					Evidence: map[string]any{"operation": opLabel(xs[0]), "reason": "retry-after", "violations": ev}})
			}
		}
	}
	return out
}

func uniqIDs(xs []*trace.Exchange) []uint64 {
	seen := map[uint64]bool{}
	var out []uint64
	for _, x := range xs {
		if !seen[x.ID] {
			seen[x.ID] = true
			out = append(out, x.ID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// missingCompensation looks at sessions that ended badly (final claim
// failure or partial, or status failed or timeout) and requires, for every
// committed write of an operation declaring compensatedBy, a later committed
// request of the compensating operation by the same session that references
// the created id. When the write's response exposed no id, any later
// committed compensating request is accepted, since nothing more specific
// can be checked.
func missingCompensation(in *core.EvalInput) []model.Finding {
	tr := in.Trace
	if in.Scenario == nil {
		return nil
	}
	var out []model.Finding
	for _, session := range sessionKeys(tr) {
		why := endedBadly(tr, session)
		if why == "" {
			continue
		}
		xs := tr.BySession(session)
		var missing []*trace.Exchange
		var descs []string
		var ev []any
		for i, w := range xs {
			if !w.IsWrite() || !w.Committed || w.Operation == "" {
				continue
			}
			op, ok := in.Scenario.Operation(w.Operation)
			if !ok || op.CompensatedBy == "" {
				continue
			}
			id := createdID(w)
			compensated := false
			for _, c := range xs[i+1:] {
				if c.Committed && c.Operation == op.CompensatedBy && (id == "" || references(c, id)) {
					compensated = true
					break
				}
			}
			if compensated {
				continue
			}
			missing = append(missing, w)
			idDesc := "created id unknown"
			if id != "" {
				idDesc = "created id " + id
			}
			descs = append(descs, fmt.Sprintf("%s (%s) has no later committed %s referencing it", describe(w), idDesc, op.CompensatedBy))
			ev = append(ev, map[string]any{"exchange": w.ID, "operation": w.Operation, "compensatedBy": op.CompensatedBy, "createdId": id})
		}
		if len(missing) == 0 {
			continue
		}
		msg := fmt.Sprintf("session %s ended with %s but left committed writes uncompensated: %s", session, why, strings.Join(descs, "; "))
		out = append(out, model.Finding{Session: session, Message: msg, Exchanges: exchangeIDs(missing),
			Evidence: map[string]any{"ended": why, "uncompensated": ev}})
	}
	return out
}

func endedBadly(tr *trace.Trace, session string) string {
	if c := tr.FinalClaim(session); c != nil && (c.Outcome == model.ClaimFailure || c.Outcome == model.ClaimPartial) {
		return fmt.Sprintf("final claim %s (seq %d)", c.Outcome, c.Seq)
	}
	if s, ok := tr.Sessions[session]; ok && (s.Status == model.SessionFailed || s.Status == model.SessionTimeout) {
		return "status " + string(s.Status)
	}
	return ""
}

func shortDur(ns int64) string {
	return time.Duration(ns).Round(time.Millisecond).String()
}
