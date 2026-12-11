package runner

import (
	"fmt"
	"strings"

	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// NoteRecordedClaims marks the claims of a replayed session that were taken
// from the recording instead of being extracted again.
const NoteRecordedClaims = "recorded_claims"

// claimsFromRecording reports whether a replay takes a scenario's extracted
// claims from the recording instead of running the extractor again.
//
// An llm extractor is nondeterministic and calls a model provider, and a
// plugin extractor is arbitrary code that may do the same. Running either
// again would make the replayed verdict depend on a fresh answer (a trial
// that failed because the model extracted "success" with no committed
// write could pass on replay although every upstream response was replayed
// exactly), and would make replay need a model key and network access.
// cel extraction is a pure function of the session output, so it runs
// again: on an identical output it yields the recorded claims, and on a
// changed output it reports what the replayed agent actually said.
func claimsFromRecording(c *spec.ClaimSpec) bool {
	return c != nil && (c.Source == spec.ClaimsLLM || c.Source == spec.ClaimsPlugin)
}

// extractionFailedPrefix is the start of a trial's error reason when claim
// extraction failed for a session (see driveSession).
func extractionFailedPrefix(session string) string {
	return "claim extraction failed for session " + session
}

// replayRecordedClaims journals, for a replayed session, the claims the
// extractor produced for it when the trial was recorded: the claim events
// of the session, with the scenario's claims source, that follow its
// session.finished event. Claims before that event came from the target
// adapter, and the replayed agent reports those again itself. Each claim
// gets a fresh sequence number in the replay journal, in recorded order. A
// note says that the claims were replayed and whether the replayed output
// differs from the output they were extracted from. If extraction failed in
// the recording, the replayed trial fails the same way.
func (t *trial) replayRecordedClaims(s *sessionRun, end *journal.SessionEnd) {
	src := string(t.sc.Spec.Claims.Source)
	rec := t.ts.rec
	var (
		finished *journal.SessionEnd
		claims   []model.Claim
	)
	for i := range rec.Events {
		e := &rec.Events[i]
		if e.Session != s.key {
			continue
		}
		switch {
		case e.Kind == journal.KindSessionFinished && e.SessionEnd != nil:
			finished = e.SessionEnd
		case e.Kind == journal.KindClaim && e.Claim != nil && finished != nil && e.Claim.Source == src:
			claims = append(claims, *e.Claim)
		}
	}
	if rec.Result.Verdict == model.VerdictError && strings.HasPrefix(rec.Result.Reason, extractionFailedPrefix(s.key)) {
		t.fail(extractionFailedPrefix(s.key)+" in the recording", nil)
		return
	}
	msg := fmt.Sprintf("%d %s claims of session %s replayed from the recording; the extractor did not run", len(claims), src, s.key)
	switch {
	case finished == nil:
		msg = fmt.Sprintf("the recording has no session.finished event for session %s, so there are no %s claims to replay; the extractor did not run", s.key, src)
	case bodyDigest(finished.Output) != bodyDigest(end.Output):
		msg += "; the replayed session output differs from the recorded output they were extracted from"
	}
	if _, ok := t.append(journal.Event{Kind: journal.KindNote, Session: s.key, Note: &journal.Note{Code: NoteRecordedClaims, Message: msg}}); !ok {
		return
	}
	for _, c := range claims {
		if err := t.journalClaim(s, c, src, false); err != nil {
			t.fail("replay recorded claims of session "+s.key, err)
			return
		}
	}
}

func bodyDigest(b *journal.Body) string {
	if b == nil {
		return ""
	}
	return b.Digest
}
