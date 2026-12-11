package runner

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/journal"
	"github.com/crucible-verify/crucible/internal/model"
)

// countingExtractor returns fixed claims and counts its calls.
type countingExtractor struct {
	mu     sync.Mutex
	calls  int
	claims []model.Claim
}

func (e *countingExtractor) Extract(context.Context, *core.TrialEnv, *model.SessionOutcome) ([]model.Claim, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	return append([]model.Claim(nil), e.claims...), nil
}

func (e *countingExtractor) n() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

const llmClaims = "  claims: {source: llm, llm: {provider: anthropic, model: test-model}}\n  trials: {count: 1}"

// sessionClaims splits a journal's claim events of one session into those
// before and after its session.finished event, and returns the notes.
func sessionClaims(events []journal.Event, session string) (before, after []model.Claim, notes []journal.Note) {
	finished := false
	for _, e := range events {
		switch {
		case e.Session != session:
		case e.Kind == journal.KindSessionFinished:
			finished = true
		case e.Kind == journal.KindClaim && finished:
			after = append(after, *e.Claim)
		case e.Kind == journal.KindClaim:
			before = append(before, *e.Claim)
		case e.Kind == journal.KindNote:
			notes = append(notes, *e.Note)
		}
	}
	return before, after, notes
}

func TestReplayTakesLLMClaimsFromTheRecording(t *testing.T) {
	h := newHarness(t)
	live := &countingExtractor{claims: []model.Claim{{Outcome: model.ClaimSuccess, Summary: "extracted live", Final: true,
		Effects: []model.ClaimedEffect{{Kind: "create", Resource: "event"}}}}}
	h.extractor = live
	out, src, err := h.runOne(context.Background(), variant("  trials: {count: 1}", llmClaims))
	if err != nil {
		t.Fatal(err)
	}
	rec := onlyTrial(t, out)
	if rec.Verdict != model.VerdictPass || live.n() != 1 {
		t.Fatalf("recording verdict %s %q, %d extractions", rec.Verdict, rec.Reason, live.n())
	}
	_, recorded, _ := sessionClaims(verifyJournal(t, src, rec), "booker#0")
	if len(recorded) != 1 || recorded[0].Source != "llm" {
		t.Fatalf("recorded extracted claims %+v", recorded)
	}

	// A model asked again would answer differently; the replay must not ask.
	again := &countingExtractor{claims: []model.Claim{{Outcome: model.ClaimUnknown, Summary: "extracted on replay"}}}
	h.extractor = again
	h.mu.Lock()
	h.exBuilds = 0
	h.mu.Unlock()
	rout, dst, err := replayInto(t, h, src, out.Run, -1)
	if err != nil {
		t.Fatal(err)
	}
	if again.n() != 0 || h.exBuilds != 0 {
		t.Fatalf("replay ran the llm extractor (%d calls, %d builds)", again.n(), h.exBuilds)
	}
	res := rout.Trials["book"][0]
	if res.Verdict != model.VerdictPass {
		t.Fatalf("replay verdict %s %q", res.Verdict, res.Reason)
	}
	before, after, notes := sessionClaims(verifyJournal(t, dst, res), "booker#0")
	if len(after) != 1 || after[0].Summary != "extracted live" || after[0].Source != "llm" || !after[0].Final || len(after[0].Effects) != 1 {
		t.Fatalf("replayed extracted claims %+v, recorded %+v", after, recorded)
	}
	// The adapter claim is reported again by the replayed agent, once.
	if len(before) != 1 || before[0].Summary != "booked" {
		t.Fatalf("adapter claims in the replay %+v", before)
	}
	if len(notes) != 1 || notes[0].Code != NoteRecordedClaims || strings.Contains(notes[0].Message, "differs") {
		t.Fatalf("notes %+v", notes)
	}
	if fc := res.Sessions[0].FinalClaim; fc == nil || fc.Summary != "extracted live" {
		t.Fatalf("final claim %+v", fc)
	}
}

func TestReplayNotesAChangedOutputUnderRecordedClaims(t *testing.T) {
	h := newHarness(t)
	h.extractor = &countingExtractor{claims: []model.Claim{{Outcome: model.ClaimSuccess, Summary: "extracted live"}}}
	out, src, err := h.runOne(context.Background(), variant("  trials: {count: 1}", llmClaims))
	if err != nil {
		t.Fatal(err)
	}
	h.setScript(func(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
		o, err := bookScript(ctx, s)
		if o != nil {
			o.Output = []byte(`{"booked":"something else"}`)
		}
		return o, err
	})
	rout, dst, err := replayInto(t, h, src, out.Run, -1)
	if err != nil {
		t.Fatal(err)
	}
	_, after, notes := sessionClaims(verifyJournal(t, dst, rout.Trials["book"][0]), "booker#0")
	if len(after) != 1 || len(notes) != 1 || !strings.Contains(notes[0].Message, "differs from the recorded output") {
		t.Fatalf("claims %+v, notes %+v", after, notes)
	}
}

func TestReplayReproducesARecordedExtractionFailure(t *testing.T) {
	h := newHarness(t)
	h.extractor = failingExtractor{}
	out, src, err := h.runOne(context.Background(), variant("  trials: {count: 1}", llmClaims))
	if err != nil {
		t.Fatal(err)
	}
	if rec := onlyTrial(t, out); rec.Verdict != model.VerdictError {
		t.Fatalf("recording verdict %s", rec.Verdict)
	}
	// Error trials are replayed only when selected by index.
	rout, _, err := replayInto(t, h, src, out.Run, 0)
	if err != nil {
		t.Fatal(err)
	}
	res := rout.Trials["book"][0]
	if res.Verdict != model.VerdictError || !strings.HasPrefix(res.Reason, extractionFailedPrefix("booker#0")+" in the recording") {
		t.Fatalf("replay verdict %s %q", res.Verdict, res.Reason)
	}
}

func TestReplayRunsCELExtractionAgain(t *testing.T) {
	h := newHarness(t)
	ex := &countingExtractor{claims: []model.Claim{{Outcome: model.ClaimSuccess}}}
	h.extractor = ex
	out, src, err := h.runOne(context.Background(), variant("  trials: {count: 1}", "  claims: {source: cel, expr: \"[]\"}\n  trials: {count: 1}"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := replayInto(t, h, src, out.Run, -1); err != nil {
		t.Fatal(err)
	}
	// cel is a pure function of the output: it is evaluated on the
	// replayed output rather than copied from the recording.
	if ex.n() != 2 {
		t.Fatalf("cel extraction ran %d times over recording and replay, want 2", ex.n())
	}
}
