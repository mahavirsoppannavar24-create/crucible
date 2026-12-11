# Reproducibility, replay and statistics

Crucible's central claim is that a verdict about a nondeterministic agent can be
trusted and investigated. In practice that means three things: a failing trial can be
reproduced, every observation behind a verdict can be checked, and the scenario
verdict is a sound statistical statement about many trials. This document states
precisely what Crucible guarantees in each of these areas, under which conditions,
and where the guarantees stop.

Mechanisms are described in [architecture.md](architecture.md). Results of executed
verification runs are in [verification.md](verification.md).

## 1. Determinism

### 1.1 What is a function of the seed

Every decision Crucible itself makes is a pure function of the run seed and a list of
labels:

```
Derive(parent, l1, ..., lk) = first 8 bytes, big-endian, of
    SHA-256( be64(parent) || be32(len(l1)) || l1 || ... || be32(len(lk)) || lk )
Uniform(parent, labels...)  = top 53 bits of Derive(...) / 2^53
```

| Decision | Derivation |
|---|---|
| trial seed | `Derive(run seed, "trial", scenario, index)` |
| `${trial.uid}` | top 48 bits of `Derive(trial seed, "uid")`, 12 hex digits |
| session seed (`CRUCIBLE_SEED`) | `Derive(trial seed, "session", session key)` |
| session `traceparent` | from the session seed |
| scheduler (PCT permutation and change points, random choices) | a PCG generator seeded from `Derive(trial seed, "schedule")`, consumed in a fixed order |
| probabilistic fault firing | `Uniform(trial seed, "fault", rule, scope key, occurrence)` |
| latency jitter | the same address with a different label |

Decisions are addressed by labels, not drawn from a shared stream. Their values
therefore do not depend on how many other decisions were taken before them or in what
order concurrent sessions consumed them. The derivation is defined over bytes and
can be reproduced in any language. Golden tests pin the labels, because changing one
would break reproduction of every recorded run.

The run seed is chosen with `--seed` or `trials.seed`, or drawn from the operating
system's CSPRNG and recorded in the run. Reports and `explain` print it.

### 1.2 What is not a function of the seed

The agent's own behaviour, including model sampling, its internal concurrency and its
timing; the responses and state of live upstreams and databases; and wall-clock
timing. Crucible does not control these. It records them, and it makes the scenarios
that depend on them reproducible through replay (section 2) rather than through the
seed.

### 1.3 Live reproduction from a seed

Running the same bundle with the same `--seed` reproduces every decision Crucible
makes. Fault decisions are the same at the same occurrence counts, and the scheduler
takes the same choices from the same enabled sets. The whole trial is reproduced when,
in addition:

- the agent issues the same requests in the same per-session order (a deterministic
  scripted agent does; an LLM-driven agent in general does not);
- no scheduling decision stalled. A stall marks the schedule `reproducible: false`
  in the trial result, because the enabled set at that point depended on timing;
- trial-scope fault counting across concurrent sessions is ordered by a scheduler.
  Without interleaving control, the order in which concurrent sessions reach an
  upstream is timing, so a trial-scope `nth`, `first`, `every` or `probability` rule
  over several sessions can fire on a different request. `crucible validate` warns
  about this configuration, and session-scope counting is always deterministic. With
  the `race` strategy, the requests one decision releases together are fault-planned
  one at a time in the order of the recorded choice, so their occurrence counts do
  not depend on which goroutine runs first;
- the systems of record start from the same state. Setup steps and
  `${trial.uid}`-namespaced data are the scenario author's tools for that. Note that
  `${trial.uid}` and seed-derived idempotency keys repeat when the same seed is run
  again. Against a service that remembers idempotency keys, a second run with the same
  seed can therefore receive stored responses from the first run.

`CRUCIBLE_NOW`, the logical "now" given to sessions, has one-second resolution.

### 1.4 Exhaustive exploration

With `strategy: exhaustive`, consecutive trials visit schedules in strictly
increasing lexicographic order, so no schedule is visited twice. The search is
exhaustive up to `maxSchedules` when every enabled set is a function of the choices
taken before it. The barrier provides this for agents whose requests depend only on
the responses they received. A trial whose schedule was not reproducible still yields
a well-defined successor, but the exploration can then skip or revisit
interleavings. Such trials are listed in the report (`nonReproducibleSchedules`),
and the exploration is marked inexact: its verdict is `inconclusive` unless no
outcome of the skipped interleavings could change it.

The report states how far the exploration went (`exploration`: budget, schedules
explored, why it stopped, and whether it is complete). Explored schedules are the
trials from index 0 up to the first missing, cancelled or schedule-less trial. When
exploration ended before its budget (a trial recorded no schedule, or the run ended),
the unexplored schedules are treated as missing outcomes, under the same rule as a
truncated fixed-count run (section 4.2). A declared `maxSchedules` budget or a
sequential decision is an intended stop: the verdict stands, and the reason says that
other interleavings were not explored.

### 1.5 PCT

For a concurrency bug of depth `d` among `n` sessions with `k` scheduling decisions,
PCT finds the bug in one trial with probability at least `1/(n * k^(d-1))`
(Burckhardt et al., 2010). Crucible uses `concurrency.maxSteps` as `k`. The bound
applies to the actual number of scheduling decisions per trial, so set `maxSteps`
close to that number. With a much larger value, change points tend to fall after the
decisions that matter. Detection over N trials is at least `1 - (1 - p)^N` under that
bound.

## 2. Replay

### 2.1 What replay guarantees

`crucible replay` re-executes the agent against a recorded trial and guarantees the
following:

- **The recorded target is not trusted by default.** A run directory can come from
  anyone, and its bundle names the commands to start, the variables they inherit and
  the secret references to resolve. Replay therefore runs the target and plugins of a
  local environment given with `--env` (upstream declarations, scenarios, redaction
  rules and vars still come from the recording, because they decide matching and
  judging), or, with `--trust-recorded-target`, the ones recorded in the bundle after
  the operator has reviewed them. With neither, replay refuses with exit 3 before
  anything is resolved or started, and lists what the bundle would run. Every
  decision is written to the audit log (action `replay-target`). `explain` and the
  reports print replay commands with `--env` set to the run's environment.
- **No system of record is contacted.** Upstream and model-provider responses come
  from the recording. Probes are answered from recorded snapshots. Setup and teardown
  do not run.
- **Recorded faults are re-applied** to the matched exchanges, with the same client-
  observable effect. Injected latency is always reproduced. Streamed bodies are
  re-emitted with their recorded chunk timings under `--pacing original` (default),
  or at once under `--pacing fast`.
- **The recorded schedule is enforced** as a forced prefix. A recorded choice that
  is not enabled is journaled and makes the schedule not reproducible. It is never
  ignored silently.
- **Every request is matched or reported.** Within one `(session, upstream)` stream,
  a live request may match any recorded exchange not yet consumed whose recorded
  predecessors have all been consumed: recorded exchange j follows i when i's
  response was journaled before j's request. Requests a session had in flight
  together may therefore arrive in either order; requests it sent one after another
  must arrive in that order. Among eligible exchanges the first content match in
  recorded order is taken. A request that matches none is a divergence. The agent receives 502 with `Crucible-Divergence: 1` and a JSON body
  of field diffs. The divergence is journaled with diffs against the closest recorded
  candidate, the trial is aborted with verdict `diverged`, and the command exits 6.
  Recorded exchanges the agent never requested are reported as `missing_request`.
  Crucible never answers an unmatched request with a guessed or nearest response.
- **The replay is itself a run** with its own run directory and journals, linked to
  the original (`replayOf`). It presents the original run identity to the agent
  (`CRUCIBLE_RUN_ID`, run seed and label template variables), so recorded requests
  that embed them still match.

The command prints, per trial, whether the replayed verdict and failure signature
equal the recorded ones, and the number of divergences.

### 2.2 What replay compares, and what it ignores

The comparison covers method, path, sorted query, headers and body. It excludes
hop-by-hop headers, the built-in volatile headers (`Date`, `User-Agent`,
`traceparent`, `tracestate`, `Content-Length`, `X-Request-Id`) and
`replay.ignoreHeaders`. JSON bodies are compared structurally without the
`replay.ignoreJSON` pointers. With `replay.volatile: auto`, UUIDs, RFC 3339 timestamps
and redaction tags are alpha-renamed consistently in both directions. With `off`,
UUIDs and timestamps are compared byte for byte. Redaction tags are aliased in both
modes, because each run redacts under a fresh key; a tag's rule name must still
match. Headers that Crucible injects from the environment
(credentials) are never journaled and never compared.

Live requests pass through the replay run's redactor before comparison, because the
recording holds only redacted values. As a consequence, two requests that differ only
inside a redacted value cannot be told apart by replay.

### 2.3 Conditions and limits

- Replay re-runs the agent, so the target must be runnable. Its own secret references
  must resolve (a missing one is a configuration error naming it). With `--env`, only
  the secret references of the local target and plugins are resolved; references that
  only the recorded bundle names (upstream headers, database DSNs) are never read, and
  the guard does not resolve DSN secrets in replay because nothing is contacted.
- Claims from `llm` and `plugin` extractors are taken from the recording, so replay
  makes no model call and needs no provider key. A `recorded_claims` journal note per
  session says whether the replayed output differs from the output those claims were
  extracted from. A recorded extraction failure is reproduced as an `error` trial.
  `cel` extraction is a pure function of the output and is evaluated again.
- Replay reproduces the agent's environment, not its internal randomness. An
  LLM-driven agent whose model calls are recorded receives the recorded completions,
  so its decisions follow the recording as long as its own code is deterministic
  given those responses. If it is not, the first differing request is reported as a
  divergence.
- Response bodies captured beyond `proxy.maxBodyBytes` were truncated in the journal,
  and replay serves the captured prefix.
- Exchanges that never received an upstream response in the recording receive no
  response in replay, as live.
- Replaying a whole run skips trials recorded as `error` or `cancelled`. Replaying
  one trial by index replays it whatever its verdict, provided it has a journal.
- The replayed trials keep their original indexes, and their outcomes are consumed
  in index order as a sequence of their own: a replay of trial 7 alone reports one
  valid outcome. Exploration completeness is not evaluated for a replay of selected
  trials; it belongs to the run that explored.
- **Exit codes reflect the replayed verdicts, not fidelity alone**: error 4 >
  diverged 6 > fail 1 > pass 0, and 2 when nothing was replayed. A faithfully
  reproduced failing trial exits 1. Divergence is the signal that reproduction
  failed.

## 3. Evidence integrity

- **Every observation is journaled before it is used.** Assertions, analyzers,
  reports and `explain` consume the trace built from the journal, never in-memory
  state that was not journaled. Probe snapshots handed to assertions are the redacted
  rows that were journaled, so a live evaluation and a replayed evaluation see the
  same values.
- **Journals are tamper-evident.** Each line's hash covers the previous hash and the
  stored event bytes. The head is recorded in the trial result, and `crucible journal
  verify` checks the chain, gap-free sequence numbers and payload consistency.
  Integrity rests on the head being stored separately (in `result.json`, or in the
  coordinator's database). A journal file rewritten together with its result file is
  not detected.
- **Crash behaviour.** Journals are flushed per event, so a crash leaves a verifiable
  prefix. `result.json` is written last, so a trial without it is not recorded and is
  not counted. Locally such a trial is simply missing. In distributed mode its lease
  expires and it is re-executed.
- **Redaction precedes storage.** Headers, query strings, bodies, snapshot rows,
  ingested spans and session output are redacted before they are journaled or stored.
  Redaction is pattern- and key-based. A secret in a form no rule recognizes, that is
  not the literal value of a declared secret reference, is not redacted.
- **Ground truth versus client view.** For every exchange the journal records
  separately what the upstream returned and what the client received. `committed` is
  derived from the upstream side only.

Limits on the observations themselves:

- Claims from a subprocess claims file are polled every 50ms, so a claim's sequence
  number relative to concurrently proxied exchanges is accurate to that interval.
  Temporal checks such as write-after-reported-failure rely on it.
- Exchanges still in flight after `timeouts.quiesce` are aborted and journaled as
  `proxy_error`. Their upstream effect, if any, is visible only to the `after`
  probes.
- Times of ingested spans come from the agent's clock.

## 4. Verdicts

### 4.1 Trial verdict

In precedence order: `cancelled`, `diverged`, `error`, `fail`, `pass` (see
[architecture.md](architecture.md#verdict-rules-in-precedence-order)). The rules
that matter for statistics:

- `error` means Crucible could not establish what happened: setup or a probe failed,
  the agent could not be driven at all, claim extraction failed, an evaluator failed
  internally, or the journal could not be written. Agent misbehaviour (non-zero exit,
  a 5xx from an HTTP agent, an invalid claim) is a session outcome, not an error.
- `fail` means an error-severity assertion or analyzer finding, or a session that
  timed out or crashed. An assertion that cannot be evaluated counts as failed.
- Warnings never change a verdict.

### 4.2 Scenario verdict

Only `pass` and `fail` trials are **valid** and enter the statistics. The scenario
verdict is the first rule that applies:

1. `diverged` if any trial diverged.
2. `error` if no trial is valid.
3. `inconclusive` if the number of `error` trials up to the stopping decision exceeds
   `trials.maxErrors` (default 3). Errors among trials still running after a decision
   cannot undo it.
4. With `trials.sequential`: `pass` if the SPRT accepted, `fail` if it rejected,
   `inconclusive` if it was exhausted or undecided.
5. Otherwise the pass criterion: with `observed` (default), `pass` when
   `passes >= minRate * valid` (compared on counts, so 9/10 against 0.9 passes); with
   `lower-bound`, `pass` when the interval's lower bound is at least `minRate`.
   `minRate` defaults to 1.0, so by default every valid trial must pass.

A fixed-count scenario whose planned trials did not all produce an outcome (the run
was interrupted or cancelled, trials are missing, or valid outcomes lie after a gap)
is checked at both extremes: every unfinished trial failing, and every unfinished
trial passing. Both the observed rate and the interval's lower bound are monotone in
the number of passes at a fixed sample size, so the outcome is certain exactly when
the two extremes agree. If they agree, the pass or fail stands and the reason says it
holds whatever the unfinished trials would have shown. Otherwise the scenario is
`inconclusive` (exit 5). Error trials within `maxErrors` are outcomes the run
accounted for, not unfinished ones. An interrupted run with one failure under the
default `minRate` of 1 is therefore still a `fail`.

The process exit code takes the most severe scenario verdict: infrastructure 4,
diverged 6, failed 1, inconclusive 5 (0 with `--allow-inconclusive`), pass 0. A
regression against `--baseline` also exits 1.

## 5. Statistics

All statistics are pure functions without randomness, clocks or I/O. Identical
inputs give identical outputs on a given platform. Across architectures the last bits
of floating-point results can differ, so reports round to a fixed number of
significant digits. Every statistic is tested against reference values generated with
SciPy and committed as fixtures; the Go tests do not run Python.

### 5.1 Order of outcomes and surplus

Stopping rules consume trial outcomes **in trial-index order, as a contiguous
prefix**. A decision is therefore a function of the ordered outcome sequence. Parallel
local runs (`trials.parallel`), distributed runs, and runs whose trials completed in
any order make the same decision as a sequential run with the same outcomes. Trials
that completed beyond the decision are recorded and listed as `surplus` but do not
enter the statistics. Valid outcomes recorded after a gap in the index sequence are
listed as `afterGap` and also excluded. Every trial in the report carries its
membership: `counted`, `surplus`, `after-gap` or `not-valid`.

### 5.2 Intervals

- **Wilson score** (default), without continuity correction. Bounds are exactly 0
  at `x = 0` and exactly 1 at `x = n`.
- **Clopper-Pearson** via beta quantiles: `low = B^-1(a/2; x, n-x+1)`,
  `high = B^-1(1-a/2; x+1, n-x)`. Coverage is at least the nominal confidence for
  every true proportion, at the cost of width.

Confidence defaults to 0.95. At the small n typical of agent trials the intervals are
wide. With 3 trials all passing, the Wilson 95% interval is roughly [0.44, 1.00].
That is the intended reading: a handful of passes does not establish reliability.
### 5.3 Sequential testing (truncated SPRT)

Configured by `trials.sequential {p0, p1, alpha, beta, minTrials}` with
`0 < p1 < p0 < 1`. It tests H0: p = p0 (acceptable) against H1: p = p1
(unacceptable):

```
LLR = passes * ln(p1/p0) + failures * ln((1-p1)/(1-p0))
accept H0 (scenario passes) when LLR <= ln(beta / (1 - alpha))
reject H0 (scenario fails)  when LLR >= ln((1 - beta) / alpha)
```

No decision is taken before `minTrials` (default 5) valid outcomes. After
`trials.count` valid outcomes without a decision, the test is exhausted and the
scenario is inconclusive. The LLR is recomputed from the counts rather than
accumulated, so equal sequences give bit-identical decisions. Defaults are
`alpha = 0.05` and `beta = 0.10`.

Wald's boundaries keep the error rates approximately at `alpha` and `beta` for the
simple hypotheses p0 and p1. Truncation and the minimum make early decisions more
conservative, not less. The test says nothing precise about true pass rates strictly
between p1 and p0, where it tends to run to the trial limit. `crucible validate` warns
when `trials.count` or `minTrials` leaves too little room for an all-pass sequence to
reach the accept boundary.

### 5.4 pass^k and flake classes

pass^k, the probability that k independent trials all pass, is estimated with the
unbiased estimator `C(c, k) / C(n, k)` over the counted trials, for each `k` in
`statistics.passK` (default `[1]`), and only for `k <= n`. A scenario is
`stable-pass`, `stable-fail` or `flaky` (0 < passes < n). Failed trials are grouped by
failure signature: the sorted names of failed error-severity assertions and
analyzers. Each group reports a count and example trials.

### 5.5 Fault attribution

For each fault rule, the counted trials are split into those in which the rule fired
at least once and those in which it did not. The failure rates of the two groups are
compared with a two-sided Fisher exact test, and the p-values are Benjamini-Hochberg
adjusted across the scenario's testable rules (`statistics.compare.fdr`). A rule that
fired in every counted trial or in none has no contrast and is not tested.

Every result is labelled `association`. Whether a rule fires at least once in a trial
depends on how many matching requests the agent made, which happens after, and can
itself be a symptom of, the agent's behaviour. This holds for `probability` rules as
well: their draws are randomized per request, but the split "fired at least once" is
not. A randomized contrast would need the outcome of each rule's first draw in every
trial where the rule's matcher matched, which the trial results do not record.

### 5.6 Regression detection

`crucible compare <baseline> <candidate>` and `crucible run --baseline` test every
scenario present in both runs for a drop in pass rate. They use exactly the counted
trials of each report:

- **Test.** One-sided, H1: p_candidate < p_baseline.
  - `barnard` (default): Barnard's exact unconditional test with the pooled score
    statistic. The rejection region is the set of outcome pairs whose statistic is at
    least the observed one, decided with exact integer arithmetic, so mathematically
    tied pairs are always included. The p-value is the supremum of the region's
    probability over the nuisance parameter. That supremum is located on a
    1000-point grid and refined by golden-section search around the three best local
    maxima, so it is a numerical maximization. On tables with tied statistics,
    Crucible's p-values can be slightly larger than SciPy's `barnard_exact`, which
    decides ties in floating point and can drop tied pairs. Sample sizes with
    `n_c * n_b > 10^8` are refused; use Fisher there.
  - `fisher`: Fisher's exact test, lower tail, conditional on both margins.
- **Effect size.** `p_c - p_b` with Newcombe's hybrid score interval (method 10),
  built from the two Wilson intervals at the report confidence.
- **Multiplicity.** With `fdr > 0` (default 0.05), p-values are Benjamini-Hochberg
  adjusted across the compared scenarios, and a regression is flagged when
  `q <= fdr`. This controls the false discovery rate for independent or positively
  dependent tests. With `--fdr 0`, each scenario is tested at `--alpha`.
- **Not tested.** Scenarios without valid trials on one side are reported but not
  tested. Scenarios present in only one run are listed. A changed scenario
  specification between the runs is noted, and the test still runs.

The comparison detects drops only. An improvement is reported as a positive effect
and is never flagged.

## 6. Distributed execution

With a coordinator on PostgreSQL and any number of workers:

- **At-least-once execution.** A leased trial whose worker crashes, partitions or
  stops heartbeating is re-executed after its lease expires by the database clock,
  up to `--max-attempts` (default 3) leases. Clock skew between workers and the
  coordinator does not affect expiry.
- **Exactly one recorded result per trial.** A completion is accepted only under the
  task's current fencing token, the result row is keyed by the trial, and a retried
  accepted completion is acknowledged without change. A late completion from a worker
  whose lease was taken over is rejected (`stale_fence`). A worker whose heartbeat is
  rejected aborts the trial.
- **No lost trial.** A trial that exhausts its attempts receives a recorded `error`
  result ("worker lost N times") with no journal. Nothing is fabricated, and the
  trial counts toward `maxErrors`. The result carries the trial seed a worker would
  have used, derived from the scenario's `trials.seed` when it pins one.
- **The error budget is enforced.** The coordinator charges `error` and `diverged`
  verdicts to `trials.maxErrors` in trial-index order over the same contiguous prefix
  the stopping rule consumes. When the budget is exceeded, the scenario stops: its
  pending tasks are cancelled, and trials already leased finish and are recorded as
  surplus. A scenario whose agent cannot be driven at all therefore executes
  `maxErrors + 1` trials, not its whole budget.
- **Same decisions as a local run.** The coordinator rebuilds the stopping rule from
  the recorded results in index order on every completion, so the scenario decision
  equals that of a local run with the same seed and the same trial outcomes.
  Nothing about the rule lives outside the database, so a coordinator restart
  continues where it stopped.
- **Bounded concurrency per target.** Leased trials per concurrency key never exceed
  `limits.maxConcurrentTrials`. The count is taken under the key's row lock.
- **Cancellation.** Pending tasks are cancelled at once. Leased tasks see
  `cancel_requested` on their next heartbeat, and the run becomes `cancelled` when
  none remain leased.

What this does **not** give:

- **Exactly-once side effects.** A re-executed trial runs the agent again against the
  systems of record. The duplicate attempt is confined only by the scenario's own
  measures: `${trial.uid}` (stable across attempts) to namespace created data, and
  idempotent setup and teardown. Scenarios that do not namespace their data can
  observe a previous attempt's effects.
- **Cancellation of work already leased at a decision.** In sequential scenarios,
  only pending tasks are cancelled when the stopping rule decides. Trials already
  leased run to completion and are recorded as surplus.
- **Prompt recovery.** A crashed worker's trials wait for lease expiry (`--lease-ttl`,
  default 30s) and then the retry backoff.

## 7. Summary of limitations

- Live reproduction from a seed covers Crucible's decisions; reproducing the agent's
  behaviour requires replay.
- Replay contacts no system of record and no model provider, and it cannot
  distinguish requests that differ only inside redacted values.
- When the scheduler holds one session's concurrent requests to the same upstream,
  their place in the schedule is named by their per-session sequence number, which
  is assigned in arrival order. In that case a replay releases them in live arrival
  order: each still receives its own recorded response and fault, and no divergence
  is reported, but the agent may receive the two responses in the reverse of the
  recorded order.
- A stalled scheduling decision makes the trial's schedule non-reproducible. This is
  recorded, not hidden.
- Journal tamper evidence depends on the separately stored head.
- Statistical guarantees are those of the named methods under their assumptions:
  trials are treated as independent Bernoulli outcomes. Effects that make trials
  dependent, such as state leaking between trials or a shared rate limit, are
  outside the model.
- Interposition does not cover traffic the agent sends to hosts it was not given
  through Crucible.
