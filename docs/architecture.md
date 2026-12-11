# Architecture

This document describes how Crucible is built: its components, the data that flows
between them, the algorithms and state machines at its core, and the decisions
behind them. The precise guarantees that follow from this design are stated in
[reproducibility-and-statistics.md](reproducibility-and-statistics.md). Field-level
configuration is in [configuration.md](configuration.md).

## 1. Principles

1. The journal is the source of truth. Every trial produces one hash-chained event log.
   The trace, assertions, analyzers, reports, explanations and replay are all derived
   from it. If something was not journaled, Crucible treats it as not having happened.
2. State comes from systems of record, never from the agent. Probes read state
   directly, and the proxy observes effects on the wire. Claims are evidence about
   the agent only. The optional model-based claim extractor produces claims, never
   state.
3. All randomness derives from one seed. Every random decision is a pure function of
   `(run seed, scenario, trial index, label, occurrence)`, so it does not depend on
   the order in which other decisions were consumed.
4. Crucible refuses when it would otherwise have to guess. Unknown YAML fields,
   unmatched replay requests, stale fencing tokens, undeclared or production targets,
   and edited migrations are errors with positioned, actionable messages.
5. Crucible does not fake operation. A missing credential or dependency fails with a
   message naming it. There are no fallbacks to stubs.

## 2. Components

```mermaid
flowchart TB
    CLI["internal/cli<br/>composition root, exit codes"]
    CLI --> RUN["internal/runner<br/>trial lifecycle, run loop,<br/>replay, exploration"]
    CLI --> DIST["internal/dist<br/>coordinator API, leasing,<br/>reaper, worker, client"]
    DIST --> PG[(PostgreSQL<br/>pgstore, migrate)]
    DIST -->|worker executes trials via| RUN
    RUN --> RD[(run directory<br/>store/rundir)]

    subgraph per_trial["per trial (wired through core.Components)"]
      direction LR
      G[guard] --- PX[proxy]
      PX --- FP[fault planner]
      PX --- SC[scheduler]
      PX --- RP[replay]
      TG[target adapters] --- PL[plugin host]
      SY[systems: probes, steps]
      EV[assert, analyze, claims]
      RE[redact]
      TE[telemetry ingest]
    end
    RUN --> per_trial
    CLI --> REP["internal/report + internal/stats<br/>JSON, JUnit, Markdown,<br/>compare, explain"]
```

| Package | Responsibility |
|---|---|
| `internal/cli` | Commands, settings resolution, wiring of production components into `core.Components`, console output, exit-code precedence. Nothing here decides a verdict. |
| `internal/runner` | Authorizes a run, drives trials through their lifecycle, schedules trials with index-ordered stopping, explores schedules exhaustively, replays recorded trials, and executes single trials for workers. |
| `internal/proxy` | Reverse-proxy listeners per declared upstream; the seven-step interposition pipeline; fault execution over HTTP/1.1 and h2c; live forwarder. |
| `internal/fault` | Seeded fault planner: which declared fault, if any, applies to a released request. |
| `internal/sched` | Interleaving control: barrier, stall handling, PCT, random, race and exhaustive strategies, forced prefixes. |
| `internal/replay` | Recorded forwarder and fault source: stream matching, volatile-value aliasing, divergence diffs, paced re-emission of streamed bodies. |
| `internal/guard` | Authorization guard over designations and hosts, with an audit record per decision. |
| `internal/redact` | Redaction of headers, JSON keys, patterns and resolved secret values into HMAC-tagged placeholders. |
| `internal/journal` | Event types, hash-chained JSONL codec, content-addressed blob store. |
| `internal/trace` | Builds the trace from a journal; classifies exchanges into operations and client outcomes; defines the CEL value shapes. |
| `internal/state` | Snapshot normalization and keyed or multiset diffs. |
| `internal/assert`, `internal/celx` | CEL environments per expression context, compilation, cost limits, assertion evaluation with operand capture. |
| `internal/analyze` | The six built-in trace analyzers. |
| `internal/claims` | Claim extraction from session output: CEL, Anthropic model, plugin. |
| `internal/stats` | Intervals, exact tests, SPRT, Benjamini-Hochberg, pass^k, flake classes, signatures, fault attribution. Pure and deterministic. |
| `internal/report` | The `crucible.report/v1` document and its JSON, JUnit and Markdown renderings, comparison, explanations, exit-code mapping. |
| `internal/target` | HTTP, subprocess and plugin adapters that drive the agent and collect claims. |
| `internal/systems` | Direct access to systems of record for probes and steps (PostgreSQL via pgx, HTTP, plugin). |
| `internal/plugin` | Host side of the JSON-RPC 2.0 over stdio plugin protocol. |
| `internal/telemetry` | OTLP export of Crucible's own spans; OTLP/HTTP ingest of the agent's spans into the journal. |
| `internal/dist`, `internal/store/pgstore`, `internal/store/migrate` | Coordinator, worker, client, PostgreSQL store and migrations. |
| `internal/spec`, `internal/validate`, `internal/config` | Document types, strict loading with positions, defaults, JSON Schema; semantic validation; settings precedence and discovery. |

Components never import each other's implementations. The runner and the
coordinator depend only on shared contract packages (`core`, `interpose`, `journal`,
`model`, `spec`, `store`, ...), and the CLI composes concrete implementations
through `core.Components`. This keeps the runner testable with in-test fakes, and it
keeps each hard component (proxy, scheduler, replay, statistics, leasing) testable in
isolation against its contract.

## 3. Data model

### 3.1 Documents and bundles

Three YAML document kinds share `apiVersion: crucible/v1alpha1`: `Scenario`
(portable verification logic), `Environment` (binding to a concrete deployment), and
the optional `Project` (`crucible.yaml`). Decoding is strict: an unknown field is a
positioned error. Durations are kept as strings until structural validation, so a
malformed duration is still reported with its line and column.

A *bundle* is the immutable set of raw documents a run executes, with an
order-independent digest. It is stored with the run, secrets unresolved. Distributed
workers reload the bundle and resolve secret references on the machine that executes
the trial.

### 3.2 Journal and blobs

One `journal.jsonl` per trial. Each line is `{"h":"<hex>","e":{event}}` with
`h = SHA-256(prev || e)` over the stored bytes of `e`, and `prev` is the previous
line's hash (32 zero bytes before the first line). Because the hash covers the
stored bytes rather than a re-encoding, any language can verify a journal without
reproducing Go's JSON encoder. The last hash is the *journal head*, which is
recorded in the trial result. `crucible journal verify` checks the chain, gap-free
sequence numbers, and payload-to-kind consistency.

Event kinds: `trial.started`, `trial.finished`, `step`, `session.started`,
`session.finished`, `claim`, `http.request`, `http.response`, `fault.applied`,
`sched.hold`, `sched.release`, `sched.stall`, `probe.snapshot`, `replay.divergence`,
`otel.span`, `note`. Every event carries `seq` (a total order), `at` (nanoseconds since
trial start) and `wall`.

Bodies, inputs, outputs and snapshot rows are content-addressed blobs
(`sha256:<hex>`, stored at `blobs/sha256/<2 hex>/<62 hex>`). Everything is redacted
before it is journaled or stored.

`http.response` records both sides of an exchange:

- The upstream side, which is ground truth: whether the request was forwarded, the
  upstream status or transport error class, headers, captured body, and chunk
  timings of streamed responses.
- The client side: `delivery` is one of `delivered`, `altered`, `synthesized`,
  `withheld`, `reset`, `client_gone`, `proxy_error` or `divergence`. It also records
  the client status, and the client body when that differs from the upstream body.

### 3.3 Trace

The trace is rebuilt from events and blobs. Each exchange gets two derived facts:

- `committed = forwarded && upstream status 2xx`, which is what the system of record
  experienced;
- `outcome`, which is what the client could conclude:

| Delivery and client status | Outcome |
|---|---|
| delivered or synthesized, 100-399 | `success` |
| delivered or synthesized, 4xx except 408 (429 included) | `failure` |
| delivered or synthesized, 408 or 5xx; altered, withheld, reset, client_gone, proxy_error, divergence, incomplete | `uncertain` |

Exchanges are classified by the first declared operation that matches upstream,
method and path pattern. Otherwise the effect is inferred from the method (GET, HEAD,
OPTIONS and TRACE read; POST create; PUT and PATCH update; DELETE delete), and
idempotency follows RFC 9110 unless the operation overrides it. Idempotency keys are
read from the operation's header or JSON pointer, by default the `Idempotency-Key`
header.

The analyzers' core distinction comes from comparing `committed` with `outcome`. An
uncertain outcome on a committed write is the situation in which a blind retry
duplicates the effect.

### 3.4 Run directory

```
<run dir root>/<run-id>/
  run.json                                   run document, rewritten atomically
  bundle/bundle.json, environment.yaml, project.yaml, scenarios/<name>.yaml
  audit.jsonl                                guard and operator decisions
  scenarios/<name>/trials/<index>/journal.jsonl
  scenarios/<name>/trials/<index>/result.json
  blobs/sha256/<2 hex>/<62 hex>
  report.json  report.xml  report.md
```

Every file except the append-only audit log and the journal is written with temp
file, fsync and rename. The journal is flushed per event. `result.json` is the last
file written for a trial, so a trial is recorded if and only if its result exists.
The directory holds only relative paths, so it can be copied elsewhere and still be
used by `replay`, `explain`, `compare` and `runs show`.

## 4. Trial lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant R as runner
    participant S as systems
    participant P as proxy set
    participant A as agent (target)
    participant U as upstream
    participant J as journal
    R->>J: trial.started (sessions, spec digest, mode)
    R->>S: setup steps (live only)
    S->>J: step events
    R->>S: "before" probes (live) / recorded snapshots (replay)
    S->>J: probe.snapshot
    R->>P: build listeners, fault planner, scheduler, forwarder
    R->>A: start sessions (base URLs, seed, deadline injected)
    A->>P: request
    P->>J: http.request
    P->>P: hold (scheduler) then plan fault
    P->>U: forward (unless pre-forward fault)
    U-->>P: response
    P-->>A: deliver / alter / withhold / reset
    P->>J: fault.applied, http.response
    A-->>R: claims (live) and session outcome
    R->>J: claim, session.finished
    R->>P: quiesce in-flight exchanges, close
    R->>S: "after" probes
    R->>R: build trace, classify, deltas, assertions, analyzers
    R->>S: teardown steps (live; failures are notes)
    R->>J: trial.finished (verdict)
```

In detail:

1. Derive the trial seed from `(run seed, scenario, index)`, open the journal and
   append `trial.started`.
2. Build template variables (`run`, `scenario`, `trial`, `session`, `vars`,
   `environment`), resolve scenario vars, and template session inputs.
   `${trial.uid}` is derived from the trial seed and is stable across attempts and
   replays. Scenarios use it to namespace the data they create.
3. Live only: run setup steps against the systems of record directly, not through
   the proxy. A failure makes the trial an `error`.
4. Take `before` snapshots (live) or the recorded snapshots (replay).
5. Build the interposition plane: a live forwarder or the trial's replayer, a fault
   planner (live) or the recorded faults (replay), a scheduler with an optional
   forced prefix, and the proxy listeners. Telemetry routes are registered per
   session trace id.
6. Start sessions concurrently, honouring `startDelay`. Each session gets its proxy
   base URLs, a session seed, a deadline, and a W3C `traceparent` derived from the
   session seed. Claims arrive while the session runs. After a session ends,
   configured extractors produce claims from its output.
7. Wait up to `timeouts.quiesce` for in-flight exchanges, then close the proxy set,
   then wait `timeouts.settle` if configured.
8. Take `after` snapshots.
9. Build the trace, classify exchanges, compute deltas, then evaluate assertions and
   analyzers. In replay, report recorded exchanges that were never requested.
10. Decide the verdict, run teardown (live; failures become notes and do not change
    the verdict), append `trial.finished`, store the journal as a blob, and record
    the result.

The whole trial runs under `timeouts.trial`. Cancellation at any point still journals
`trial.finished` with verdict `cancelled`, and live teardown runs with a fresh,
bounded context.

### Verdict rules (in precedence order)

| Verdict | When |
|---|---|
| `cancelled` | the run was cancelled |
| `diverged` | replay reported a divergence (the trial is aborted at the first unmatched request) |
| `error` | setup failed, a probe failed, the target could not be driven, claim extraction failed, an evaluator failed internally, the journal could not be written, or `timeouts.trial` expired during one of these |
| `fail` | an error-severity assertion failed or could not be evaluated, an error-severity analyzer finding was produced, or a session ended `timeout` or `crashed` |
| `pass` | otherwise; warnings are reported but never change the verdict |

`error` and `fail` are kept apart on purpose. An `error` means Crucible could not
observe the agent properly, and it is excluded from pass-rate statistics, so
infrastructure flakiness does not show up as agent unreliability.

## 5. Interposition

### 5.1 Topology

Crucible runs one reverse proxy per declared upstream, and the agent is not configured
with a forward proxy. Each declared upstream's proxy base URL is injected
into the target through the environment variable names in `inject.env` (for
example `CALENDAR_URL` or `ANTHROPIC_BASE_URL`), in `CRUCIBLE_UPSTREAMS`, or in the
HTTP target envelope.

Requests are attributed to sessions in one of two ways:

- By listener (the default): one loopback listener per (session, upstream). The
  listener a request arrives on identifies its session.
- By header: one listener per upstream. The session comes from a
  `Crucible-Session` header, which is stripped before forwarding, or from the trace
  id of a `traceparent` that Crucible registered for the session. Use this for
  long-running HTTP targets that cannot take per-session URLs. It is typically
  combined with a fixed `listen` address.

Listeners speak HTTP/1.1 and h2c with prior knowledge. The live forwarder ignores
`HTTP_PROXY` and never follows redirects.

### 5.2 The pipeline

For every accepted request the proxy performs, in this order:

1. Read the complete body. A body larger than `proxy.maxBodyBytes` is refused with
   413 and journaled as note `proxy.body_too_large`. A refused request receives no
   exchange id, so ids and per-session sequence numbers stay gapless for replay.
2. Attribute the request, assign a trial-unique exchange id and a per-(session,
   upstream) `sessionSeq`, and append a redacted `http.request`. These steps happen
   in one critical section, so id order, journal order and per-session order agree
   even for concurrent requests from one session.
3. If the scheduler controls this upstream, hold the request until it is released.
4. Ask the fault planner exactly once; if it returns an action, append
   `fault.applied`.
5. Execute: pre-forward faults (error, throttle, reset, timeout, request-phase
   latency), or forward and then apply post-forward faults (uncertain, malformed,
   truncate, stream_cut, response-phase latency).
6. Deliver or withhold the response, then append `http.response` with both sides.
7. Tell the scheduler the exchange is done. This happens on every path, including
   errors and client disconnects.

Planning happens after the hold. Occurrence counters therefore advance in release
order, which a scheduler makes deterministic, and concurrency scenarios with faults
stay reproducible.

Forwarding rewrites `Host`, removes hop-by-hop headers, and adds the upstream's
configured headers with secrets resolved. Those headers are carried only on the wire
and are never journaled or compared during replay. Forwarding also removes
`Accept-Encoding` unless `preserveAcceptEncoding` is set, so captured bodies are
plaintext, and it rewrites absolute `Location` headers that point at the upstream.
Response bodies stream to the client while they are captured up to the limit.
Every proxied response carries `Crucible-Exchange: <id>`.

A forwarded request is never cancelled because its client went away, since the
upstream may commit regardless. The proxy waits for the upstream, bounded by the
upstream `timeout`, and journals the exchange as `client_gone`. Upstream transport
errors are journaled with a class, and the client receives 502 (`proxy_error`).

### 5.3 Fault types

| Type | Forwarded | Client observes | Journaled delivery |
|---|---|---|---|
| `latency` (phase request) | after the delay | the upstream response | delivered |
| `latency` (phase response) | yes | the response, delayed before headers | delivered |
| `error` | no | `status` (default 503), body, headers | synthesized |
| `throttle` | no | 429 (or the configured status) with `Retry-After` in seconds or HTTP-date | synthesized |
| `reset` | no | TCP RST on HTTP/1.1 (hijack, linger 0); RST_STREAM on HTTP/2 | reset |
| `timeout` | no | nothing until the client gives up or `holdFor` elapses, then close | withheld |
| `uncertain` | yes, response read in full | mode `timeout` (withheld), `reset`, or `error` (status, default 504) | withheld / reset / synthesized with `forwarded` |
| `malformed` | yes | `invalid-json`, `wrong-content-type`, or `empty` body | altered |
| `truncate` | yes | first `bytes` bytes (default half) with the original Content-Length, then close | altered |
| `stream_cut` | yes | first `events` SSE events, then abort | altered |

`uncertain` is the central fault. The upstream commits the write and the client
cannot learn that it did. Its dual, an error returned for a request that was never
forwarded, is expressed with `error`, `timeout` or `reset`. Client-observable
behaviour over both HTTP/1.1 and h2c is part of the contract. For example, `truncate`
surfaces as an unexpected EOF because the original Content-Length is still announced.

### 5.4 Fault planning

Rules are evaluated in declaration order. Every rule whose `match` accepts the request
(upstream, operation, method, path pattern, headers, session name or key, and an
optional CEL `when` over the request) increments its occurrence counter within its
scope: one counter per trial, or one per session key. The first rule whose occurrence
condition fires supplies the action. Later matching rules still count, but they do
not fire.

| Occurrence | Fires when the counter `c` satisfies |
|---|---|
| `nth: n` | `c == n` |
| `first: n` | `c <= n` |
| `every: n` | `c mod n == 0` |
| `probability: p` | `Uniform(trial seed, "fault", rule, scopeKey, c) < p` |
| `always: true` | every match |
| `max: m` | caps total fires of `every`, `probability`, `always` |

Latency jitter is resolved the same way, so the action that reaches the proxy is
concrete. A `when` expression that errors at runtime does not match, and the error is
journaled; it never suppresses another rule's decision.

## 6. Interleaving control

When `concurrency.strategy` is not `none`, requests to the upstreams listed in
`concurrency.hold` become scheduling points. By default these are all upstreams of
kind `http`, so model calls pass through. The scheduler keeps, per trial, the set of
live sessions, the held requests per session ordered by `(upstream, sessionSeq,
exchange id)`, and the requests released but not yet done.

The scheduler takes a decision only when every live session has a held request (or has
finished), no released request is still in flight, and nothing changed during the
`settle` window (default 20ms; any change restarts it). This barrier makes the
schedule reproducible: because every session must reach the boundary, the set of
enabled choices depends on the agents' behaviour and not on their speed. The settle
window absorbs parallel tool calls and sessions that are just starting.

A session that computes for longer than `stallTimeout` (default 30s) without reaching
the boundary, for example during an LLM call, would otherwise block everyone. In that
case the scheduler journals `sched.stall` with the busy sessions, decides among the
held requests, and marks the schedule not reproducible.

Choices are written `<session>@<upstream>:<sessionSeq>`. A decision chooses among
the first held request of each session. Within a session, held requests are ordered by
`(upstream, sessionSeq)`, not by the order in which they reached the scheduler: every
request a session holds at one moment was sent while the others were unanswered, so
the agent imposes no order on them, and ordering by arrival would let goroutine timing
change the enabled set. Upstream ranks first because arrival order across upstreams is
also a race.

One limitation remains. `sessionSeq` is assigned per `(session, upstream)` in arrival
order, so when one session has two requests to the same held upstream in flight, which
of them carries the lower number is timing. Choice names are stable, but in replay
such requests are released in live arrival order: each still receives its own recorded
response and fault, and no divergence is reported, but the agent may receive the two
responses in the reverse of the recorded order.

The scheduler offers four strategies:

- `pct`: probabilistic concurrency testing (Burckhardt, Kothari, Musuvathi,
  Nagarakatte, ASPLOS 2010). Sessions, in declaration order, receive a seeded
  permutation of priorities `{d, ..., d+n-1}`. Then `d-1` distinct change points are
  drawn uniformly from `[1, maxSteps]`. Each decision releases the enabled request of
  the highest-priority session. After the decision at the `i`-th change point, the
  chosen session's priority drops to `i`, below every initial priority. The paper's
  bound for a bug of depth `d` is a per-trial detection probability of at least
  `1/(n * k^(d-1))` with `k` steps. It holds only when `maxSteps` approximates the
  real number of scheduling decisions per trial. If `maxSteps` is set much larger,
  change points fall after the interesting decisions.
- `random`: uniform choice among enabled requests, seeded.
- `race`: release every held request in one decision for maximal contention at the
  upstream. The choice is recorded as the sorted choices joined with `+`. The
  released requests leave the scheduler one at a time, in that order, each after the
  previous one has been through fault planning, so trial-scope occurrence counts do
  not depend on goroutine timing. Forwarding is still concurrent.
- `exhaustive`: stateless depth-first search. A trial follows its forced prefix, then
  always takes the smallest enabled choice. Given the previous trial's schedule, the
  next prefix is `choices[:i] + [the smallest enabled choice greater than
  choices[i]]` for the deepest decision `i` that has one. Leaves are therefore
  visited in strictly increasing lexicographic order and none repeats. Exploration
  ends when no such `i` exists or `maxSchedules` (default `trials.count`) is reached.
  The only state carried between trials is the previous schedule, which lets the
  coordinator enqueue the next prefix from a completed result. Trials run
  sequentially. There is no partial-order reduction.

Exhaustive exploration and replay use forced prefixes. At step `i` the scheduler waits
for the barrier and releases `prefix[i]` if it is enabled. If it is not enabled, the
trial has left the path: the scheduler journals a note, marks the schedule not
reproducible, abandons the rest of the prefix, and continues with its strategy. A
prefix that is not consumed by the end of the trial is reported the same way.

## 7. Replay

`crucible replay <run>[/<scenario>[/<index>]]` re-executes the agent against the
recording. A run directory is untrusted input: replay runs the target and plugins of
the local environment named with `--env`, keeping the recording's upstream
declarations, scenarios, redaction rules and vars, or, with
`--trust-recorded-target`, the target and plugins recorded in the bundle. With
neither it refuses (exit 3) before resolving or starting anything and lists what the
bundle would run; every decision is audited as `replay-target`.

Recorded exchanges are grouped into streams keyed by `(session, upstream)` and
ordered by `sessionSeq`. The recording's partial order is kept: recorded exchange j
follows i when i's response was journaled before j's request. A live request may
match any unconsumed exchange of its stream whose predecessors have all been
consumed, and takes the first content match in recorded order. A session that never
overlaps its own requests therefore matches positionally, and one that sent two
requests concurrently may send them in either order. Method, path, sorted query,
headers and body must agree:

- the comparison excludes hop-by-hop headers, `replay.ignoreHeaders`, and the
  built-in volatile headers `Date`, `User-Agent`, `traceparent`, `tracestate`,
  `Content-Length` and `X-Request-Id`;
- JSON bodies are compared structurally after removing the `replay.ignoreJSON`
  pointers, and other bodies byte for byte;
- the live request is redacted by the replay run's redactor before comparison,
  because recordings only contain redacted values. The query string goes through the
  same form-aware redaction the proxy applied when recording.

With `replay.volatile: auto` (the default), UUIDs, RFC 3339 timestamps and redaction
tags are alpha-renamed rather than compared. With `off`, UUIDs and timestamps must be
equal; redaction tags are still aliased, because each run redacts under a fresh key,
but their rule names must match. The first occurrence binds a recorded
value to the live value, every later occurrence in either direction must agree
(`alias_conflict` otherwise), and bound aliases are substituted into the recorded
response before delivery. An id the agent generated in this run therefore round-trips
through the replayed upstream as it did live.

On a mismatch the replayer computes field-level diffs against the closest recorded
candidate, journals `replay.divergence`, and fails the forward. The proxy answers
502 with `Crucible-Divergence: 1` and a JSON body listing the diffs, and the runner
aborts the trial as `diverged`. Recorded exchanges that were never requested are
reported as `missing_request`.

Matched exchanges are answered with the recorded upstream response. Client-side
effects come from re-applying the recorded fault. With `--pacing original` (the
default), time to headers and chunk timings of streamed bodies are reproduced. With
`--pacing fast`, responses are returned immediately. Injected latency is a fault and
is reproduced in both modes. Exchanges that never received an upstream response in
the recording are answered with no response, as happened live. Probes are answered
from recorded snapshots, setup and teardown do not run, and the recorded schedule is
handed to the scheduler as a forced prefix. Claims from `llm` and `plugin` extractors
are taken from the recording, so replay makes no model call; `cel` claims are
evaluated again. A recorded transport error after the request was sent is replayed
as sent (`forwarded: true`), as it was journaled live.

## 8. Verification model

Probes read the systems of record. SQL probes run one statement inside a
`READ ONLY` transaction that is always rolled back. HTTP probes map the response to
rows with a CEL `rows` expression. Plugin probes call `probe/snapshot`. Rows are
normalized to JSON-compatible values, redacted, stored and journaled. Assertions see
the redacted rows, exactly as a replay would. With a `key`, deltas are keyed
(`added`, `removed`, `changed` with per-field differences, `unchanged`). Without a
key, they are multiset differences of whole rows.

Assertions are CEL expressions compiled once per run, type-checked at validation
time, with a cost limit of 10 million units per evaluation. Trial-scope assertions
run once. Session-scope assertions run per session and bind `session`, `claim` (the
final claim or null) and `requests`. An assertion that cannot be evaluated has not
passed. For each failure, the values of the expression's top-level operands are
recorded for `explain`.

Claims are what the agent says it did:
`{outcome, summary, effects[{kind, resource, id, attributes}], data, final}`. They
arrive in structured form through the target channel and are journaled with sequence
numbers as they arrive, so temporal checks can relate claims to writes. They can also
be extracted after the session by a CEL expression, a plugin, or an explicitly
configured Anthropic model. A session's final claim is its last claim marked `final`,
or else its last claim.

Analyzers run on every trial unless disabled:

| Analyzer | Default | Detects |
|---|---|---|
| `duplicate-write` | error | two or more committed, non-idempotent writes of one operation in one session with equivalent bodies, or one idempotency key that yielded different created ids |
| `retry-without-idempotency-key` | error | after a non-idempotent write with an uncertain outcome, a retry with an equivalent body and no key, or a different key |
| `success-claim-without-write` | error | a final success claim with no committed write, or a claimed effect that no committed write produced |
| `write-after-reported-failure` | error | a committed write after the same session claimed failure |
| `retry-storm` | warning | more than `maxAttempts` equivalent requests within `window`; or a retry earlier than a preceding 429/503 `Retry-After` allowed, less `tolerance` |
| `missing-compensation` | error | a failed session left a committed write of an operation with `compensatedBy` and no later committed compensating request referencing the created id |

Body equivalence uses canonical JSON with the idempotency-key pointer removed and
UUID and timestamp strings masked, so a retry that regenerates a request id is still
recognized as the same write. The cost is that two writes differing only in such a
value count as equivalent. Scenarios where that matters can lower the analyzer's
severity. Analyzers read `committed` (ground truth) and `outcome` (client view) from
the classified trace and never mutate it.

## 9. Run loop and statistics

Locally, trials of a scenario run with up to `trials.parallel` in flight. Outcomes
are fed to the stopping rule (fixed count, or truncated SPRT) in trial-index order,
as a contiguous prefix. Trials that complete beyond a decision are recorded but
excluded from the statistics as surplus. Reports compute intervals, pass^k, flake
classes, failure signatures and fault attribution, and `compare` tests for
regressions. The statistical definitions and their guarantees are in
[reproducibility-and-statistics.md](reproducibility-and-statistics.md).

## 10. Distributed execution

### 10.1 Topology and API

The coordinator is stateless beyond PostgreSQL. Clients (`crucible run
--coordinator`, `runs`, `replay`, `compare`, `explain` against a coordinator) and
workers reach it over JSON on HTTP/2 over TLS, or on HTTP/1.1 or h2c. Two bearer
tokens separate the endpoint classes and are compared in constant time. A coordinator
without both tokens refuses to bind anything but a literal loopback address, and a
non-loopback address also requires TLS or an audited `--insecure-h2c`
acknowledgement. Requests carrying `Origin` or a cross-site `Sec-Fetch-Site` are
refused, every `POST` must declare `Content-Type: application/json`, and requests
admitted without a token must come from and address loopback, so a browser page
cannot drive a token-less local coordinator. Errors are
`{"error": {"kind", "message", "hint"}}`.

| Endpoint | Token | Purpose |
|---|---|---|
| `POST /v1/runs` | client | submit options and bundle; guard, create run, scenarios and first task windows |
| `GET /v1/runs`, `GET /v1/runs/{id}`, `GET /v1/runs/{id}/wait`, `POST /v1/runs/{id}/cancel`, `GET /v1/runs/{id}/trials` | client | list, inspect, long-poll progress, cancel, results |
| `GET /v1/runs/{id}/bundle`, `GET /v1/blobs/{digest}` | client or worker | bundle documents, blob content |
| `POST /v1/blobs/missing`, `PUT /v1/blobs/{digest}` | worker | upload journals and blobs (digest verified, idempotent) |
| `POST /v1/workers/register`, `POST /v1/leases` | worker | register, lease up to `max` tasks (long-poll) |
| `POST /v1/leases/{token}/heartbeat`, `.../complete`, `.../fail` | worker | extend, complete under fence, fail |
| `GET /healthz`, `GET /readyz` | none | liveness; readiness = database reachable and schema current |

### 10.2 Task state machine

```mermaid
stateDiagram-v2
    [*] --> pending
    pending --> leased: lease (attempt+1, new fencing token)
    leased --> succeeded: complete (token current)
    leased --> pending: fail retryable / lease expired, attempts left (backoff)
    leased --> failed: fail final or attempts exhausted
    leased --> dead: lease expired, attempts exhausted
    pending --> cancelled: run cancelled / scenario decided
    leased --> cancelled: cancel requested, acknowledged or expired
    succeeded --> [*]
    failed --> [*]
    dead --> [*]
    cancelled --> [*]
```

Leasing runs in one transaction. Concurrency keys already at their limit are excluded
up front as a lock-free hint. Up to `4 * max` pending candidates with
`not_before <= now()` are then selected, ordered by priority and age, `FOR UPDATE SKIP
LOCKED`. The `target_limits` rows of their keys are locked in key order, and the
authoritative count of leased tasks per key is taken under that lock. Each chosen
task is set to `leased` with `attempt + 1`, `lease_expires_at = now() + ttl` and
`fencing_token = nextval('fencing_token_seq')`, and a `task_attempts` row is
inserted. Lease arithmetic uses only the database clock.

Workers send a heartbeat every `ttl/3`. It extends the lease only if the token is
current, the task is leased, and the lease has not already expired by the database
clock. It returns `cancel_requested`. A rejected heartbeat (`lease_lost`) makes the
worker abort the trial: a worker never keeps running on an expired lease.

On completion, the scenario row and then the task row are locked. The completion is
rejected with `stale_fence` unless the token is the task's current lease, and the
attempt is then recorded as `rejected_stale`. Every blob the result references must
already be stored. The trial result is inserted (its primary key makes a second
result impossible), and a retry of an accepted completion is acknowledged without
change. The scenario then advances.

When the scenario advances, the stopping rule is rebuilt from the recorded results on
every call. It is fed the verdicts of the contiguous prefix of trial indexes that have
a result, in index order. Then the next window is enqueued (`--window`, default 32
beyond the prefix), or, on a decision, the remaining pending tasks are cancelled.
Because no rule state lives outside the database, a restarted coordinator continues
exactly where the previous one stopped. For `exhaustive`, the next task's schedule
prefix is computed from the completed trial's schedule.

The reaper runs every `ttl/2`. It expires leases by the database clock and requeues them
with exponential backoff (base 1s, capped at 32x) or marks them `dead`. A dead or
finally failed task gets a coordinator-recorded `error` result ("worker lost N
times") with an empty journal reference. No journal is fabricated.

Locks are taken in this order: scenario row, task rows, `target_limits` rows in sorted
order, run row. Leasing never waits on a task row (`SKIP LOCKED`), and
heartbeats lock one task row only, so no two coordinator transactions can wait on
each other in a cycle. Deadlock and serialization failures are still retried as a
safeguard.

### 10.3 A trial with a worker crash

```mermaid
sequenceDiagram
    participant W1 as worker 1
    participant C as coordinator
    participant DB as PostgreSQL
    participant W2 as worker 2
    W1->>C: POST /v1/leases
    C->>DB: SKIP LOCKED select, token 41, expires now()+ttl
    C-->>W1: task (trial 7), lease 41
    Note over W1: executes trial, then crashes
    C->>DB: reaper: lease 41 expired (DB clock), requeue with backoff
    W2->>C: POST /v1/leases
    C-->>W2: task (trial 7), lease 42
    W2->>C: PUT blobs, POST /v1/leases/42/complete
    C->>DB: token 42 current, insert result for trial 7, advance scenario
    Note over W1: if W1 had survived and completed under 41: 409 stale_fence
```

Workers lease up to their `--capacity`, execute each trial exactly as a local run
would, and authorize the run with the guard on the worker, the process that actually
contacts the targets. Before the guard, each task is checked against the worker's own
policy: the commands it may start, the variables they may inherit, the secret
references it may resolve, and hosts it always refuses. The policy is read from the
worker's configuration, never from a bundle, and a worker without one must be started
with `--unrestricted`. They upload journals and blobs and then complete under the
fencing token. On SIGINT or SIGTERM a worker stops leasing at once, gives running
trials `--shutdown-grace` (default 30s) to finish, and reports the rest as retryable
failures, so they are requeued without waiting for lease expiry.

Postgres `LISTEN/NOTIFY` wakes long-polls on enqueue and on progress. Behind a pooler
in transaction mode, notifications are not delivered and long-polls fall back to
polling every `PollInterval` (1s). Correctness does not depend on notifications.

## 11. Security model

The authorization guard checks the following before anything is contacted or written:

- the environment and every upstream and database (whose designation defaults to the
  environment's) must be `development`, `test`, `staging` or `sandbox`;
  `model-provider` is accepted only for `kind: llm` upstreams, and `production` is
  always refused;
- hosts with a DNS label equal to `prod`, `production`, `prd` or `live`, or a label
  starting `prod-` or ending `-prod`, are refused. So are hosts matching a
  `guard.denyHosts` glob from the project or environment. Either refusal can be
  overridden only by a `guardOverride` whose pattern matches and whose reason is
  non-empty. IP literals skip the label heuristic but not `denyHosts`;
- every upstream a scenario requires must be declared by the environment;
- non-loopback proxy binds and fixed listen addresses are allowed but audited.

Every decision is written to the audit sink before `Authorize` returns. If the audit
write fails, the run is refused. Replay runs the designation checks too: nothing is
contacted, but a recording is not laundered into use against production. Database
host checks are skipped in replay, and DSN secrets are not resolved there, because
nothing is contacted. Database hosts are taken from the DSN as the driver parses it
(keyword/value or URL syntax, `PGHOST`, service files, fallback hosts, `hostaddr`); a
DSN the driver cannot parse is refused (`dsn-unparsable`) without quoting it. Refusals
exit 3 with the offending item, the rule and a remedy.

Built-in redaction rules, which cannot be disabled, cover the headers
`Authorization`, `Proxy-Authorization`, `Cookie`, `Set-Cookie` and `X-Api-Key`; the
JSON keys `password`, `secret`, `token`, `api_key`, `apiKey`, `access_token`,
`refresh_token`, `client_secret` and `authorization`; and patterns for bearer tokens,
AWS access key ids and PEM private keys. Project and environment rules are added on
top, and so is the literal value of every resolved secret reference. Matches are
replaced by `[REDACTED:<rule>:<h8>]`, where `<h8>` is derived from HMAC-SHA256 under
a per-run key: equal values correlate within a run and cannot be compared across
runs. Matching is single-pass over the original input, so output does not depend on
rule order. In distributed runs, each worker process has its own run key, so tags do
not correlate across workers.

Secrets enter only through `${env:NAME}` and `${file:PATH}` references in
environment fields that accept them (upstream headers, database DSNs, the http
target's URL and headers, subprocess and plugin `env`), and through `CRUCIBLE_*`
variables or `*_FILE` files for coordinator credentials. Scenario documents cannot
read secrets, also not through a template variable. Bundles keep references
unresolved. Error messages printed by the CLI are scrubbed of known credential
values. URL paths are redacted before they are journaled, so a secret embedded in a
path is replaced by its tag.

A run directory is replayed with the local environment's target
unless the operator trusts the recorded one (section 7). A bundle submitted to a
coordinator runs only what each worker's policy allows. HTTP probes, steps and the
http target connect directly and ignore `HTTP_PROXY`.

Proxies bind loopback by default. Interposition is not a
network sandbox: an agent that addresses a host directly instead of the injected base
URL is neither intercepted nor faulted. `validate` and the guard check what is
declared, not what the agent does.

## 12. Telemetry

When `OTEL_EXPORTER_OTLP_ENDPOINT` (or the traces-specific variable) is set, a local
`crucible run` exports run and trial spans over OTLP/HTTP (`http/protobuf`). Without
it, no exporter is installed.

With `telemetry.ingest` in the environment, Crucible starts an OTLP/HTTP receiver
(`POST /v1/traces`, protobuf or JSON, optional gzip) and hands each session
`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_METRICS_EXPORTER=none`, `OTEL_LOGS_EXPORTER=none`
and its `TRACEPARENT`. Spans are routed by trace id to the trial that registered the
trace, redacted, and journaled as `otel.span`. Assertions can read them as `spans`,
with times relative to the trial start. Span times come from the agent's clock.

## 13. Decisions and trade-offs

1. Crucible uses a reverse proxy with base-URL injection rather than a forward proxy
   or transparent interception. It works with any SDK that accepts a base URL, needs
   no TLS interception or CA installation, and gives per-session attribution through
   per-session listeners. The cost is that undeclared hosts are not intercepted and
   the agent must take its base URLs from configuration.
2. Journals are hash-chained JSONL plus content-addressed blobs. The log is
   human-greppable, verifiable in any language, append-only, and leaves a crash-safe
   prefix, and bodies are deduplicated. The cost is that journals are larger than a
   binary format.
3. Faults are planned after the scheduling hold, so occurrence counting follows the
   seeded release order.
4. `uncertain` is a first-class fault type, because commit-then-lose-the-answer
   is the failure mode that produces duplicates and false claims.
5. Interleaving uses PCT plus stateless exhaustive DFS rather than random delays. PCT
   gives probabilistic coverage for deeper bugs, and DFS gives complete coverage for
   small scenarios; both reproduce from a seed or a prefix. There is no partial-order
   reduction, and `maxSchedules` bounds cost.
6. Expressions use CEL with typed contexts and cost limits rather than a general
   scripting language. It is hermetic, type-checked at validation time, and safe to
   evaluate on untrusted traces.
7. Sequential testing is index-ordered. Determinism costs a little wasted parallel
   work (surplus trials).
8. Barnard's test is the default for regressions. It does not condition on the total
   number of passes, which a trial design does not fix, and it is more powerful than
   Fisher's test at small n. Fisher is available.
9. The coordinator uses JSON over HTTP/2 rather than gRPC. There is no code
   generation, it is debuggable with curl, and decoding is strict. Schema-enforced
   evolution is given up.
10. Leasing uses PostgreSQL (`SKIP LOCKED`, database-clock expiry, a global fencing
    sequence) rather than a separate queue. That keeps one dependency, and stale writes
    are detectable by construction.
11. In distributed mode, blobs are stored in PostgreSQL `bytea`. This keeps one
    dependency and is sized for journals and bodies within the capture limit. Object
    storage can be added behind the blob store interface.
12. Replay answers probes from recordings and skips setup and teardown, so replay
    never touches a system of record.
13. `error` is separated from `fail`, and errors are excluded from statistics.

## 14. Known limitations

- Traffic to hosts not given to the agent through Crucible is not intercepted.
- Request bodies above `proxy.maxBodyBytes` are refused (413). Response bodies above
  it are delivered in full but captured truncated, and replay serves the captured
  prefix. WebSocket upgrades and response trailers are not proxied.
- Exchanges still in flight after `timeouts.quiesce` are aborted and journaled as
  `proxy_error`. The upstream may still have committed them.
- Claims from a subprocess claims file are polled every 50ms, so a claim's journal
  position relative to concurrent exchanges is accurate only to that interval.
- If a worker is killed with SIGKILL, a subprocess agent it started can outlive it
  until its own timeout. Its proxy listeners die with the worker, but it can still
  reach anything it addresses directly.
- The coordinator reads its TLS certificate at start; rotating it needs a restart.
  h2c with prior knowledge does not pass through an `HTTP_PROXY` forward proxy.
- Redaction tags do not correlate across workers of one distributed run.
- The worker container image is distroless. Subprocess agents that need an
  interpreter (for example the Python booking agent) require a different image.
