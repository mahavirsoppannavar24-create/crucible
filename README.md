# Crucible

Crucible verifies what an AI agent actually did to the systems it operates on.
It drives the agent through declared scenarios, places a recording, fault-injecting
reverse proxy between the agent and each of its HTTP dependencies (business APIs and
the model provider), reads business state directly from the systems of record, and
checks assertions, built-in trace analyzers and the agent's own claims against what
happened. Each scenario runs many times, and the verdicts come with statistics suited
to nondeterministic systems.

It is a single Go binary with a local mode, which writes a self-contained run
directory, and a coordinator/worker mode on PostgreSQL for large suites and CI. It is
meant for teams that put agents or automated workflows into consequential business
processes: bookings, orders, tickets, records.

## The problem

The common failure here does not show up in a transcript. The agent says the
appointment is booked, but the calendar write failed. Or the write committed, the
response timed out, and the retry booked the slot a second time. Or two concurrent
sessions both "won" the same slot. Transcript-level evaluation compares what the
agent said with what it should have said. Crucible compares what the agent said with
what the system of record contains, under the faults that cause these failures, and
it can replay a failing trial exactly.

## Architecture at a glance

```mermaid
flowchart LR
    subgraph crucible["crucible run (one trial)"]
        R[runner] -->|starts sessions| T[target adapter<br/>http / subprocess / plugin]
        P[proxy per upstream<br/>journal, schedule, fault, forward]
        S[systems: probes and steps<br/>SQL / HTTP / plugin]
        E[evaluation<br/>CEL assertions, analyzers, claims]
        J[(journal.jsonl<br/>+ blobs)]
    end
    T --> A[agent under test]
    A -->|base URLs injected| P
    P --> U1[business API]
    P --> U2[model provider]
    S -->|before / after snapshots| DB[(system of record)]
    U1 --- DB
    P --> J
    S --> J
    T -->|claims| J
    J --> E
    E --> V[verdict, report.json / .xml / .md]
```

Every trial produces one hash-chained event journal. The trace, assertions, analyzers,
reports, explanations and replay are all derived from that journal. For the
components, data flow and state machines, see [docs/architecture.md](docs/architecture.md).

## What is technically interesting

- **Uncertain outcomes as a first-class fault.** The `uncertain` fault forwards the
  request, lets the upstream commit it, and then withholds, resets or replaces the
  response. Each exchange is journaled twice over, as what the upstream did
  (`committed`) and as what the client saw (`outcome`), so analyzers can tell "the
  agent retried a write that had in fact committed" apart from an ordinary retry.
- **Seeded determinism everywhere.** Fault firing, latency jitter, PCT priorities and
  change points are pure functions of `(run seed, scenario, trial index, labels)`.
  A failing trial is reproduced from its seed (live) or from its journal (replay).
- **Interleaving control at the API boundary.** In concurrency scenarios the proxy
  holds requests at a barrier and releases them in an order chosen by PCT
  (Burckhardt et al., ASPLOS 2010), uniform random, race or exhaustive stateless DFS.
  The agent needs no instrumentation.
- **Replay with divergence detection.** Upstream and model responses, faults, the
  schedule and probe snapshots are served from the recording. The first request that
  does not match is reported as a field-level divergence and aborts the trial;
  it is never answered with a guess. UUIDs, timestamps and redaction tags are
  alpha-renamed, so ids the agent generates still round-trip.
- **Statistics with exact methods.** Wilson and Clopper-Pearson intervals; a truncated
  SPRT that consumes outcomes in trial-index order, so parallel and distributed runs
  reach the same decision as a sequential run; Barnard's exact unconditional test
  (with exact-integer rejection regions) or Fisher's test for regressions;
  Newcombe effect intervals; Benjamini-Hochberg control across scenarios; fault
  attribution.
- **Fenced distributed execution.** PostgreSQL leasing with `SKIP LOCKED`, lease expiry
  by the database clock, fencing tokens from a global sequence and exactly one
  recorded result per trial.

## Quick start (no credentials)

Requirements: Go 1.27. For the PostgreSQL-backed parts you also need a PostgreSQL
server whose role may create databases.

```sh
make build                       # bin/crucible
bin/crucible --help

# Structural and semantic validation of the example project (no services needed)
cd examples/booking && ../../bin/crucible validate && cd ../..

# Published JSON Schemas for editors and CI
bin/crucible schema --kind Scenario

# The test suite, including the end-to-end tests: the real binary against scripted
# agents with seeded defects, one per analyzer and assertion class, plus clean
# controls. PostgreSQL tests are skipped unless CRUCIBLE_TEST_PG is set.
make test
CRUCIBLE_TEST_PG='postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable' make test-race
```

After any run, inspect and reproduce trials (`<run>` is a run id under
`.crucible/runs` or a run directory path):

```sh
bin/crucible runs list
bin/crucible explain <run>/<scenario>/<index>        # timeline, evidence, reproduce commands
bin/crucible replay  <run>/<scenario>/<index> --env <env>   # re-run against the recording; exit 6 on divergence
bin/crucible compare <baseline-run> <candidate-run>  # regression test, exit 1 on regression
bin/crucible journal verify <run-dir>/scenarios/<scenario>/trials/<index>/journal.jsonl
```

The booking example (`examples/booking`) runs a Claude-driven booking agent against a
PostgreSQL-backed calendar service. It needs an `ANTHROPIC_API_KEY`; without one,
`crucible run` exits 2 and names the variable before contacting anything. Setup is
described in [docs/deployment.md](docs/deployment.md#3-running-the-booking-example).

## Configuration overview

| Layer | Where | Holds |
|---|---|---|
| Scenario | `kind: Scenario` YAML | sessions, operations, probes, faults, claims, assertions, analyzers, concurrency, trials, timeouts. Portable across environments. |
| Environment | `kind: Environment` YAML | concrete upstream URLs and designations, databases, how to drive the target, plugins, proxy, guard, redaction, limits, telemetry. |
| Project | `crucible.yaml` (found upward, stops at `.git`) | scenario paths, environments directory, run directory, default trials, statistics, report formats, coordinator URL. |
| Process | flags, `CRUCIBLE_*` variables | run directory, coordinator URL and tokens, database URL, listen address, TLS files, worker policy, logging. |

Precedence is flags, then `CRUCIBLE_*` variables, then the project file, then built-in
defaults. Credentials are read only from the environment or from `*_FILE`
files, and secrets inside documents only through `${env:NAME}` and `${file:PATH}`
references. See [docs/configuration.md](docs/configuration.md).

## External requirements

| Needed for | Requirement |
|---|---|
| Local runs | the agent under test and the systems it uses, declared with a non-production designation |
| SQL probes and steps | PostgreSQL (pgx) reachable from the executing process |
| Distributed mode | PostgreSQL for the coordinator (`crucible migrate up`) |
| `claims.source: llm` (optional) | an Anthropic API key in the variable named by `claims.llm.apiKeyEnv` |
| Booking example | PostgreSQL, the example calendar service, `uv`, an Anthropic API key |
| Python agents (optional) | `sdk/python` (`crucible_sdk`, standard library only, Python 3.12+) |

## Guarantees and limitations in brief

- Nothing is contacted and nothing is written before the authorization guard has
  approved every upstream and database as declared non-production. Refusals exit 3
  and are written to the audit log. The guard is a policy check, not a network
  sandbox: traffic the agent sends to hosts it was not given through Crucible is not
  intercepted.
- Every proxied exchange, fault, scheduling decision, claim and snapshot is journaled
  after redaction. Journals are hash-chained and verifiable. A crash leaves a
  verifiable prefix and no recorded result.
- A trial is reproducible from its seed when its scheduling decisions were
  reproducible (no stall). Replay never contacts a system of record and makes no model
  call for claim extraction; it runs the target of a local environment (`--env`), or
  the recorded one only with `--trust-recorded-target`.
- Error trials (Crucible could not drive or observe the agent) are excluded from pass
  rates. Too many of them make a scenario inconclusive, never passing.
- Distributed execution is at-least-once with exactly one recorded result per trial.
  Side effects of a re-executed trial are confined only by `${trial.uid}` namespacing
  and idempotent setup and teardown, which the scenario author must provide.
- The coordinator serves HTTPS with `--tls-cert`/`--tls-key`, and refuses plaintext
  on a non-loopback address unless `--insecure-h2c` acknowledges it. Workers require a
  policy (`--policy`) bounding what submitted runs may execute, or `--unrestricted`.
- Request bodies above `proxy.maxBodyBytes` (16 MiB by default) are refused with 413.
  WebSocket upgrades and response trailers are not proxied.

The full statements are in
[docs/reproducibility-and-statistics.md](docs/reproducibility-and-statistics.md).
Verification results from executed runs are in [docs/verification.md](docs/verification.md).

## Repository map

```
cmd/crucible/            main package
internal/cli/            commands, settings, exit codes, composition root
internal/runner/         trial lifecycle, run loop, replay, exhaustive exploration
internal/proxy/          interposition pipeline, fault execution, live forwarder
internal/fault/          seeded fault planner
internal/sched/          interleaving control: PCT, random, race, exhaustive
internal/replay/         recorded forwarder, matching, divergence diffs, aliasing
internal/guard/          authorization guard and audit
internal/redact/         redaction with HMAC tags
internal/journal/        hash-chained event log, blob store
internal/trace/          trace model, outcome and operation classification
internal/assert/         CEL assertions          internal/celx/   CEL environments
internal/analyze/        built-in trace analyzers
internal/claims/         cel / llm / plugin claim extraction
internal/stats/          intervals, exact tests, SPRT, BH, pass^k, attribution
internal/report/         JSON, JUnit, Markdown, compare, explain
internal/dist/           coordinator API, leasing, reaper, worker, client
internal/store/          store interface; rundir (local), pgstore, migrate
internal/target/         http, subprocess, plugin target adapters
internal/systems/        SQL and HTTP probes and steps
internal/plugin/         JSON-RPC plugin host
internal/telemetry/      OTLP export of run spans, OTLP ingest of agent spans
internal/spec/           document types, strict loading, defaults, JSON Schema
internal/validate/       semantic validation
schema/                  published JSON Schemas (generated: make schema)
sdk/python/              Python SDK: run context, claims, HTTP envelope, plugin server
examples/booking/        calendar service, Claude booking agent, scenarios, environments
tests/e2e/               end-to-end tests with scripted defective agents (test code)
deploy/                  Dockerfile, Compose, Kubernetes manifests
.github/workflows/       CI and the booking-example workflow
```

## Documentation

- [docs/architecture.md](docs/architecture.md): components, data flow, algorithms, decisions
- [docs/reproducibility-and-statistics.md](docs/reproducibility-and-statistics.md): determinism, replay, verdicts, statistics, distributed guarantees
- [docs/configuration.md](docs/configuration.md): documents, fields, defaults, CEL reference, CLI and exit codes
- [docs/integrations.md](docs/integrations.md): target protocols, upstreams, PostgreSQL, Anthropic, OpenTelemetry, CI
- [docs/deployment.md](docs/deployment.md): building, running, migrations, containers, Kubernetes, observability
- [docs/verification.md](docs/verification.md): what has been verified, and how
