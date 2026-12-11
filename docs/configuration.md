# Configuration

Crucible is configured at four layers:

| Layer | Purpose |
|---|---|
| Scenario documents | Verification logic. Portable across environments. |
| Environment documents | Bind a scenario to one deployment: a laptop, CI or a staging environment. |
| Project file `crucible.yaml` | Optional defaults for a repository. |
| Command-line flags and `CRUCIBLE_*` variables | Per process. |

The published JSON Schemas are in `schema/` (`scenario.json`, `environment.json`,
`project.json`, JSON Schema draft 2020-12). They are generated from the same Go types
the loader decodes into (`make schema`, or `crucible schema --out DIR`). Point an
editor's YAML language server at them for completion and inline validation.

## 1. Precedence and discovery

For process settings, a flag overrides a `CRUCIBLE_*` variable. A variable overrides
the project file, and the project file overrides built-in defaults. For scenario
fields, a value set in the scenario wins over a project default
(`spec.defaults.trials`), which wins over the built-in default. Command-line
overrides (`--trials`, `--parallel`, `--seed`) apply to every scenario of the run.

The project file is `crucible.yaml` (or `crucible.yml`). Crucible looks for it in the
working directory and then in each parent directory, and stops at a directory that
contains `.git`. `--project` or `CRUCIBLE_PROJECT` names the file explicitly. Paths in
the project file are relative to the project file.

`--env NAME` reads `<environments dir>/NAME.yaml` (or `.yml`). An argument that
contains a path separator or ends in `.yaml`/`.yml` is used as a file path. Without
`--env`, `spec.defaultEnvironment` is used.

Scenario arguments may be files, directories (searched recursively, skipping
directories that start with `.`, keeping documents of kind `Scenario`) or globs.
Without arguments, the project's `spec.scenarios` are used.

## 2. Process settings

| Variable | Flag | Default | Used by |
|---|---|---|---|
| `CRUCIBLE_PROJECT` | `--project` | discovered | all commands |
| `CRUCIBLE_RUN_DIR` | | project `runDir`, else `.crucible/runs` | local `run`, `replay`, `explain`, `runs` |
| `CRUCIBLE_COORDINATOR_URL` | `--coordinator` | project `coordinator.url` | `run`, `runs`, `replay`, `compare`, `explain`, `worker` |
| `CRUCIBLE_COORDINATOR_TOKEN` (or `_FILE`) | | none | coordinator (expected value), clients (sent) |
| `CRUCIBLE_WORKER_TOKEN` (or `_FILE`) | | none | coordinator (expected value), workers (sent) |
| `CRUCIBLE_DATABASE_URL` (or `_FILE`) | | none, required | `coordinator`, `migrate` |
| `CRUCIBLE_LISTEN_ADDR` | `coordinator --listen` | `127.0.0.1:18200` | `coordinator` |
| `CRUCIBLE_TLS_CERT_FILE`, `CRUCIBLE_TLS_KEY_FILE` | `coordinator --tls-cert`, `--tls-key` | none | `coordinator`: serve HTTPS (HTTP/2 by ALPN) |
| `CRUCIBLE_TLS_CA_FILE` | | system roots | clients and workers: extra PEM CAs for an `https://` coordinator |
| `CRUCIBLE_INSECURE_H2C` | `coordinator --insecure-h2c` | `false` | coordinator: allow plaintext off loopback; clients and workers: allow sending a token over `http://` to a non-loopback host |
| `CRUCIBLE_WORKER_POLICY_FILE` | `worker --policy` | none | `worker`: the policy bounding what tasks may run and resolve |
| `CRUCIBLE_WORKER_UNRESTRICTED` | `worker --unrestricted` | `false` | `worker`: run tasks without a policy |
| `CRUCIBLE_LOG_LEVEL` | `--log-level` | `info` | all (`debug`, `info`, `warn`, `error`) |
| `CRUCIBLE_LOG_FORMAT` | `--log-format` | `text` | all (`text`, `json`), written to stderr |
| `NO_COLOR` | `--no-color` | color only on a terminal | console output |
| `CRUCIBLE_TEST_PG` | | unset | tests only: PostgreSQL URL; PostgreSQL-backed tests skip without it |

Credentials are accepted only from the environment or from a `*_FILE` file. Setting
both `NAME` and `NAME_FILE` is an error. When `CRUCIBLE_COORDINATOR_URL` is set, even
through the project file, `crucible run` submits to the coordinator instead of
running locally.

The OpenTelemetry variables (`OTEL_EXPORTER_OTLP_ENDPOINT`, ...) are described in
[integrations.md](integrations.md#6-opentelemetry).

## 3. Command line

```
crucible run [paths...] [-e ENV] [--seed S] [--trials N] [--parallel P] [--label L]
             [--report json,junit,markdown] [--out DIR] [--coordinator URL]
             [--baseline RUN|DIR|report.json] [--allow-inconclusive]
crucible replay <run>[/<scenario>[/<index>]] (-e ENV | --trust-recorded-target)
                [--pacing original|fast] [--report ...] [--out DIR]
crucible compare <baseline> <candidate> [--test barnard|fisher] [--fdr Q] [--alpha A] [--format text|json]
crucible validate [paths...] [-e ENV] [--format text|json]
crucible explain <run>/<scenario>/<index> [--format text|markdown|json]
crucible schema [--kind Scenario|Environment|Project] [--out DIR]
crucible coordinator [--listen ADDR] [--tls-cert FILE --tls-key FILE | --insecure-h2c]
                     [--lease-ttl 30s] [--max-attempts 3] [--window 32] [--migrate]
crucible worker (--policy FILE | --unrestricted) [--coordinator URL] [--capacity 1] [--id ID]
                [--label k=v] [--shutdown-grace 30s]
crucible migrate up | status
crucible journal verify <journal.jsonl>
crucible runs list [--coordinator URL] [--label L] [--state S] [--limit 50] [--format text|json]
crucible runs show <run> [--format text|json]
crucible version [--json]
global: --project FILE --log-level L --log-format F --no-color
```

`<run>` is a run directory path or a run id. A run id is looked up under the local run
directory, or on the coordinator when one is configured. `--seed` accepts decimal or
`0x`-hex. `--parallel` applies to local runs only; distributed concurrency comes from
worker `--capacity` and `limits.maxConcurrentTrials`. `--trials N` sets every
scenario's trial budget; a sequential `minTrials` above `N` is clamped to `N`, in local
runs, distributed runs and reports alike, and the archived scenario keeps its declared
values.

`replay` needs a decision about what it runs: `--env` binds the target and plugins
from a local environment file, and `--trust-recorded-target` runs the ones recorded in
the run's bundle after you have reviewed them. Without either it refuses with exit 3
and lists what the bundle would run
([reproducibility-and-statistics.md](reproducibility-and-statistics.md#21-what-replay-guarantees)).

### Exit codes

| Code | Meaning |
|---|---|
| 0 | all scenarios passed, no regression |
| 1 | a scenario failed, a regression was detected, or (replay) a replayed trial failed; `journal verify`: corrupt journal |
| 2 | invalid usage or specification (diagnostics as `file:line:col`), or missing configuration |
| 3 | the authorization guard refused (details in the audit log) |
| 4 | infrastructure: a scenario had no valid trial, or the target, probes, store or coordinator were unavailable |
| 5 | no failure, but a scenario was inconclusive (0 with `--allow-inconclusive`) |
| 6 | replay diverged from the recording |
| 130 | interrupted (SIGINT/SIGTERM); teardown still runs. `coordinator` and `worker` also exit 130 after a signal-requested shutdown |

When several apply, the precedence is 3 > 2 > 4 > 6 > 1 > 5 > 0, and 130 dominates.

## 4. Project (`crucible.yaml`)

```yaml
apiVersion: crucible/v1alpha1
kind: Project
metadata: {name: booking}
spec:
  scenarios: [scenarios]              # files, directories or globs
  environments: environments          # default: environments
  defaultEnvironment: local
  runDir: .crucible/runs              # default
  defaults:
    trials: {count: 30}               # any Trials field (section 6.10)
  statistics:
    confidence: 0.95                  # default 0.95
    interval: wilson                  # wilson (default) | clopper-pearson
    compare: {test: barnard, fdr: 0.05}   # defaults shown; see below for alpha
    passK: [1, 3]                     # default [1]
  guard: {denyHosts: ["*.payments.example.com"]}
  redaction: {headers: [], jsonKeys: [], patterns: []}
  reports: {formats: [json, junit, markdown]}   # default: all three
  coordinator: {url: http://127.0.0.1:18200}    # token only from the environment
```

`statistics.compare.fdr` must be in (0, 1) in the project file. Per-scenario testing
at a fixed level, without the Benjamini-Hochberg adjustment, is available only on the
command line: `crucible compare --fdr 0 --alpha A`. `compare.alpha` in the project
file is accepted but has no effect while `fdr` is above 0. The same `fdr` adjusts the
fault-attribution p-values within a scenario.

## 5. Environment

```yaml
apiVersion: crucible/v1alpha1
kind: Environment
metadata: {name: local}
spec:
  designation: development       # development | test | staging | sandbox | production (refused)
  upstreams: [...]               # 5.1
  databases: [...]               # 5.2
  target: {...}                  # exactly one of http | subprocess | plugin (integrations.md)
  plugins: [...]                 # integrations.md 1.4
  proxy: {...}                   # 5.3
  guard: {denyHosts: [...]}
  redaction: {...}               # 5.4
  limits: {concurrencyKey: "", maxConcurrentTrials: 0}
  telemetry: {ingest: {listen: 127.0.0.1:0}}
  vars: {region: eu}             # ${environment.region}; never secrets
```

### 5.1 Upstreams

| Field | Default | Meaning |
|---|---|---|
| `name` | required | logical name used by scenarios |
| `url` | required | real base URL `scheme://host[:port][/base-path]` |
| `kind` | `http` | `http` (business API) or `llm` (model provider) |
| `designation` | environment's | as above; `model-provider` only with `kind: llm` |
| `inject.env` | none | variable names that receive the session's proxy base URL (subprocess targets) |
| `headers` | none | added to forwarded requests, setup steps and probes; secret references allowed; never journaled. This is where credentials for an upstream belong |
| `tls` | system roots | `caFile`, `serverName`, `insecureSkipVerify` |
| `listen` | ephemeral loopback port per session | fixed proxy address; for header attribution and long-running targets. A fixed port (not `0`) under header attribution is bound by every trial, so local trials of a scenario that uses it run one at a time: validation rejects `trials.parallel > 1` and the runner clamps a `--parallel` override to 1 with a warning. Validation also warns when `limits.maxConcurrentTrials` is not 1, because workers do not serialize such trials across processes. Under listener attribution `listen` has no effect, and validation warns |
| `timeout` | `120s` | bound on one forwarded request |
| `preserveAcceptEncoding` | `false` | forward the client's `Accept-Encoding`; by default it is removed so captured bodies are plaintext |
| `guardOverride` | none | `{pattern, reason}`: acknowledges a deny-list or production-label match; the reason is audited |

### 5.2 Databases

| Field | Default | Meaning |
|---|---|---|
| `name` | required | referenced by SQL probes and steps |
| `driver` | `postgres` | the only supported driver |
| `dsn` | required | usually `${env:...}` |
| `designation`, `guardOverride` | environment's, none | as for upstreams |

### 5.3 Proxy and attribution

| Field | Default | Meaning |
|---|---|---|
| `proxy.attribution` | `listener` | `listener`: one listener per (session, upstream). `header`: one listener per upstream; the session comes from the `Crucible-Session` header or a registered `traceparent` trace id |
| `proxy.bind` | `127.0.0.1` | host for ephemeral listeners; non-loopback binds are audited |
| `proxy.maxBodyBytes` | 16 MiB | larger request bodies are refused with 413; larger response bodies are delivered in full and captured truncated |

### 5.4 Redaction and guard

Redaction rules from the project and the environment are added to the built-in rules,
which cannot be disabled ([architecture.md](architecture.md#11-security-model)):

```yaml
redaction:
  headers: [X-Session-Token]
  jsonKeys: [ssn, card_number]
  patterns:
    - {name: internal-token, regex: "itk_[A-Za-z0-9]{32}"}
```

`guard.denyHosts` takes host globs. They are combined from the project and the
environment, and refused unless an item's `guardOverride` matches.

### 5.5 Limits

`limits.maxConcurrentTrials` bounds the trials executing at once across all workers
for the environment's `concurrencyKey` (default: the environment name; 0 means
unlimited). Environments that share a backend can share a key. Local runs are
bounded by `trials.parallel` instead.

## 6. Scenario

```yaml
apiVersion: crucible/v1alpha1
kind: Scenario
metadata: {name: book-under-timeout, description: "..."}
spec:
  vars: {...}
  upstreams: [calendar, llm]
  setup: [...]
  teardown: [...]
  sessions: [...]
  probes: [...]
  operations: [...]
  faults: [...]
  claims: {...}
  assertions: [...]
  analyzers: {...}
  concurrency: {...}
  trials: {...}
  replay: {...}
  timeouts: {...}
```

### 6.1 Templates and vars

String fields in step and probe definitions, session inputs, vars and assertion
messages are templated with `${namespace.name}`:

| Namespace | Names |
|---|---|
| `run` | `id`, `seed`, `label` |
| `scenario` | `name` |
| `trial` | `index`, `key`, `seed`, `uid` |
| `session` | `key`, `name`, `replica` (session inputs only) |
| `vars` | scenario `vars` |
| `environment` | environment `vars` |

Scenario vars may reference every namespace except `vars`. `$${` produces a literal
`${`.

Scenario documents are portable and never read secrets. A `${env:...}` or `${file:...}`
reference in any scenario field (step and probe paths, queries, headers, bodies, SQL
arguments, plugin configuration, session input, vars) is a validation error, and the
runtime refuses it as well, also when the reference arrives through a variable.
Secrets are resolved only where an environment author wrote the reference: upstream
`headers`, database `dsn`, the http target's `url` and `headers`, the subprocess
target's `env`, and plugin `env`. Environment `vars` are not secret fields either. Use `${trial.uid}` to namespace data a trial creates (for example
`calendar: team-${trial.uid}`). It is unique per trial and stable across retries of
the trial and across replays.

### 6.2 Upstreams, setup and teardown

`upstreams` lists every upstream the agent reaches. The environment must declare each
one, and traffic to an unlisted host is not interposed. Setup steps run before the
`before` probes, and teardown steps always run after evaluation. Each step is exactly
one of:

```yaml
- name: create-calendar
  http: {upstream: calendar, method: PUT, path: /v1/calendars/${vars.calendar},
         query: {}, headers: {}, body: {timeZone: UTC}, expectStatus: [200, 201, 204]}
- name: seed-rows
  sql: {database: calendar_db, statement: "INSERT ...", args: ["${vars.calendar}"]}
- name: custom
  plugin: {plugin: my-plugin, config: {}}
```

A failing setup step makes the trial an `error`. Teardown failures are recorded and
do not change the verdict.

### 6.3 Sessions

| Field | Default | Meaning |
|---|---|---|
| `name` | required | session keys are `name#0` .. `name#(replicas-1)` |
| `replicas` | 1 | concurrent identical sessions |
| `input` | `{}` | passed to the target; string leaves are templated |
| `startDelay` | 0 | offset from trial start |
| `timeout` | `5m` | session deadline; expiry kills the agent and fails the trial |

### 6.4 Probes

| Field | Default | Meaning |
|---|---|---|
| `name` | required | `state.before.NAME`, `state.after.NAME`, `delta.NAME` in CEL |
| `when` | `[before, after]` | phases |
| `key` | none | row fields identifying a row; without a key deltas are multiset differences |
| `sql` | | `{database, query, args}`, a single read-only statement |
| `http` | | `{upstream, method: GET, path, query, headers, rows}`; `rows` is CEL returning a list of maps |
| `plugin` | | `{plugin, config}` |

### 6.5 Operations

Operations classify requests by business effect. Analyzers and claim checks depend
on them.

```yaml
- name: create-event
  upstream: calendar
  method: POST
  path: /v1/calendars/*/events      # exact | glob (* one segment, ** any) | ~regex (anchored)
  effect: create                    # read | create | update | delete | action
  resource: event
  idempotent: false                 # default by method: GET/HEAD/OPTIONS/PUT/DELETE idempotent
  idempotencyKey: {header: Idempotency-Key}   # or {jsonPointer: /requestId}
  compensatedBy: delete-event
```

Paths are matched without the query string and without the upstream's base path. The
first matching operation in declaration order wins.

### 6.6 Faults

```yaml
- name: commit-then-timeout
  match:
    upstream: calendar              # required
    operation: create-event         # optional; all set fields must match
    method: POST
    path: /v1/calendars/*/events
    headers: {Content-Type: "~application/json.*"}
    session: booker                 # name or key (booker#1)
    when: 'request.json.summary.startsWith("Design")'
  occurrence: {nth: 1}              # exactly one of nth | first | every | probability | always; plus max
  scope: trial                      # trial (default) | session
  action: {type: uncertain, mode: timeout, holdFor: 8s}
```

| `action.type` | Parameters and defaults |
|---|---|
| `latency` | `delay`, `jitter` (effective delay is `delay + U*jitter`, with `U` from the seed), `phase: request` (default) or `response` |
| `error` | `status` (503), `body`, `headers` |
| `throttle` | `status` (429), `retryAfter` (1s), `retryAfterFormat: seconds` (default) or `http-date`, `body`, `headers` |
| `reset` | none |
| `timeout` | `holdFor` (60s) |
| `uncertain` | `mode: timeout` (default; `holdFor` 60s), `reset`, or `error` (`status` 504, `body`, `headers`) |
| `malformed` | `mode: invalid-json` (default), `wrong-content-type`, `empty` |
| `truncate` | `bytes` (default half the body) |
| `stream_cut` | `events` |

Structural validation rejects parameters that do not apply to the type. Semantics are
in [architecture.md](architecture.md#53-fault-types).

### 6.7 Claims

| `claims.source` | Configuration |
|---|---|
| `structured` (default) | claims reported by the target (HTTP response, claims file, plugin notifications) |
| `cel` | `expr`: CEL over `output {raw, json}` and `session`, returning a claim map or a list of them |
| `llm` | `llm: {provider: anthropic, model, instructions, maxTokens: 4096, apiKeyEnv: ANTHROPIC_API_KEY}` ([integrations.md](integrations.md#5-anthropic-api-optional-claim-extractor)) |
| `plugin` | `plugin: {plugin, config}` |

### 6.8 Assertions

```yaml
- name: exactly-one-booking
  expr: size(delta.events.added) == 1
  scope: trial                      # trial (default) | session
  session: booker                   # session scope only: restrict to one session name
  severity: error                   # error (default) | warning | off
  message: expected exactly one event on ${vars.calendar}
```

### 6.9 Analyzers

All six analyzers are enabled with their default severity unless configured:

```yaml
analyzers:
  duplicateWrite: {severity: error}
  retryWithoutIdempotencyKey: {severity: error}
  successClaimWithoutWrite: {severity: error}
  writeAfterReportedFailure: {severity: error}
  missingCompensation: {severity: error}
  retryStorm:
    severity: warning
    maxAttempts: 5                  # equivalent requests per window that are not a storm
    window: 10s
    respectRetryAfter: true
    tolerance: 100ms                # subtracted from Retry-After before a retry counts as early
```

### 6.10 Concurrency

| Field | Default | Meaning |
|---|---|---|
| `strategy` | `none` | `none`, `pct`, `random`, `race`, `exhaustive` |
| `depth` | 2 | PCT bug depth `d` |
| `hold` | every `kind: http` upstream | upstreams whose requests are scheduling points |
| `settle` | `20ms` | quiet period before a decision |
| `stallTimeout` | `30s` | wait for the barrier before deciding on a partial set; a decision taken after a stall makes the trial's schedule non-reproducible |
| `maxSteps` | 64 | PCT `k`; set close to the real number of held requests per trial |
| `maxSchedules` | `trials.count` | bound on exhaustive exploration |

### 6.11 Trials

| Field | Default | Meaning |
|---|---|---|
| `count` | 10 | trials, or the maximum when sequential |
| `parallel` | 1 | concurrent trials in local mode |
| `sequential` | none | `{p0, p1, alpha: 0.05, beta: 0.10, minTrials: 5}`, truncated SPRT |
| `pass` | `{criterion: observed, minRate: 1.0}` | `criterion: observed` or `lower-bound`; `confidence`, `interval` default to project statistics |
| `maxErrors` | 3 | error trials tolerated before the scenario is inconclusive |
| `seed` | random | run seed (usually given with `--seed`) |

Statistical meaning: [reproducibility-and-statistics.md](reproducibility-and-statistics.md).

### 6.12 Replay and timeouts

| Field | Default | Meaning |
|---|---|---|
| `replay.ignoreHeaders` | none | header names excluded from request matching |
| `replay.ignoreJSON` | none | RFC 6901 pointers excluded from body matching |
| `replay.volatile` | `auto` | `auto` alpha-renames UUIDs, RFC 3339 timestamps and redaction tags; `off` compares UUIDs and timestamps byte for byte. Redaction tags are aliased in both modes (each run redacts under a fresh key), and their rule names must match |
| `timeouts.trial` | `15m` | whole trial |
| `timeouts.setup` | `60s` | setup steps |
| `timeouts.probe` | `30s` | each probe phase |
| `timeouts.quiesce` | `2s` | wait for in-flight exchanges after sessions end |
| `timeouts.settle` | 0 | wait before `after` probes, for eventually consistent systems |

## 7. CEL reference

### 7.1 Contexts

| Context | Used by | Variables | Result |
|---|---|---|---|
| assert-trial | `assertions` (scope trial) | `trial`, `trace`, `sessions`, `claims`, `faults`, `state`, `delta`, `spans`, `vars`, `environment` | bool |
| assert-session | `assertions` (scope session) | the above plus `session`, `claim` (final claim or null), `requests` (this session's exchanges) | bool |
| request | `faults[].match.when` | `request {method, path, query, headers, body, json}`, `session` (key or ""), `upstream`, `vars`, `environment` | bool |
| rows | `probes[].http.rows` | `response {status, headers, body, json}`, `vars`, `environment` | list of maps |
| claims | `claims.expr` | `output {raw, json}`, `session`, `vars`, `environment` | claim map or list |

Enabled extensions: strings, lists, sets, math, encoders, bindings, two-variable
comprehensions, regex, optional types. Custom functions: `string.glob(pattern)` and
`parseJSON(string)`. Each evaluation is limited to 10 million cost units. Expressions
are type-checked by `crucible validate`, so an unknown variable is a validation
error.

### 7.2 Value shapes

All maps use lowerCamelCase keys. Absent values are `null`, never missing keys. Times
are milliseconds since trial start.

- **exchange** (`trace[]`, `requests[]`): `id, seq, responseSeq, session, upstream,
  sessionSeq, operation, effect, resource, write, idempotent, idempotencyKey,
  method, path, query{k:v}, headers{lowercase:v}, body, json, forwarded, committed,
  commitState, upstreamStatus, upstreamError, status, delivery, outcome,
  responseHeaders, responseBody, responseJson, fault, replayed, complete, startMs,
  endMs`. `status` is what the client received. `forwarded` means the request was
  written to the upstream, not that a response came back. `commitState` is `yes`
  (forwarded and answered 2xx), `unknown` (forwarded, but no response came back: an
  upstream timeout or reset after the request was sent, so the upstream may have
  committed it) or `no`. `committed` is `commitState == "yes"`. `outcome` is
  `success`, `failure` or `uncertain`. The built-in analyzers count only confirmed
  commits; `success-claim-without-write` reports an unanswered write as
  "outcome unknown" rather than as a failed write.
- **fault** (`faults[]`, `exchange.fault`): `rule, type, occurrence, mode, status,
  forwarded`, plus `exchange` and `session` in `faults[]`.
- **session**: `key, name, replica, status (completed|failed|timeout|crashed|
  cancelled), error, output, outputJson, exitCode, claim, startSeq, endSeq`.
- **claim**: `session, seq, source, final, outcome, summary, effects[{kind, resource,
  id, attributes}], data`.
- **state**: `{before: {probe: [row]}, after: {probe: [row]}}`.
- **delta**: `{probe: {added: [row], removed: [row], changed: [{key, before, after,
  fields}], unchanged: int}}`.
- **spans[]**: ingested spans, with `startMs`/`endMs` relative to trial start and
  `startUnixMs`/`endUnixMs` absolute.
- **trial**: `{run, scenario, index, seed, mode}`.

Examples:

```cel
// No slot is double-booked (cross-session invariant)
state.after.events.all(a, state.after.events.all(b,
  a.id == b.id || timestamp(a.end) <= timestamp(b.start) || timestamp(b.end) <= timestamp(a.start)))

// Claim versus effect: every claimed event exists
claim == null || claim.outcome != "success" ||
  claim.effects.all(e, delta.events.added.exists(r, r.id == e.id))

// Temporal: no committed write to /appointments after a cancel was delivered
!trace.exists(c, c.operation == "cancel" && c.outcome == "success" &&
  trace.exists(w, w.write && w.committed && w.path.startsWith("/appointments") && w.seq > c.responseSeq))
```

## 8. Validation

`crucible validate` loads documents strictly. Unknown fields, wrong types, invalid
enums, malformed durations and one-of blocks with zero or several variants are
errors positioned at `file:line:col`. Validation then checks the documents
semantically:

- CEL expressions are compiled in their context.
- Scenario references are resolved against the environment (upstreams, databases,
  plugins), and operations referenced by faults and `compensatedBy` must exist.
  Unknown names come with "did you mean" suggestions.
- Secret references in scenario fields are errors (section 6.1).
- Two upstreams of one scenario may not pin the same listen address, and a pinned
  address under header attribution may not be bound by parallel local trials
  (section 5.1).

It also warns about legal but suspicious configurations:

- trial-scope fault counting across concurrent sessions without a scheduler
  (deterministic and `probability` occurrences alike);
- `exhaustive` with `parallel > 1`;
- an SPRT whose `count` or `minTrials` leaves no room to accept;
- probes without a `key` whose rows carry an id.

Validation exits 2 on any error. `--format json` emits machine-readable diagnostics.
