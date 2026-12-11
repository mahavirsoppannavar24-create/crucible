# Integrations

This document describes each external system Crucible talks to: what the
integration does, which credentials and configuration keys it needs, how
authentication works, and how failures surface. Field reference and defaults are in
[configuration.md](configuration.md). Which integrations have been exercised, and
against what, is recorded in [verification.md](verification.md).

Credentials never appear in documents as literals. Every field that may carry one
accepts the secret references `${env:NAME}` (an environment variable of the
executing process) and `${file:PATH}` (a file, trailing newline trimmed). The
reference is resolved on the machine that executes the trial and never written to
bundles, journals, reports or logs. Its resolved value is added to the run's
redaction rules. A reference that does not resolve is a configuration error naming
it, raised before anything is contacted.

## 1. The agent under test (target adapters)

The environment declares exactly one target under `spec.target`. All three adapters
share one contract:

- Agent misbehaviour (a non-zero exit, a crash, a timeout, a non-2xx answer, an
  invalid claim) becomes the session outcome, which is evaluated.
- Only a failure to drive the agent at all (spawn failure, connection refused, a
  response that is not the protocol) makes the trial an `error`.

Every session receives the same context: run id, scenario, trial index, session key
(`name#replica`), name and replica, the session seed, a logical "now" (RFC 3339,
one-second resolution), a deadline, the proxy base URL of each upstream, and a W3C
`traceparent`.

### 1.1 Claims

Claims are what the agent says it did. The JSON shape is the same on every channel:

```json
{"outcome": "success", "summary": "booked the design review",
 "effects": [{"kind": "create", "resource": "event", "id": "evt_0002",
              "attributes": {"start": "2027-03-01T10:00:00Z"}}],
 "data": {}, "final": true}
```

`outcome` is one of `success`, `failure`, `partial`, `pending` or `unknown`. Effect
`kind` is one of `create`, `update`, `delete` or `action`. Decoding is strict: an
unknown member (typically a misspelt `effects`) makes the session `failed` with the
reason, while valid claims around it are still delivered. A session's claim is its
last `final` claim, or else its last claim. Claims are redacted and journaled as
they arrive.

### 1.2 HTTP target

```yaml
target:
  http:
    url: http://127.0.0.1:18251/session
    headers: {Authorization: "Bearer ${env:AGENT_TOKEN}"}
    timeout: 5m          # default: the session timeout
```

For each session Crucible sends `POST <url>` with `Content-Type: application/json`,
the configured headers (secrets resolved), a `traceparent` header, and the body:

```json
{"crucible": {"protocol": "1", "run": "<run id>", "scenario": "<name>", "trial": 3,
              "session": {"key": "booker#0", "name": "booker", "replica": 0},
              "seed": "0x...", "now": "2026-12-10T16:19:00Z",
              "upstreams": {"calendar": "http://127.0.0.1:53211"},
              "deadline": "2026-12-10T16:24:00Z"},
 "input": {"...": "templated session input"}}
```

A 2xx response must be a JSON object with only the optional members `output`,
`claims` (a list of claims) and `status` (`completed` or `failed`). An unknown member
is a protocol error. A non-2xx response makes the session `failed`, and its body is
kept as output. A timeout makes the session `timeout`. Redirects are not followed.
The request goes to the target directly: `HTTP_PROXY` and `HTTPS_PROXY` in Crucible's
environment are ignored, so no proxy receives the session input or the configured
headers. Responses are capped at 16 MiB. The request deadline is the earlier of the session
deadline and `timeout`.

Upstream URLs differ per request because listeners are per trial. A long-running
agent must therefore use the URLs from the envelope, or use header attribution with
fixed `listen` addresses ([configuration.md](configuration.md#53-proxy-and-attribution)).

### 1.3 Subprocess target

```yaml
target:
  subprocess:
    command: [uv, run, --locked, --project, agent, booking-agent]
    dir: ""                    # relative to crucible's working directory
    env: {ANTHROPIC_API_KEY: "${env:ANTHROPIC_API_KEY}"}
    inheritEnv: [HOME, PATH]
```

One process per session. `command` is an argv list (no shell). Its environment is
built from nothing but the following:

1. the `inheritEnv` variables present in Crucible's own environment;
2. `env` (templated, secrets resolved);
3. each upstream's `inject.env` names, set to the session's proxy base URL;
4. the protocol variables `CRUCIBLE_PROTOCOL=1`, `CRUCIBLE_RUN_ID`,
   `CRUCIBLE_SCENARIO`, `CRUCIBLE_TRIAL`, `CRUCIBLE_SESSION`,
   `CRUCIBLE_SESSION_NAME`, `CRUCIBLE_SESSION_REPLICA`, `CRUCIBLE_SEED` (0x-hex),
   `CRUCIBLE_NOW`, `CRUCIBLE_DEADLINE`, `CRUCIBLE_UPSTREAMS` (JSON object of base
   URLs) and `TRACEPARENT`;
5. `CRUCIBLE_CLAIMS_FILE` and `CRUCIBLE_OUTPUT_FILE`;
6. with telemetry ingest: `OTEL_EXPORTER_OTLP_ENDPOINT`, the OTLP protocol variables
   set to `http/protobuf`, `OTEL_METRICS_EXPORTER=none` and `OTEL_LOGS_EXPORTER=none`.

Standard input is the session input as JSON. The agent appends claims to
`CRUCIBLE_CLAIMS_FILE` as JSON Lines. Crucible tails the file every 50ms and once more
after exit. Truncating or replacing the file mid-session fails the session. The
output is `CRUCIBLE_OUTPUT_FILE` if the agent wrote it, otherwise standard output.
Standard output and standard error are captured up to 1 MiB each and journaled as
redacted blobs.

The process runs in its own process group. At the deadline the group receives
SIGTERM, then SIGKILL after 5 seconds, and once the leader exits the whole group is
killed so that grandchildren cannot outlive the session. Exit 0 is `completed`, a
non-zero exit is `failed`, death by signal is `crashed`, and the deadline is
`timeout`. Supported on Unix-like systems.

### 1.4 Plugin target, probes, steps and extractors

Plugins are processes declared under `spec.plugins` that speak JSON-RPC 2.0 over
standard input and output, one JSON object per line (UTF-8, at most 16 MiB per line).
Standard error is logged by Crucible.

```yaml
plugins:
  - name: my-agent
    command: [python, -m, my_agent.crucible_plugin]
    env: {API_TOKEN: "${env:API_TOKEN}"}
    inheritEnv: [PATH, HOME]
    startTimeout: 10s
target:
  plugin: {plugin: my-agent, config: {variant: b}}
```

| Direction | Message |
|---|---|
| host to plugin, request | `initialize {protocol: "1", crucible, plugin, config}` returns `{protocol: "1", capabilities: [...]}` (any of `target`, `probe`, `step`, `extractor`) |
| | `target/prepare {trial, config}` once per trial; `target/runSession {session}` returns `{status, output, exitCode?, error?}` |
| | `probe/snapshot {probe, phase, config, trial}` returns `{rows: [...]}`; `step/run {phase, step, config, trial}` returns `{}` |
| | `extractor/extract {session, output}` returns `{claims: [...]}` |
| | `shutdown`, then the notification `exit` |
| host to plugin, notification | `$/cancelRequest {id}` |
| plugin to host, notification | `session/claim {session, claim}`, `log {level, message}` |

The `session` object of `target/runSession` carries a unique `id` in addition to the
key. A plugin must echo that `id` as `session` in `session/claim`. A bare key is
accepted only while exactly one session with that key is running.

A plugin is started lazily on first use, once per run, and shared by all trials. It
must report protocol `"1"` and every capability the environment uses, otherwise the
run fails with a configuration error. Start and `initialize` are bounded by
`startTimeout` (default 10s); exceeding it is `unavailable`. A plugin that exits,
writes a non-JSON line or an oversized line, or answers with neither result nor error
is killed and not restarted. Its in-flight and later calls fail, and the trial is an
`error`. On close the host sends `shutdown` and `exit`, waits 5 seconds, then kills
the process group. `initialize.config` is currently always `{}`. Per-use
configuration travels in the `config` of each call.

Error codes map to Crucible error kinds: `-32601` (missing capability) is a
configuration error, `-32602` an invalid specification, `-32800` a cancellation, and
`-32603` or `-32000..-32099` a target error (for `target/*` and `extractor/*`) or a
probe error (for `probe/*` and `step/*`).

### 1.5 Python SDK

`sdk/python` (`crucible_sdk`, standard library only, Python 3.12+) implements the
agent side of all three adapters:

- `crucible_sdk.context()`: the run context from the `CRUCIBLE_*` variables, or from
  an HTTP envelope; `context().upstream(name)` returns a base URL.
- `crucible_sdk.claim(...)`, `Claim`, `Effect`: append a claim durably (single
  `O_APPEND` write and fsync) to the claims file.
- `crucible_sdk.output(...)`, `read_input()`: write the output file atomically; read
  the session input.
- `parse_envelope(...)`, `respond(...)`: the HTTP target envelope.
- `crucible_sdk.plugin.Plugin`: a plugin server with `@plugin.target`,
  `@plugin.prepare`, `@plugin.probe`, `@plugin.step` and `@plugin.extractor`
  handlers.

Outside Crucible (`CRUCIBLE_PROTOCOL` unset) the SDK is inert: `claim()` records
nothing and returns `False`.

## 2. Upstreams: business APIs and model providers

Each dependency the agent reaches is declared once in the environment and listed by
name in the scenario's `upstreams`:

```yaml
upstreams:
  - name: calendar
    url: https://calendar.staging.internal.example/api   # real base URL, may have a path
    designation: staging
    inject: {env: [CALENDAR_URL]}
    headers: {Authorization: "Bearer ${env:CALENDAR_TOKEN}"}
    tls: {caFile: /etc/ssl/internal-ca.pem}
    timeout: 120s
  - name: llm
    url: https://api.anthropic.com
    kind: llm
    designation: model-provider
    inject: {env: [ANTHROPIC_BASE_URL]}
```

**What it does.** Crucible starts a proxy listener for the upstream and gives the
agent its URL. Every request is journaled, possibly held by the scheduler, possibly
faulted, and forwarded to `url`. The agent must take its base URL from the injected
variable (most SDKs read one, for example `ANTHROPIC_BASE_URL` for Anthropic's).

**Credentials and auth.** Two options:

- The agent sends its own credentials (for example its model API key). They pass
  through the proxy unchanged and are redacted in the journal.
- Crucible adds `headers` to every forwarded request, and also to setup steps and
  probes. These headers exist only on the wire and are never journaled. Use this when
  the agent should not hold the credential.

TLS to the upstream uses the system roots, or `tls.caFile`. `tls.serverName`
overrides SNI. `tls.insecureSkipVerify` exists for test systems with self-signed
certificates.

**Guard.** Every upstream needs a non-production designation, or `model-provider`
together with `kind: llm`. Its host must pass the production-label heuristic and
`denyHosts`, unless a `guardOverride {pattern, reason}` acknowledges it. Refusals exit
3 before anything is contacted.

**Failure behaviour.** A transport error (connection refused, TLS failure, timeout
after `timeout`) is journaled with its class, and the agent receives a 502 with
delivery `proxy_error`. Whether the agent handles that is what the trial verifies.
`kind: llm` upstreams are not scheduling points by default, and they are recorded and
replayed like any other upstream. Model calls replay without contacting the provider.

## 3. PostgreSQL as a system of record

```yaml
databases:
  - name: calendar_db
    driver: postgres
    dsn: ${env:CALENDAR_DATABASE_URL}
    designation: development
```

**What it does.** SQL probes read business state, and SQL setup and teardown steps
prepare and clean it. Connections are made directly to the database (not through the
proxy) with `pgx`, as a pool of 4 per database, opened lazily.

**Credentials.** The DSN, normally as a secret reference. The role needs `SELECT` on
what probes read, plus whatever setup and teardown statements need.

**Guarantees.** A probe is a single statement executed in `BEGIN READ ONLY` and
always rolled back. Writes, DDL and `nextval()` fail with SQLSTATE 25006, and
multi-statement scripts are rejected. A step without arguments uses the simple
protocol and may contain several statements, all in one committed transaction. With
arguments it is one prepared statement. String arguments are sent as text and typed
by PostgreSQL from the placeholder context (use `$1::text` where a numeric argument
must bind to text).

**Value mapping.** Integers become `int64`. `numeric` becomes `int64` or `float64`
when that is exact (at most 15 significant digits) and a decimal string otherwise.
`uuid` becomes its canonical string, `timestamptz` and `date` RFC 3339 UTC strings,
`bytea` base64, and `json`/`jsonb` decoded values. A `jsonb` integer beyond 2^53
loses precision. Results are capped at 100,000 rows. Duplicate column names are an
error.

**Failure behaviour.** A failing probe or setup step is journaled and makes the trial
an `error`. Teardown failures are journaled as notes and do not change the verdict.
A DSN that does not resolve is refused by the guard (exit 3, rule `dsn-unresolved`),
naming the variable.

## 4. HTTP systems of record

HTTP probes and steps use a declared upstream's real URL and configured headers,
bypassing the proxy:

```yaml
probes:
  - name: events
    key: [id]
    http:
      upstream: calendar
      path: /v1/calendars/${vars.calendar}/events
      rows: response.json.items      # CEL over {status, headers, body, json}
```

Paths must be absolute, without dot segments, scheme or host, and are joined under
the upstream's base path. Redirects are not followed, and `HTTP_PROXY`/`HTTPS_PROXY`
are ignored (as by the interposition proxy's forwarder), so the configured
credentials travel only to the host the guard authorized. One request is bounded by the upstream `timeout`, and the probe and
step timeouts bound it further. Non-2xx responses reach the `rows` expression. If
the expression fails, the error reports the status and a body snippet. Steps require
a status in `expectStatus`, by default any 2xx. In `rows`, integers beyond 2^53 come
back as decimal strings.

## 5. Anthropic API (optional claim extractor)

Use the extractor when an agent reports its outcome only in free text:

```yaml
claims:
  source: llm
  llm:
    provider: anthropic
    model: claude-opus-5-5         # required; there is no default model
    maxTokens: 4096                # default
    apiKeyEnv: ANTHROPIC_API_KEY   # default
    instructions: "The agent books meetings; an event id looks like evt_NNNN."
```

**What it does.** After a session ends, its redacted output is sent to the configured
model with a system prompt that treats the output as untrusted data. The model is
asked for structured output constrained by a JSON schema of the claim list. The
resulting claims are journaled with source `llm`. They are evidence about the agent
only. Assertions and analyzers still check them against the trace and the probes.

**Credentials and auth.** An Anthropic API key in the variable named by `apiKeyEnv`,
resolved when the run starts. A missing key is a configuration error naming the
variable. The extractor uses the official Anthropic Go SDK with environment defaults
disabled: ambient `ANTHROPIC_BASE_URL` and similar settings are ignored, and the key
is passed explicitly. The extractor calls the provider directly, not through a
declared upstream, so these calls are neither faulted nor recorded as exchanges.

**Request.** It uses the model named in the scenario, with no sampling parameters, no
extended thinking options and no fallback models: claims must be attributable to the
configured model. The SDK retries twice.

**Failure behaviour.** Extraction failure makes the trial an `error`, never a pass:

| Condition | Error kind |
|---|---|
| HTTP 400, 401, 403, 404 | configuration (bad model, key or request) |
| HTTP 429, 5xx, transport errors | unavailable |
| `stop_reason: refusal` | unavailable, with the refusal category |
| `stop_reason: max_tokens` | configuration, with a hint to raise `maxTokens` |

Replay of a scenario with `source: llm` calls the provider again (see
[reproducibility-and-statistics.md](reproducibility-and-statistics.md#23-conditions-and-limits)).

### The booking example's agent

`examples/booking/agent` is an Anthropic-driven agent used as a realistic target. It
reads `ANTHROPIC_API_KEY` (required; there is no offline mode), `BOOKING_AGENT_MODEL`
(default `claude-opus-5-5`), `BOOKING_AGENT_STRATEGY` (`safe` by default, or `naive`),
`BOOKING_AGENT_CALENDAR_TIMEOUT` (seconds), and the injected `CALENDAR_URL` and
`ANTHROPIC_BASE_URL`. It uses adaptive thinking, strict tool definitions and a manual
tool loop, and it ends the session with an honest failure claim on a refusal or
`max_tokens`. Its model traffic goes through the `llm` upstream, so it is recorded and
can be replayed.

## 6. OpenTelemetry

**Export of Crucible's spans.** A local `crucible run` exports run and trial spans
over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` or
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set. Only the `http/protobuf` protocol is
accepted. `OTEL_SDK_DISABLED=true` or `OTEL_TRACES_EXPORTER=none` disable export.
`OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` override the defaults
`service.name=crucible` and `service.version=<version>`. The exporter is the
OpenTelemetry Go `otlptracehttp` exporter, created without explicit options. Its
endpoint, headers (for collector authentication) and timeouts therefore come from the
standard `OTEL_EXPORTER_OTLP_*` variables. Export errors are logged as warnings and do
not affect verdicts.

**Ingest of the agent's spans.** With

```yaml
telemetry:
  ingest: {listen: 127.0.0.1:0}
```

Crucible runs an OTLP/HTTP receiver for traces only (`POST /v1/traces`, protobuf or
JSON, optional gzip; responses are in the request's encoding). Each session receives
the receiver's endpoint and its `TRACEPARENT`. Spans whose trace id belongs to a
session are redacted and journaled as `otel.span`, and are available to assertions as
`spans`. Spans of unknown traces are acknowledged and dropped. Malformed bodies get
400, oversized bodies (over 64 MiB) 413, and unsupported encodings 415. `/v1/metrics`
and `/v1/logs` return 404, which is why sessions get the metrics and logs exporters
set to `none`. Sessions also get `OTEL_EXPORTER_OTLP_PROTOCOL` and
`OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` set to `http/protobuf`, the only protocol the
receiver speaks; these override a gRPC setting in the target's own configuration.
An agent run under `opentelemetry-instrument` needs the
`opentelemetry-exporter-otlp-proto-http` package. OpenTelemetry Python does not read
the `TRACEPARENT` variable by itself: an agent must extract it into its current
context (for example with `opentelemetry.propagate.extract({"traceparent": ...})`),
or its spans carry other trace ids and are dropped as unknown. The receiver has no authentication and binds loopback by default.
Span events and links are not journaled.

## 7. PostgreSQL as the coordinator store

**What it does.** In distributed mode PostgreSQL holds runs, scenarios, tasks and
attempts, trial results, blobs (`bytea`), workers and the append-only audit log.
Leasing uses `FOR UPDATE SKIP LOCKED`, and lease expiry uses the database clock.
`LISTEN/NOTIFY` (`crucible_tasks`, `crucible_runs`) wakes long-polls.

**Credentials.** `CRUCIBLE_DATABASE_URL` or `CRUCIBLE_DATABASE_URL_FILE` (a libpq/pgx
URL). Only the coordinator and `crucible migrate` need it, never workers or clients.
`crucible migrate up` needs a role that may create the schema objects. The
coordinator needs only `SELECT`, `INSERT` and `UPDATE` on the tables and `USAGE`,
`SELECT` and `UPDATE` on the sequences, and should run as a separate role without
`DELETE`, `TRUNCATE` or ownership, so it cannot drop or disable the trigger that keeps
`audit_log` append-only. `deploy/initdb/crucible-roles.psql` creates such a pair of
roles. `crucible migrate status` is read-only: on a database that was never migrated
it reports every migration pending and creates nothing, so it works under the
coordinator's role.

**Failure behaviour.** The coordinator refuses to start when the schema is not
current, when an applied migration was edited (checksum mismatch), or when the
database is newer than the binary. `/readyz` fails while the database is unreachable.
Transactions are retried on serialization failure and deadlock. Behind a connection
pooler in transaction mode, notifications are not delivered, and long-polls fall back
to polling once per second with correctness unaffected.

## 8. Coordinator API (clients and workers)

Clients (`crucible run --coordinator`, `runs`, `replay`, `compare`, `explain` with a
coordinator configured) authenticate with `Authorization: Bearer
<CRUCIBLE_COORDINATOR_TOKEN>`, and workers with `CRUCIBLE_WORKER_TOKEN`. Each token
can instead be given as a file with `*_FILE`. Tokens are compared in constant time.
A coordinator started without both tokens binds only a literal loopback address.

**Transport.** With `--tls-cert` and `--tls-key` (`CRUCIBLE_TLS_CERT_FILE`,
`CRUCIBLE_TLS_KEY_FILE`) the coordinator serves HTTPS, TLS 1.2 or later, with HTTP/2
negotiated by ALPN. The pair is checked at start (matching key, readable PEM, leaf not
expired) and read once, so restart the coordinator after rotating it. Without TLS it
serves HTTP/1.1 and h2c, and it refuses a non-loopback address unless
`--insecure-h2c` (`CRUCIBLE_INSECURE_H2C=true`) acknowledges that the network path is
trusted or encrypted below HTTP. That acknowledgement is written to the audit log, and
the coordinator does not start if it cannot be. Clients and workers use h2c with prior
knowledge for `http://` URLs and HTTP/2 over TLS for `https://` URLs, trust the system
roots plus `CRUCIBLE_TLS_CA_FILE`, and refuse to send a token over `http://` to a
non-loopback host unless `CRUCIBLE_INSECURE_H2C=true`.

**Browser requests are refused.** A request carrying an `Origin` header, or a
`Sec-Fetch-Site` other than `none`, gets 403 on every path, and no CORS headers are
ever granted. Every `POST`, including the bodyless cancel and heartbeat, must declare
`Content-Type: application/json` (a hand-written `curl -X POST .../cancel` needs
`-H 'Content-Type: application/json'`). A request admitted only because its class has
no token must come from a loopback peer and address `127.0.0.1`, `[::1]` or
`localhost`, which defeats DNS rebinding. A request with a valid token is not
Host-checked, so a coordinator with tokens can sit behind a load balancer under any
name.

A missing or wrong token gets 401 with a hint naming the variable. Stale fences and
lost leases are 409 responses with the kinds `stale_fence` and `lease_lost`.

**Workers execute what clients submit.** A bundle names the commands a worker starts,
the variables those processes inherit, and the secret references it resolves. A
worker therefore requires a policy (`--policy FILE` or `CRUCIBLE_WORKER_POLICY_FILE`)
or an explicit `--unrestricted`; with neither it exits 2. Tasks outside the policy are
refused before anything is started or resolved and are recorded as `error` trials.
The policy format is in `crucible worker --help` and in
[deployment.md](deployment.md#43-starting).

## 9. GitHub Actions

Two workflows are provided:

- `.github/workflows/ci.yml` runs `make lint`, `make tidy-check` and `make test-race`
  against a PostgreSQL service container (`CRUCIBLE_TEST_PG`). It also runs ruff,
  mypy and pytest for `sdk/python` and `examples/booking/agent`. No secrets are
  needed.
- `.github/workflows/crucible-example.yml` runs the booking example and compares the
  result with the last successful run on `main`. It needs the repository secret
  `ANTHROPIC_API_KEY` and the token permissions `contents: read` and `actions: read`
  (the latter to download the baseline artifact from another run). Pull requests from
  forks do not receive secrets: the job then writes a notice and a summary and
  succeeds without running. The baseline is the `crucible-example-run` artifact of
  the most recent successful run of the workflow on `main`. A missing or expired
  artifact skips the comparison. The run's exit code follows Crucible's exit codes,
  and its Markdown report and comparison are written to the job summary.
  `workflow_dispatch` accepts the agent strategy and the trial count.

To adopt Crucible in another repository, the pattern is the same: start the systems
the scenarios need, run `crucible run --env ci --report json,junit,markdown`, upload
the run directory as an artifact, and pass the previous run's directory to
`crucible compare` or `crucible run --baseline`.
