# Verification status

What has and has not been executed against this source tree falls into three
categories:

- (a) behaviour verified by automated tests and by running the binaries in a local
  environment;
- (b) integrations implemented against their documentation but not exercised against
  the live service, because that needs credentials or infrastructure;
- (c) definitions that were not executed at all (container builds, cluster and CI
  deployments).

Every number below comes from a single verification pass over the current tree.

## Environment of the pass

| Component | Version |
|---|---|
| Go | 1.27.5, darwin/arm64 |
| PostgreSQL | 19.0, on loopback, used by the PostgreSQL-backed tests and the manual runs |
| Python | 3.12.16, managed by uv 0.13.14 with the committed lock files |
| staticcheck | v0.8.2 (`make lint`) |

## (a) Verified locally

### Static checks and build

| Command | Result |
|---|---|
| `make lint` (gofmt, `go vet`, staticcheck) | exit 0, no findings |
| `make tidy-check` | exit 0 |
| `make build` | exit 0, `bin/crucible` built with `CGO_ENABLED=0` |
| `make schema`, then a diff against `schema/` | no difference |
| `make py-lint` (ruff check, ruff format, mypy for `sdk/python` and `examples/booking/agent`) | exit 0; mypy clean on 13 and 17 source files |
| `uv lock --check` in both Python projects | lock files current |

### Test suites

Go, with the race detector, run three times in a row:

```sh
CRUCIBLE_TEST_PG='postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable' \
CRUCIBLE_TEST_REQUIRE_UV=1 CGO_ENABLED=1 go test -race -p 4 -count=1 ./...
```

| Run | Packages passed | Tests passed (top-level + subtests) | Failed | Skipped | Data races |
|---|---|---|---|---|---|
| 1 | 37 | 1002 (621 + 381) | 0 | 1 | 0 |
| 2 | 37 | 1002 | 0 | 1 | 0 |
| 3 | 37 | 1002 | 0 | 1 | 0 |

One run of the same command without `-race` gave the same counts. A later run with `-race`,
after one test was added to `examples/booking/calendar`, passed all 37 packages with no
failures and no data races. Another 19 packages
have no test files. The one skipped test is `TestBookingExampleLive`
(`tests/e2e`), which runs the booking example against the Anthropic API and needs
`ANTHROPIC_API_KEY`; see (b). The slowest packages under `-race` were `tests/e2e`
(27.5 s), `internal/target` (13.9 s), `internal/dist` (13.5 s), `internal/runner`
(11.7 s) and `internal/telemetry` (11.2 s). A full run took 52 to 65 s of wall time
with `-p 4`.

Python, run through `make py-test`: 80 passed in `sdk/python` and 59 passed in
`examples/booking/agent`, with none failed or skipped.

The repository has no Go benchmarks and no formal models. The Go suite checks the
statistical routines against SciPy reference values stored in
`internal/stats/testdata/scipy_reference.json`.

Coverage of the suites by area (test counts include subtests):

| Area | Packages | Tests | Notes |
|---|---|---|---|
| Interposition, faults, redaction, guard | `internal/proxy`, `fault`, `redact`, `guard` | 177 | all fault types over HTTP/1.1 and h2c, redaction of headers, bodies, queries and paths, guard rules and audit fail-closed behaviour |
| Scheduling and replay | `internal/sched`, `replay` | 70 | PCT, random, race and exhaustive strategies; forced prefixes; partial-order replay matching; volatile aliasing; divergence diffs |
| Verification | `internal/assert`, `analyze`, `claims`, `celx`, `validate` | 92 | the LLM claim extractor against an in-test emulator of the Messages API |
| Statistics and reports | `internal/stats`, `report` | 95 | Wilson, Clopper-Pearson, Fisher, Barnard, Newcombe, Benjamini-Hochberg, SPRT; report goldens; replay of selected trials |
| Local execution | `internal/runner`, `store/rundir`, `cli` | 109 | trial lifecycle, cancellation, owner-only run directories, CLI wiring |
| Distributed execution | `internal/dist`, `store/pgstore`, `store/migrate` | 72 | against PostgreSQL: leasing with fencing, lease expiry, coordinator restart, worker loss, per-target limits, browser-request refusal, migrations |
| Drivers | `internal/target`, `systems`, `plugin`, `telemetry` | 242 | HTTP, subprocess and plugin targets; SQL and HTTP probes against PostgreSQL and test servers; OTLP ingest |
| Example and SDK | `examples/booking`, `examples/booking/calendar`, `sdk/python/hostcontract` | 57 | the calendar service against PostgreSQL; the Python SDK driven by the Go plugin host |
| End to end | `tests/e2e` | 41 | the built binary with scripted agents: detection of each analyzer's failure, seed reproduction of a concurrency bug, replay of a recorded failure, guard refusal, interrupt and teardown, a distributed run surviving a worker crash, a coordinator over TLS |

### Binaries exercised by hand

These checks used the built binary, the example calendar service
(`examples/booking/calendar`) on a loopback port with a fresh PostgreSQL database
behind it, and the scripted retry agent from `tests/e2e`. All processes and databases
created for them were removed afterwards.

| Check | Observed |
|---|---|
| Calendar `/healthz`, `/readyz` | 204, 204; exit 0 on `SIGTERM` |
| `run tests/e2e/testdata/scenarios/uncertain-retry.yaml --seed 0x2a --trials 5`, agent without idempotency keys | `fail`, 0/5, Wilson 95% interval [0.000, 0.434], signature `duplicate-write + retry-without-idempotency-key + exactly-one-booking`; exit 1 |
| Same, agent with idempotency keys | `pass`, 5/5, [0.566, 1.000]; exit 0 |
| Same, with the calendar service not running | 4 `error` trials, scenario inconclusive by `trials.maxErrors`; exit 4 |
| `compare <keyed> <keyless>` | regression, Barnard p = 0.0010, q = 0.0010, effect -1.000 [-1.000, -0.386]; exit 1 |
| `replay <run>/uncertain-retry/2` without `--env` or `--trust-recorded-target` | refused before starting anything; exit 3 |
| `replay <run>/uncertain-retry/2 --env <file>` | `fail` 0/1, 0 divergences; exit 1 |
| `replay <run>/uncertain-retry --env <file>` | `fail` 0/5, 0 divergences; exit 1 |
| `explain <run>/uncertain-retry/0` | timeline, fault, findings, and the reproduce command `crucible replay <run>/uncertain-retry/0 --env manual` |
| `journal verify` on a trial journal | valid, 16 events, complete; exit 0 |
| Permissions of the run directories | 0 of 312 entries readable by group or others |
| `migrate status` on an empty database, then `migrate up` | lists pending migrations and creates no table; then applies them, and `status` reports current |
| `coordinator` with TLS on loopback (throwaway CA) | `/healthz` and `/readyz` 200 over HTTP/2; plaintext request 400; no token 401; valid token 200; request with an `Origin` header 403 |
| `worker` with a policy allowing one agent, `run --coordinator` with 6 trials | `fail` 0/6 as in the local run; 6 trial results stored; audit rows for the submit and interpose decisions |
| A run whose target the worker policy does not allow | refused by the worker before starting anything; `error` trials; exit 4 |
| `SIGTERM` to coordinator and worker | both shut down; exit 130 |
| `validate` in `examples/booking`, environments `local` and `ci` | 6 files, 0 errors, 0 warnings |
| `schema --kind Scenario` | valid JSON Schema (draft 2020-12) |

Configuration errors seen when an integration was left unconfigured:

| Missing configuration | Observed |
|---|---|
| `coordinator` without `CRUCIBLE_DATABASE_URL` | exit 2, names the variable |
| `worker` without a coordinator URL | exit 2 |
| `worker` without `--policy` or `--unrestricted` | exit 2, "no worker policy" |
| `coordinator --listen 0.0.0.0:...` with tokens and without TLS | exit 2, refuses plaintext on a non-loopback address |
| booking example `run --env local` without `CALENDAR_DATABASE_URL` | exit 3, guard rule `dsn-unresolved`, recorded in the audit log |
| booking example `run --env local` with the DSN but without `ANTHROPIC_API_KEY` | exit 2, names the variable; no run directory created |

## (b) Implemented against documentation, not exercised live

| Integration | What was verified instead | What remains |
|---|---|---|
| Anthropic Messages API, LLM claim extractor (`claims.source: llm`) | unit tests against an in-test server emulating the streaming Messages API, using the Go SDK pinned in `go.mod` | a call against the live API with a real key |
| Anthropic Messages API, booking agent (`examples/booking/agent`) | 59 Python tests, including tests against a local server that the pinned Python SDK talks to over HTTP | `TestBookingExampleLive` and the example runs in [deployment.md](deployment.md#3-running-the-booking-example), which need `ANTHROPIC_API_KEY` |
| OTLP export of Crucible's spans to a collector | exporter configuration tests | export to a running OpenTelemetry collector |
| OTLP ingest from an agent instrumented with the OpenTelemetry SDK | the receiver, tested with protobuf and JSON payloads built in the tests | an agent instrumented with a real OpenTelemetry SDK |
| Coordinator behind a TLS-terminating load balancer, PostgreSQL behind a transaction-mode pooler | none | both depend on infrastructure that was not available |
| Roles from `deploy/initdb/crucible-roles.psql` | `deploy/roles_test.go` applies the script to PostgreSQL and checks the privileges | the same script applied by the PostgreSQL container image on first start |

## (c) Not executed

| Definition | Status |
|---|---|
| `deploy/Dockerfile` (image build) | not built; `deploy/deploy_test.go` checks only that its commands, variables and ports match the CLI |
| `deploy/docker-compose.yml` | not started; parsed and checked by `deploy/deploy_test.go` |
| `deploy/k8s` (kustomization) | not applied to a cluster; parsed and checked by `deploy/deploy_test.go`; `kubectl kustomize deploy/k8s` (kubectl v1.37.4) renders 6 resources and `kubeconform -strict -kubernetes-version 1.37.0` reports all 6 schema-valid, which shows the manifests are well-formed, not that the pods start |
| `.github/workflows/ci.yml`, `.github/workflows/crucible-example.yml` | not run on GitHub Actions; the commands they invoke (`make lint`, `make tidy-check`, `make test-race`, `make py-lint`, `make py-test`) were run locally as above |
| Report goldens on other platforms | checked on darwin/arm64 only |

## Known limitations found in this pass

The pass found the following. Each was documented as behaviour and left unchanged.

- `statistics.compare.alpha` in the project file has no effect, because `fdr` must be
  above 0 there. For per-scenario testing without adjustment, use
  `crucible compare --fdr 0 --alpha A`
  ([configuration.md](configuration.md#4-project-crucibleyaml)).
- Redaction tags do not correlate across the workers of one distributed run, because
  each worker process redacts under its own run key.
- Variables that a subprocess target or plugin inherits through `inheritEnv` are
  passed through but are not added to the redactor, and the built-in patterns cover
  bearer tokens, AWS access key ids and PEM private keys only, so a provider API key
  passed that way is redacted only if a project or environment rule matches it. Pass
  credentials through secret references (`env: {NAME: "${env:NAME}"}`) instead.
- When the blob store fails while a trial is being recorded, the proxy journals a
  `proxy.blob` note and the trial continues; the affected bodies are missing from the
  recording.
- The `coordinator` and `worker` commands exit 130 after a signal-requested shutdown,
  even when the shutdown completed cleanly.
