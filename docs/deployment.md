# Building, running and deploying

This document covers building Crucible, running it locally and in CI, operating the
coordinator and workers (including migrations), the container and Kubernetes
definitions, and observability. Configuration keys are in
[configuration.md](configuration.md). Which of these definitions have been executed,
and where, is recorded in [verification.md](verification.md).

## 1. Building

Requirements: Go 1.27 (`go.mod` pins the toolchain). The binary is pure Go and built
with `CGO_ENABLED=0`.

| Target | What it does |
|---|---|
| `make build` | `bin/crucible`, built with `-trimpath`; the version comes from `git describe` |
| `make test` | `go test ./...`, including the end-to-end suite (builds the binary and the scripted agents) |
| `make test-short` | `go test -short ./...` |
| `make test-race` | the same with the race detector (needs cgo, so a C toolchain) |
| `make lint` | gofmt check, `go vet`, staticcheck |
| `make tidy-check` | `go mod tidy -diff` |
| `make schema` | regenerate `schema/*.json` from the document types |
| `make py-sync`, `make py-test`, `make py-lint` | the Python SDK and the example agent, through `uv` with locked dependencies |
| `make check` | everything CI runs: lint, tidy-check, test, py-lint, py-test |

PostgreSQL-backed tests (the coordinator, leasing, migrations, and the distributed
end-to-end test) run when `CRUCIBLE_TEST_PG` names a server where the role may create
databases. They create and drop their own databases:

```sh
CRUCIBLE_TEST_PG='postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable' make test-race
```

Without the variable they are skipped with an explicit message. Report goldens are
regenerated with `go test ./internal/report -update`.

## 2. Local runs

A local run needs only the binary, the agent, and the systems the scenarios declare.
The usual layout puts a project file, scenarios and environments next to the agent:

```
crucible.yaml
scenarios/*.yaml
environments/local.yaml
environments/ci.yaml
```

```sh
crucible validate                       # structural and semantic checks, no side effects
crucible run --env local                # writes .crucible/runs/<run-id>/
crucible run --env local --seed 0x2a --trials 50 --label prompt-v7
crucible explain <run-id>/<scenario>/<index>
crucible replay  <run-id>/<scenario>/<index> --env local
crucible compare <baseline-run> <candidate-run>
```

The run directory is self-contained. Archive it as a CI artifact, copy it to another
machine, and `explain`, `replay`, `compare` and `runs show` still work there. Replay
needs the agent to be runnable but contacts no system of record. It runs the target
of the local environment named with `--env`; running the target recorded in the run
directory instead requires `--trust-recorded-target`.

Run directories are created readable by their owner only (directories `0700`, files
`0600`): they hold captured bodies, probe snapshots of business data and audit
records. Share one deliberately, by copying it or uploading it as a CI artifact.

`SIGINT` or `SIGTERM` cancels the run. Trials in progress are journaled as
`cancelled` and teardown still runs, bounded by its own timeout. Reports are written
from what was recorded, and the process exits 130.

There is no built-in retention for run directories or for coordinator data. Remove
old run directories, or archive them, according to your own policy.

## 3. Running the booking example

`examples/booking` contains a calendar service backed by PostgreSQL, a Claude-driven
booking agent (Python, `uv`), four scenarios (an uncertain create, a false success
after a server error, a concurrent booking under PCT, and a lost update under PCT),
and two environments (`local`, `ci`). The agent calls the Anthropic API for every
decision and has no offline mode.

```sh
# 1. Database and calendar service (defaults: 127.0.0.1:18250, database crucible_booking)
psql -h 127.0.0.1 -U postgres -c 'CREATE DATABASE crucible_booking'
go build -o bin/calendar ./examples/booking/calendar
CALENDAR_DATABASE_URL='postgres://postgres@127.0.0.1:5432/crucible_booking?sslmode=disable' bin/calendar &

# 2. Agent environment
make py-sync

# 3. Run, from examples/booking (the subprocess command is relative to it)
cd examples/booking
export CALENDAR_DATABASE_URL='postgres://postgres@127.0.0.1:5432/crucible_booking?sslmode=disable'
export ANTHROPIC_API_KEY=...            # see .env.example for the other variables
../../bin/crucible validate
BOOKING_AGENT_STRATEGY=naive ../../bin/crucible run --env local --label naive
BOOKING_AGENT_STRATEGY=safe  ../../bin/crucible run --env local --label safe
../../bin/crucible compare <naive-run-id> <safe-run-id>
```

The calendar service reads `CALENDAR_LISTEN`, `CALENDAR_DATABASE_URL`,
`CALENDAR_REQUIRE_IF_MATCH` (make PATCH without `If-Match` fail with 428),
`CALENDAR_ENABLE_RESET` (expose `POST /v1/test/reset`; leave it off outside local
test runs) and `CALENDAR_SHUTDOWN_GRACE`. It creates its own tables, and it serves
`/healthz` and `/readyz`.

Missing configuration is reported before anything is contacted. Without
`ANTHROPIC_API_KEY`, the run exits 2 and names the variable. Without
`CALENDAR_DATABASE_URL`, the guard refuses with exit 3 (rule `dsn-unresolved`) and
records the refusal in the audit log.

## 4. Distributed mode

### 4.1 Components

```mermaid
flowchart LR
    C1[crucible run --coordinator] -->|client token| CO[coordinator]
    W1[worker] -->|worker token| CO
    W2[worker] -->|worker token| CO
    CO --> PG[(PostgreSQL)]
    W1 --> T1[agent + declared systems]
    W2 --> T2[agent + declared systems]
```

- **PostgreSQL** holds all coordinator state. The coordinator is otherwise
  stateless, and several coordinator processes may share one database.
- **Coordinator** (`crucible coordinator`) serves the API on
  `CRUCIBLE_LISTEN_ADDR` (default `127.0.0.1:18200`): HTTPS with HTTP/2 when given a
  certificate, otherwise HTTP/1.1 and h2c.
- **Workers** (`crucible worker --capacity N`) need to reach the coordinator, the
  agent, and the systems the scenarios declare. They do not need the database. Secret
  references in environment files are resolved from the worker's own environment,
  so the credentials the agent and probes need must be present on every worker.
  Relative paths in `subprocess.command` and `dir` resolve against the worker's
  working directory. Each worker enforces its own policy over what submitted bundles
  may run and resolve (section 4.3).

### 4.2 Migrations

```sh
export CRUCIBLE_DATABASE_URL='postgres://crucible:...@db:5432/crucible?sslmode=require'
crucible migrate status
crucible migrate up
```

Migrations are embedded in the binary and applied in order, each in its own
transaction, under an advisory lock, so concurrent starts cannot race. Each applied
migration's checksum is recorded. The coordinator refuses to start when the schema
is behind (run `migrate up`, or start it with `--migrate`), when an applied migration
was edited, or when the database is newer than the binary. Upgrade the binary first,
then migrate.

### 4.3 Starting

```sh
# coordinator
export CRUCIBLE_DATABASE_URL=...  CRUCIBLE_COORDINATOR_TOKEN=...  CRUCIBLE_WORKER_TOKEN=...
crucible coordinator --listen 0.0.0.0:18200 --tls-cert /etc/crucible/tls/tls.crt \
  --tls-key /etc/crucible/tls/tls.key --lease-ttl 30s --max-attempts 3

# each worker
export CRUCIBLE_COORDINATOR_URL=https://coordinator:18200  CRUCIBLE_WORKER_TOKEN=...
export CRUCIBLE_TLS_CA_FILE=/etc/crucible/tls/ca.crt      # when the CA is private
crucible worker --capacity 4 --label zone=a --policy /etc/crucible/worker-policy.yaml

# a client
export CRUCIBLE_COORDINATOR_URL=https://coordinator:18200  CRUCIBLE_COORDINATOR_TOKEN=...
crucible run --env staging --label nightly        # waits, then writes reports locally
crucible runs list
```

Unless both tokens are set, the coordinator binds only a literal loopback address.
On a non-loopback address it also requires TLS, or `--insecure-h2c` to acknowledge
that the network path is trusted or encrypted below HTTP (the acknowledgement is
audited). Clients and workers refuse to send a token over `http://` to a non-loopback
host unless `CRUCIBLE_INSECURE_H2C=true`. The certificate is read at start, so restart
the coordinator after rotating it. A forward proxy configured through `HTTP_PROXY`
cannot carry h2c between a worker and an `http://` coordinator.

**Worker policy.** A worker executes what holders of the client token submit: the
commands a bundle names, the variables they inherit, and the secret references it
resolves. Without a policy the client token is therefore equivalent to shell access
on every worker. Each worker requires `--policy FILE` (`CRUCIBLE_WORKER_POLICY_FILE`)
or an explicit `--unrestricted`:

```yaml
commands: ["/opt/agents/*"]          # argv[0] of subprocess targets and plugins
inheritEnv: ["PATH", "HOME"]         # variables those processes may inherit
secrets:
  env: ["CALENDAR_*", "ANTHROPIC_API_KEY"]   # ${env:NAME} references
  files: ["/run/secrets/crucible"]           # ${file:PATH} references below these
denyHosts: ["*.prod.example.com"]    # refused for every upstream and database
```

Every list except `denyHosts` is an allow-list, and an empty list allows nothing of
its kind. A task outside the policy is refused before the guard runs, before any
secret is resolved and before anything is started, and the trial is recorded as an
`error`. `denyHosts` cannot be lifted by a bundle's `guardOverride`.
`deploy/worker-policy.yaml` is the policy the Compose and Kubernetes definitions
mount; as shipped it allows only http targets without secret references.

Coordinator flags:

- `--lease-ttl`: lease duration. Workers heartbeat every third of it, and the reaper
  runs every half.
- `--max-attempts`: leases a trial gets before it is failed or declared dead.
- `--window`: trials of a sequential scenario enqueued beyond the recorded prefix.

On `SIGINT` or `SIGTERM` the coordinator and the workers shut down and exit 130. A worker stops leasing, gives running trials
`--shutdown-grace` to finish and upload, and reports the remainder as retryable
failures. A worker killed outright loses its leases, which the reaper requeues after
they expire. A subprocess agent started by a killed worker can keep running until its
own deadline. Its proxy listeners died with the worker, so it cannot reach declared
upstreams through Crucible.

### 4.4 Sizing

Each worker executes up to `--capacity` trials concurrently. A trial is mostly the
agent's own work plus proxy and journal I/O. Per-target concurrency across all
workers is bounded by the environment's `limits.maxConcurrentTrials` for its
`concurrencyKey`. Use it for shared, rate-limited dependencies such as a model API or
a staging service. Blobs, including journals, are stored in PostgreSQL as `bytea`;
plan database storage for journal and body volume.

## 5. Container image

`deploy/Dockerfile` is a multi-stage build from the repository root:

```sh
docker build -f deploy/Dockerfile -t crucible:0.1.0 --build-arg VERSION=0.1.0 .
docker build -f deploy/Dockerfile --target calendar -t crucible-booking-calendar:0.1.0 .
```

The default target is `gcr.io/distroless/static-debian12:nonroot` with
`/usr/local/bin/crucible` as entrypoint. It runs as a non-root user and exposes 18200.
The `calendar` target packages the example calendar service. The image contains no
interpreter. A worker that must start a subprocess agent needing Python, Node or
similar requires an image that adds that runtime and the agent; the Dockerfile's
comments give a recipe (copy the static binary into an image that has the agent's
runtime). The provided image suits HTTP targets, plugins shipped as static binaries,
and coordinators.

## 6. Docker Compose

`deploy/docker-compose.yml` runs PostgreSQL, a one-shot `migrate` service, the
coordinator and two workers (`--capacity 2`). All containers are read-only with all
capabilities dropped and `no-new-privileges`. The coordinator (18200) is published on
loopback only.

```sh
cd deploy
cp .env.example .env      # replace every placeholder
docker compose up --build
```

Each service receives only the variables it uses. `deploy/initdb` creates two roles on
the first start of an empty volume: `crucible_owner`, which owns the schema and is used
only by `migrate`, and `crucible_app`, the coordinator's role, which reads and writes
rows but cannot change the schema, delete rows, truncate tables or disable the
trigger that keeps `audit_log` append-only. Workers have no database access.

Inside the compose network the coordinator binds `0.0.0.0` without TLS, acknowledged
with `CRUCIBLE_INSECURE_H2C`: the bridge network is private to the project and the
port is published on the host's loopback only. Serve TLS instead if that network is
not private. The workers mount `deploy/worker-policy.yaml` read-only.

The workers are distroless and drive http targets only. Every URL, DSN and
`${env:NAME}` reference in a submitted environment file must resolve inside the
worker container, where `127.0.0.1` is the worker itself. The booking example's
environments run a subprocess agent against a calendar on `127.0.0.1` and are meant
for local and CI runs, not for this stack.

## 7. Kubernetes

`deploy/k8s` is a kustomization of a namespace (`crucible`, Pod Security `restricted`),
a migration Job, a coordinator Deployment and Service, and a worker Deployment
(2 replicas, `--capacity 2`):

```sh
kubectl -n crucible create secret generic crucible-secrets \
  --from-literal=migrate-database-url=... \
  --from-literal=database-url=... \
  --from-literal=coordinator-token=... \
  --from-literal=worker-token=...
kubectl -n crucible create secret generic crucible-coordinator-tls \
  --type=kubernetes.io/tls \
  --from-file=tls.crt=... --from-file=tls.key=... --from-file=ca.crt=...
kubectl apply -k deploy/k8s
```

`migrate-database-url` connects as the schema owner and is used only by the migration
Job; `database-url` is the coordinator's row-level role. The coordinator serves TLS
from `crucible-coordinator-tls` (SANs `crucible-coordinator` and
`crucible-coordinator.crucible.svc`; cert-manager can issue it), with HTTPS probes.
Workers mount only `ca.crt` and reach the coordinator at
`https://crucible-coordinator:18200`. The worker policy is the
`crucible-worker-policy` ConfigMap. Restart the coordinator after the certificate
rotates.

All pods run as UID 65532 with a read-only root filesystem, no privilege
escalation, all capabilities dropped, the `RuntimeDefault` seccomp profile and no
service-account token. The coordinator has a readiness probe on `/readyz` and a
liveness probe on `/healthz`. Re-create the `crucible-migrate` Job whenever the image
version changes, before rolling out the coordinator. To pull from a registry, add an
`images` entry to `kustomization.yaml`. The manifests do not include PostgreSQL,
certificate issuance or a NetworkPolicy. Provide those to match your cluster.

## 8. CI

`.github/workflows/ci.yml` runs the Go and Python checks against a PostgreSQL service
container. `.github/workflows/crucible-example.yml` runs the booking example and
compares it with the last successful run on `main`, using the run directory uploaded
as an artifact (details in [integrations.md](integrations.md#9-github-actions)).

To gate pull requests with Crucible in your own repository:

1. Start the systems the scenarios need (service containers, or your staging
   environment declared as `staging`).
2. `crucible run --env ci --report json,junit,markdown --label "ci-$RUN_ID"`.
3. Upload the run directory as an artifact. Publish `report.xml` to your JUnit viewer
   and `report.md` as a PR comment or job summary.
4. Download the baseline run directory from the main branch and run
   `crucible compare baseline <run-dir>`, or pass it as `--baseline`.
5. Fail the job on the exit code: 1 (failure or regression), 2 (specification),
   3 (guard), 4 (infrastructure), 5 (inconclusive, unless you pass
   `--allow-inconclusive`).

## 9. Observability

| Signal | Where |
|---|---|
| Logs | stderr, `--log-format text|json`, `--log-level`. Run, scenario and trial lifecycle; coordinator leasing at debug level; worker lifecycle. Known credential values are scrubbed from printed errors. |
| Progress | `crucible run` prints one line per finished trial (verdict, duration, failure signature) and one per scenario decision. |
| Health | coordinator `GET /healthz` (process) and `GET /readyz` (database reachable, schema current). |
| Traces | a local `crucible run` exports run and trial spans over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Agent spans can be ingested into trial journals (`telemetry.ingest`). |
| Audit | every guard decision: `<run dir>/audit.jsonl` for local runs (`<run dir root>/audit.jsonl` for runs refused before they existed), and the append-only `audit_log` table for coordinator runs. Worker-side guard decisions are logged. |
| Run state | `crucible runs list`, `crucible runs show <run>`, `GET /v1/runs/{id}` on the coordinator. |
| Evidence | `crucible explain` renders a trial's journal; `crucible journal verify` checks its integrity. |

The coordinator exposes no metrics endpoint. Queue depth, lease churn and per-run
progress are available through the run endpoints and the `tasks` and `task_attempts`
tables.

## 10. Security checklist

- Declare every upstream and database with an honest designation. Add the hosts of
  your production systems to `guard.denyHosts` in the project file, so that a copied
  environment file cannot point at them.
- Keep proxies on loopback (`proxy.bind`) unless the agent runs on another host. Every
  non-loopback bind is audited.
- Give the coordinator both tokens, distinct and long. Rotate them by restarting the
  coordinator and workers with new values. Serve TLS whenever the tokens cross a
  network.
- Give every worker a policy that allows only the agents and secrets it serves. The
  client token grants everything the workers' policies allow.
- Replay a run directory from someone else with `--env` and your own environment
  file. Use `--trust-recorded-target` only after reading the commands and secret
  references the refusal lists.
- Supply credentials through `${env:...}` or `${file:...}` references and `*_FILE`
  variables. Never put them in YAML literals; they would not be treated as secrets.
- Add redaction rules for any domain-specific sensitive fields before journals leave
  the machine.
- Treat run directories and the coordinator database as sensitive. They hold redacted,
  but otherwise complete, request and response bodies. Local run directories are
  created owner-only.
