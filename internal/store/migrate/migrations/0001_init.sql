-- Crucible schema version 1: runs, distributed task leasing, results, blobs,
-- workers and the append-only audit log.
--
-- Conventions: identifiers are text (run ids, scenario names); time is
-- timestamptz and always taken from the database clock (now()) for lease
-- arithmetic, so worker clock skew cannot extend or shorten a lease.
-- uint64 seeds are stored as their two's-complement bigint.

CREATE TABLE runs (
    id                  text PRIMARY KEY,
    label               text NOT NULL DEFAULT '',
    seed                bigint NOT NULL,
    mode                text NOT NULL CHECK (mode IN ('live', 'replay')),
    replay_of           text,
    environment         text NOT NULL,
    environment_digest  text NOT NULL,
    bundle_digest       text NOT NULL,
    state               text NOT NULL CHECK (state IN ('pending', 'running', 'cancelling', 'cancelled', 'completed', 'failed')),
    version             text NOT NULL,
    distributed         boolean NOT NULL DEFAULT false,
    error               text,
    -- Full model.Run document; the columns above are projections for queries.
    run                 jsonb NOT NULL,
    created_at          timestamptz NOT NULL DEFAULT now(),
    started_at          timestamptz,
    finished_at         timestamptz
);

CREATE INDEX runs_created_idx ON runs (created_at DESC);
CREATE INDEX runs_label_idx ON runs (label, created_at DESC);

CREATE TABLE run_scenarios (
    run_id          text NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    scenario        text NOT NULL,
    spec_digest     text NOT NULL,
    planned_trials  integer NOT NULL CHECK (planned_trials > 0),
    state           text NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'decided', 'completed', 'cancelled')),
    -- Sequential stopping decision, once taken.
    decision        text CHECK (decision IN ('accept', 'reject', 'exhausted')),
    -- Lowest trial index not yet enqueued. Tasks are enqueued in windows so
    -- that a sequential decision does not leave a long tail of wasted trials.
    next_index      integer NOT NULL DEFAULT 0 CHECK (next_index >= 0),
    PRIMARY KEY (run_id, scenario)
);

-- Per-environment capacity shared by all workers. max_concurrent = 0 means
-- unlimited. Lease acquisition locks the row (FOR UPDATE) before counting
-- active leases, which serializes concurrent lessors per key.
CREATE TABLE target_limits (
    concurrency_key  text PRIMARY KEY,
    max_concurrent   integer NOT NULL CHECK (max_concurrent >= 0),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

-- Fencing tokens are globally monotonic: every lease grant takes a fresh
-- value, so a token identifies exactly one (task, attempt) and any later
-- lease of the same task carries a strictly larger token.
CREATE SEQUENCE fencing_token_seq AS bigint START WITH 1;

CREATE TABLE tasks (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id            text NOT NULL,
    scenario          text NOT NULL,
    trial_index       integer NOT NULL CHECK (trial_index >= 0),
    concurrency_key   text NOT NULL,
    state             text NOT NULL CHECK (state IN ('pending', 'leased', 'succeeded', 'failed', 'cancelled', 'dead')),
    priority          integer NOT NULL DEFAULT 0,
    attempt           integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts      integer NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    not_before        timestamptz NOT NULL DEFAULT now(),
    lease_owner       text,
    lease_expires_at  timestamptz,
    fencing_token     bigint,
    cancel_requested  boolean NOT NULL DEFAULT false,
    schedule_prefix   jsonb,
    last_error        text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    UNIQUE (run_id, scenario, trial_index),
    FOREIGN KEY (run_id, scenario) REFERENCES run_scenarios (run_id, scenario) ON DELETE CASCADE,
    CHECK (state <> 'leased' OR (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL AND fencing_token IS NOT NULL))
);

CREATE INDEX tasks_pending_idx ON tasks (priority DESC, created_at, id) WHERE state = 'pending';
CREATE INDEX tasks_lease_expiry_idx ON tasks (lease_expires_at) WHERE state = 'leased';
CREATE INDEX tasks_leased_key_idx ON tasks (concurrency_key) WHERE state = 'leased';
CREATE INDEX tasks_run_idx ON tasks (run_id, scenario, state);

CREATE TABLE task_attempts (
    task_id        bigint NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    attempt        integer NOT NULL CHECK (attempt > 0),
    fencing_token  bigint NOT NULL UNIQUE,
    worker_id      text NOT NULL,
    leased_at      timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    outcome        text NOT NULL DEFAULT 'running' CHECK (outcome IN ('running', 'succeeded', 'failed', 'lease_expired', 'cancelled', 'rejected_stale')),
    error          text,
    PRIMARY KEY (task_id, attempt)
);

-- Exactly one accepted result per trial. In distributed mode the insert
-- happens in the same transaction that verifies the fencing token against
-- tasks.fencing_token (row locked FOR UPDATE).
CREATE TABLE trial_results (
    run_id         text NOT NULL,
    scenario       text NOT NULL,
    trial_index    integer NOT NULL CHECK (trial_index >= 0),
    attempt        integer NOT NULL CHECK (attempt > 0),
    fencing_token  bigint,
    verdict        text NOT NULL CHECK (verdict IN ('pass', 'fail', 'error', 'diverged', 'cancelled')),
    journal_head   text NOT NULL,
    journal_blob   text NOT NULL,
    result         jsonb NOT NULL,
    worker_id      text,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, scenario, trial_index),
    FOREIGN KEY (run_id, scenario) REFERENCES run_scenarios (run_id, scenario) ON DELETE CASCADE
);

-- Content-addressed blobs (journals, bodies, snapshots, bundles). Put is
-- INSERT ... ON CONFLICT DO NOTHING, which makes uploads idempotent.
CREATE TABLE blobs (
    digest      text PRIMARY KEY CHECK (digest ~ '^sha256:[0-9a-f]{64}$'),
    size        bigint NOT NULL CHECK (size >= 0),
    content     bytea NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE workers (
    id             text PRIMARY KEY,
    hostname       text NOT NULL,
    version        text NOT NULL,
    capacity       integer NOT NULL CHECK (capacity > 0),
    labels         jsonb NOT NULL DEFAULT '{}'::jsonb,
    registered_at  timestamptz NOT NULL DEFAULT now(),
    last_seen_at   timestamptz NOT NULL DEFAULT now()
);

-- Append-only record of authorization-guard and operator decisions. It has
-- no foreign key so that it survives run deletion.
CREATE TABLE audit_log (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at           timestamptz NOT NULL DEFAULT now(),
    run_id       text,
    actor        text NOT NULL,
    action       text NOT NULL,
    decision     text NOT NULL CHECK (decision IN ('allow', 'refuse')),
    subject      text NOT NULL,
    environment  text,
    reason       text,
    detail       jsonb
);

CREATE INDEX audit_log_run_idx ON audit_log (run_id, at);

CREATE FUNCTION audit_log_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END
$$;

CREATE TRIGGER audit_log_immutable
    BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION audit_log_append_only();
