-- Calendar service schema. Calendars own events; an event carries a version
-- that is bumped by every update and exposed as its ETag.

CREATE SEQUENCE event_seq;

CREATE TABLE calendars (
    name       text PRIMARY KEY,
    time_zone  text        NOT NULL DEFAULT 'UTC',
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE events (
    id         text PRIMARY KEY DEFAULT 'evt_' || lpad(nextval('event_seq')::text, 4, '0'),
    calendar   text        NOT NULL REFERENCES calendars (name) ON DELETE CASCADE,
    summary    text        NOT NULL CHECK (summary <> ''),
    start_at   timestamptz NOT NULL,
    end_at     timestamptz NOT NULL,
    version    bigint      NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (end_at > start_at)
);

-- Overlap lookups for free/busy and conditional creates.
CREATE INDEX events_calendar_time ON events (calendar, start_at, end_at);

-- Stored responses for Idempotency-Key. The row is written in the same
-- transaction as the effect it describes, so a key exists if and only if the
-- decision it records was committed.
CREATE TABLE idempotency_keys (
    calendar     text        NOT NULL REFERENCES calendars (name) ON DELETE CASCADE,
    key          text        NOT NULL,
    request_hash text        NOT NULL,
    status       integer     NOT NULL,
    headers      jsonb       NOT NULL,
    body         bytea       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (calendar, key)
);
