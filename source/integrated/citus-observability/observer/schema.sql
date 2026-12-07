CREATE SCHEMA IF NOT EXISTS observation;
CREATE TABLE IF NOT EXISTS observation.requests (
 observation_id uuid PRIMARY KEY, started_at timestamptz NOT NULL, finished_at timestamptz NOT NULL,
 duration_ms double precision NOT NULL CHECK(duration_ms >= 0), method text NOT NULL, route text NOT NULL,
 store_id integer, status integer NOT NULL, outcome text NOT NULL, error_code text, run_id text,
 kind text NOT NULL CHECK(kind IN ('request','probe')), raw jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS requests_time ON observation.requests(started_at);
CREATE TABLE IF NOT EXISTS observation.samples (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, observed_at timestamptz NOT NULL, target text NOT NULL,
 metric text NOT NULL, value double precision, unit text NOT NULL, status text NOT NULL,
 details jsonb NOT NULL DEFAULT '{}', cycle_id uuid NOT NULL
);
CREATE INDEX IF NOT EXISTS samples_time ON observation.samples(observed_at);
CREATE TABLE IF NOT EXISTS observation.events (
 event_id uuid PRIMARY KEY, occurred_at timestamptz NOT NULL, source text NOT NULL, event_type text NOT NULL,
 message text NOT NULL, operation_id text, metadata jsonb NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS events_time ON observation.events(occurred_at);
CREATE TABLE IF NOT EXISTS observation.intervals (
 id uuid PRIMARY KEY, name text NOT NULL, start_at timestamptz NOT NULL, end_at timestamptz NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), archive bytea, archive_sha256 text,
 CHECK(end_at > start_at)
);
CREATE TABLE IF NOT EXISTS observation.cursors (
 path text PRIMARY KEY, inode bigint NOT NULL, position bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now()
);

-- One current durable queue projection per accepted receipt, outside Citus.
CREATE TABLE IF NOT EXISTS observation.queue_requests (
 request_id uuid PRIMARY KEY, store_id integer NOT NULL, status text NOT NULL,
 accepted_at timestamptz NOT NULL, expires_at timestamptz NOT NULL,
 first_attempt_at timestamptz, decided_at timestamptz, resolved_at timestamptz,
 updated_at timestamptz NOT NULL, attempts integer NOT NULL, order_id uuid,
 reason_code text, last_observed_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS queue_requests_accepted ON observation.queue_requests(accepted_at);
CREATE INDEX IF NOT EXISTS queue_requests_resolved ON observation.queue_requests(resolved_at);
