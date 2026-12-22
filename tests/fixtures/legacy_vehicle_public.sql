-- Idempotent initialization; the application holds a transaction advisory lock.
CREATE SEQUENCE IF NOT EXISTS vehicle_state_revision_seq AS BIGINT;

CREATE TABLE IF NOT EXISTS vehicle_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    event_key TEXT NOT NULL UNIQUE,
    vehicle_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('telemetry', 'status')),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    received_at_ms BIGINT NOT NULL CHECK (received_at_ms >= 0),
    telemetry_ts_ms BIGINT,
    retained BOOLEAN NOT NULL DEFAULT FALSE,
    CHECK ((kind = 'telemetry' AND telemetry_ts_ms IS NOT NULL)
        OR (kind = 'status' AND telemetry_ts_ms IS NULL))
);

CREATE INDEX IF NOT EXISTS vehicle_events_history_idx
    ON vehicle_events (vehicle_id, id DESC) WHERE kind = 'telemetry';
CREATE INDEX IF NOT EXISTS vehicle_events_timestamp_idx
    ON vehicle_events (vehicle_id, telemetry_ts_ms, id DESC)
    WHERE kind = 'telemetry';

CREATE TABLE IF NOT EXISTS vehicle_states (
    vehicle_id TEXT PRIMARY KEY,
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    state JSONB NOT NULL CHECK (jsonb_typeof(state) = 'object')
);

-- Each committed snapshot remains recoverable until Redis accepts it or a newer
-- revision. Redis is only a cache; an outage never rolls back telemetry history.
CREATE TABLE IF NOT EXISTS vehicle_cache_outbox (
    revision BIGINT PRIMARY KEY CHECK (revision > 0),
    vehicle_id TEXT NOT NULL REFERENCES vehicle_states(vehicle_id),
    state JSONB NOT NULL CHECK (jsonb_typeof(state) = 'object')
);

-- Unbound or ambiguous topic IDs retain their latest pending business status.
-- The business schema itself is managed by AVR migrations, never by Python.
CREATE TABLE IF NOT EXISTS vehicle_business_outbox (
    vehicle_id TEXT PRIMARY KEY REFERENCES vehicle_states(vehicle_id),
    event JSONB NOT NULL CHECK (jsonb_typeof(event) = 'object'),
    state JSONB NOT NULL CHECK (jsonb_typeof(state) = 'object'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS vehicle_business_outbox_retry_idx
    ON vehicle_business_outbox (updated_at, vehicle_id);
