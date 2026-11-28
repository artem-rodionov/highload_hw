-- Sink and counters for HW3 Kafka.
-- Idempotency is enforced by the primary key on event_id:
--   INSERT ... ON CONFLICT (event_id) DO NOTHING
-- insert_id is a monotonic insertion order used by verify to detect
-- out-of-order writes for the same user_id.

CREATE TABLE IF NOT EXISTS events_sink (
    event_id     UUID PRIMARY KEY,
    user_id      TEXT        NOT NULL,
    seq          BIGINT      NOT NULL,
    type         TEXT        NOT NULL,
    produced_at  TIMESTAMPTZ,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    consumer_id  TEXT        NOT NULL,
    topic        TEXT        NOT NULL,
    partition    INTEGER     NOT NULL,
    kafka_offset BIGINT      NOT NULL,
    insert_id    BIGSERIAL   NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS events_sink_user_seq_idx
    ON events_sink (user_id, seq);

CREATE INDEX IF NOT EXISTS events_sink_insert_id_idx
    ON events_sink (insert_id);

-- One row per consumer pod. A duplicate delivery increments duplicates.
CREATE TABLE IF NOT EXISTS consumer_stats (
    consumer_id TEXT PRIMARY KEY,
    duplicates  BIGINT      NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
