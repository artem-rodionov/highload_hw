CREATE DATABASE IF NOT EXISTS hw4;

CREATE TABLE IF NOT EXISTS hw4.events
(
    event_time DateTime,
    event_type LowCardinality(String),
    user_id UInt64,
    country LowCardinality(String),
    amount Decimal(12,2)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, user_id, event_time)