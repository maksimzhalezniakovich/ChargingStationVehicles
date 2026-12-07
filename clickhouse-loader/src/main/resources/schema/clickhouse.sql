-- Схема хранилища телеметрии.
-- Выполняется идемпотентно: docker init на чистом volume и clickhouse-loader при старте.

CREATE TABLE IF NOT EXISTS telemetry.raw_events
(
    event_id String,
    station_id LowCardinality(String),
    connector_id LowCardinality(String),
    event_ts DateTime64(3, 'UTC'),
    ingested_at Nullable(DateTime64(3, 'UTC')),
    schema_version UInt16,
    voltage_v Nullable(Float64),
    current_a Nullable(Float64),
    power_kw Nullable(Float64),
    temperature_c Nullable(Float64),
    energy_kwh Nullable(Float64),
    state LowCardinality(Nullable(String)),
    session_id Nullable(String),
    fast_charge_count Nullable(UInt32),
    error_code Nullable(String),
    payload_hash Nullable(String),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toDate(event_ts)
ORDER BY (station_id, event_ts, event_id)
TTL event_ts + INTERVAL 7 DAY DELETE
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS telemetry.agg_hourly
(
    station_id LowCardinality(String),
    connector_id LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    event_count UInt64,
    voltage_sum_v Float64,
    voltage_count UInt64,
    voltage_min_v Nullable(Float64),
    voltage_max_v Nullable(Float64),
    temperature_sum_c Float64,
    temperature_count UInt64,
    temperature_max_c Nullable(Float64),
    energy_kwh_sum Float64,
    fast_charge_count UInt64,
    session_ids Array(String),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (station_id, connector_id, window_start)
TTL window_start + INTERVAL 3 YEAR DELETE;

CREATE TABLE IF NOT EXISTS telemetry.agg_daily
(
    station_id LowCardinality(String),
    connector_id LowCardinality(String),
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    event_count UInt64,
    voltage_sum_v Float64,
    voltage_count UInt64,
    voltage_min_v Nullable(Float64),
    voltage_max_v Nullable(Float64),
    temperature_sum_c Float64,
    temperature_count UInt64,
    temperature_max_c Nullable(Float64),
    energy_kwh_sum Float64,
    fast_charge_count UInt64,
    session_ids Array(String),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (station_id, connector_id, window_start)
TTL window_start + INTERVAL 3 YEAR DELETE;

CREATE TABLE IF NOT EXISTS telemetry.agg_weekly
(
    station_id LowCardinality(String),
    connector_id LowCardinality(String),
    period_start DateTime64(3, 'UTC'),
    period_end DateTime64(3, 'UTC'),
    event_count UInt64,
    voltage_sum_v Float64,
    voltage_count UInt64,
    voltage_min_v Nullable(Float64),
    voltage_max_v Nullable(Float64),
    temperature_sum_c Float64,
    temperature_count UInt64,
    temperature_max_c Nullable(Float64),
    energy_kwh_sum Float64,
    fast_charge_count UInt64,
    session_ids Array(String),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(period_start)
ORDER BY (station_id, connector_id, period_start)
TTL period_start + INTERVAL 3 YEAR DELETE;

CREATE TABLE IF NOT EXISTS telemetry.agg_monthly
(
    station_id LowCardinality(String),
    connector_id LowCardinality(String),
    period_start DateTime64(3, 'UTC'),
    period_end DateTime64(3, 'UTC'),
    event_count UInt64,
    voltage_sum_v Float64,
    voltage_count UInt64,
    voltage_min_v Nullable(Float64),
    voltage_max_v Nullable(Float64),
    temperature_sum_c Float64,
    temperature_count UInt64,
    temperature_max_c Nullable(Float64),
    energy_kwh_sum Float64,
    fast_charge_count UInt64,
    session_ids Array(String),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(period_start)
ORDER BY (station_id, connector_id, period_start)
TTL period_start + INTERVAL 3 YEAR DELETE;

CREATE TABLE IF NOT EXISTS telemetry.ingest_audit
(
    loader LowCardinality(String),
    topic LowCardinality(String),
    partition Int32,
    last_offset UInt64,
    batch_rows UInt64,
    inserted_rows UInt64,
    status LowCardinality(String),
    error Nullable(String),
    recorded_at DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(recorded_at)
ORDER BY (topic, partition, recorded_at)
TTL recorded_at + INTERVAL 90 DAY DELETE;
