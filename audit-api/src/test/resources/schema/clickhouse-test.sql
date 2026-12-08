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
ORDER BY (station_id, connector_id, window_start);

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
ORDER BY (station_id, connector_id, window_start);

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
ORDER BY (station_id, connector_id, period_start);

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
ORDER BY (station_id, connector_id, period_start);
