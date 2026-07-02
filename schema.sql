-- TimescaleDB schema for enviro-ingest
-- This file is mounted into the TimescaleDB container at
-- /docker-entrypoint-initdb.d/ so it runs on first startup.

CREATE TABLE IF NOT EXISTS sensor_readings (
    time        TIMESTAMPTZ       NOT NULL,
    sensor_id   TEXT              NOT NULL,
    metric      TEXT              NOT NULL,
    value       DOUBLE PRECISION  NOT NULL,
    tags        JSONB
);

-- Convert to hypertable with 7-day chunks.
SELECT create_hypertable('sensor_readings', 'time',
    chunk_time_interval => INTERVAL '7 days',
    if_not_exists       => TRUE
);

-- Index for per-sensor per-metric time-range queries.
CREATE INDEX IF NOT EXISTS idx_sensor_metric_time
    ON sensor_readings (sensor_id, metric, time DESC);

-- Enable native compression.
ALTER TABLE sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'sensor_id, metric',
    timescaledb.compress_orderby = 'time DESC'
);

-- Compress chunks older than 30 days.
SELECT add_compression_policy('sensor_readings', INTERVAL '30 days',
    if_not_exists => TRUE
);
