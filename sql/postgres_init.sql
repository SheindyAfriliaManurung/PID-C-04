CREATE TABLE IF NOT EXISTS dim_location (
    location_id VARCHAR(40) PRIMARY KEY,
    location_type VARCHAR(40) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_id VARCHAR(40) PRIMARY KEY,
    device_type VARCHAR(40) NOT NULL,
    location_id VARCHAR(40) NOT NULL REFERENCES dim_location(location_id)
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key BIGINT PRIMARY KEY,
    full_date DATE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    hour INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_alert_type (
    alert_type VARCHAR(40) PRIMARY KEY,
    description TEXT NOT NULL
);

INSERT INTO dim_alert_type (alert_type, description)
VALUES
    ('cold_chain_excursion', 'Cold-chain Warning or Critical alert'),
    ('cold_chain_recovery', 'Observed Recovery from a cold-chain Excursion')
ON CONFLICT (alert_type) DO NOTHING;

CREATE TABLE IF NOT EXISTS fact_reading_hourly (
    device_id VARCHAR(40) NOT NULL REFERENCES dim_device(device_id),
    location_id VARCHAR(40) NOT NULL REFERENCES dim_location(location_id),
    time_key BIGINT NOT NULL REFERENCES dim_time(time_key),
    hour_start TIMESTAMPTZ NOT NULL,
    reading_count INTEGER NOT NULL,
    avg_temp_c DOUBLE PRECISION,
    min_temp_c DOUBLE PRECISION,
    max_temp_c DOUBLE PRECISION,
    avg_humidity_pct DOUBLE PRECISION,
    avg_load_pct DOUBLE PRECISION,
    avg_battery_pct DOUBLE PRECISION,
    ups_on_battery_reading_count INTEGER NOT NULL DEFAULT 0,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, hour_start)
);

CREATE TABLE IF NOT EXISTS fact_alert (
    alert_event_id VARCHAR(80) PRIMARY KEY,
    episode_id VARCHAR(80) NOT NULL,
    device_id VARCHAR(40) NOT NULL REFERENCES dim_device(device_id),
    location_id VARCHAR(40) NOT NULL REFERENCES dim_location(location_id),
    time_key BIGINT NOT NULL REFERENCES dim_time(time_key),
    alert_type VARCHAR(40) NOT NULL REFERENCES dim_alert_type(alert_type),
    severity VARCHAR(20) NOT NULL,
    active BOOLEAN NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    duration_seconds DOUBLE PRECISION NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    source_event_id VARCHAR(80) NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fact_alert_event_time
    ON fact_alert (event_time DESC);

CREATE TABLE IF NOT EXISTS fact_cold_chain_daily (
    device_id VARCHAR(40) NOT NULL REFERENCES dim_device(device_id),
    location_id VARCHAR(40) NOT NULL REFERENCES dim_location(location_id),
    report_date DATE NOT NULL,
    reading_count INTEGER NOT NULL,
    observed_seconds BIGINT NOT NULL DEFAULT 0,
    compliant_seconds BIGINT NOT NULL DEFAULT 0,
    compliance_pct DOUBLE PRECISION,
    excursion_count INTEGER NOT NULL,
    estimated_excursion_minutes INTEGER NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (device_id, report_date)
);

CREATE TABLE IF NOT EXISTS fact_quality_report (
    report_id BIGSERIAL PRIMARY KEY,
    fault_type VARCHAR(40) NOT NULL,
    injected_count BIGINT NOT NULL,
    caught_count BIGINT NOT NULL,
    total_raw_deliveries BIGINT NOT NULL,
    reported_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
