-- db/init.sql

-- Enable TimescaleDB extension if not already enabled (should be pre-installed in the image)
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Core telemetry logs table (high-frequency streaming data)
CREATE TABLE IF NOT EXISTS telemetry_logs (
    time           TIMESTAMPTZ NOT NULL,
    session_time   NUMERIC,
    lap_number     INT,
    lap_time       NUMERIC,
    fuel_level     NUMERIC,
    steering_angle NUMERIC,
    throttle       NUMERIC,
    brake          NUMERIC,
    temp_lf        NUMERIC,
    temp_rf        NUMERIC,
    temp_lr        NUMERIC,
    temp_rr        NUMERIC,
    lap_dist_pct   NUMERIC
);

-- Convert to TimescaleDB Hypertable for automatic time-based partitioning
-- This will partition the table by the 'time' column
SELECT create_hypertable('telemetry_logs', 'time', if_not_exists => TRUE);

-- Composite index to accelerate per-lap analytical queries
CREATE INDEX IF NOT EXISTS ix_telemetry_lap_analysis ON telemetry_logs (lap_number, time DESC);

-- Reference laps table for external CSV telemetry imports
CREATE TABLE IF NOT EXISTS reference_laps (
    reference_id   TEXT NOT NULL,          -- Unique identifier ("quali_best_spa", "pro_driver_monza")
    lap_dist_pct   NUMERIC NOT NULL,       -- Normalised lap distance (0.0 – 1.0)
    speed          NUMERIC,
    throttle       NUMERIC,
    brake          NUMERIC,
    steering_angle NUMERIC,
    fuel_level     NUMERIC,
    temp_lf        NUMERIC,
    temp_rf        NUMERIC,
    temp_lr        NUMERIC,
    temp_rr        NUMERIC,
    PRIMARY KEY (reference_id, lap_dist_pct)
);

-- Index for fast reference lap lookups
CREATE INDEX IF NOT EXISTS ix_reference_lap_id ON reference_laps (reference_id);
