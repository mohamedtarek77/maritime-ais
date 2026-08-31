-- A separate database for Airflow's own metadata (task history, DAG state,
-- users) so it never mixes with the project's actual vessel/anomaly data.
CREATE DATABASE airflow;

-- Raw-ish cleaned vessel positions (latest known state + history)
CREATE TABLE IF NOT EXISTS vessel_positions (
    id SERIAL PRIMARY KEY,
    mmsi VARCHAR(9) NOT NULL,
    vessel_name VARCHAR(100),
    zone VARCHAR(50),
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    speed_knots DOUBLE PRECISION,
    course_degrees DOUBLE PRECISION,
    nav_status VARCHAR(50),
    message_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_vessel_positions_mmsi_time
    ON vessel_positions (mmsi, message_timestamp DESC);

-- Detected anomalies (dark vessel events, sudden maneuvers)
CREATE TABLE IF NOT EXISTS anomalies (
    id SERIAL PRIMARY KEY,
    mmsi VARCHAR(9) NOT NULL,
    anomaly_type VARCHAR(50) NOT NULL,      -- e.g. 'AIS_GAP', 'SUDDEN_MANEUVER'
    severity VARCHAR(20) NOT NULL,          -- 'LOW', 'MEDIUM', 'HIGH'
    details JSONB,
    last_seen_at TIMESTAMPTZ,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_anomalies_mmsi
    ON anomalies (mmsi, detected_at DESC);
