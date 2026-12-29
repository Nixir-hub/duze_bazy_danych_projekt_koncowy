CREATE TABLE IF NOT EXISTS dim_station_sensor (
    station_id TEXT,
    sensor_id TEXT,
    station_name TEXT,
    location_name TEXT,
    voivodeship TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    measurement_type TEXT,
    active_from TIMESTAMP,
    active_to TIMESTAMP,
    source_file TEXT,
    PRIMARY KEY (station_id, sensor_id)
);

CREATE TABLE IF NOT EXISTS fact_measurement (
    station_id TEXT NOT NULL,
    sensor_id TEXT NOT NULL,
    pollutant_code TEXT NOT NULL,
    measurement_time_raw TEXT,
    measurement_ts TIMESTAMP NOT NULL,
    value DOUBLE PRECISION,
    unit TEXT,
    source_year INTEGER NOT NULL,
    source_file TEXT NOT NULL,
    quality_flag TEXT,
    PRIMARY KEY (station_id, sensor_id, pollutant_code, measurement_ts)
);

CREATE INDEX IF NOT EXISTS fact_measurement_btree
    ON fact_measurement (station_id, pollutant_code, measurement_ts);
