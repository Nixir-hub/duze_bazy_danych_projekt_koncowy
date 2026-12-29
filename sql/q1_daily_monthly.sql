-- Q1: dobowa i miesięczna agregacja
-- Parametr minimum_observations zostaje ustalony po analizie rozdzielczości.
WITH daily AS (
    SELECT
        station_id,
        sensor_id,
        pollutant_code,
        DATE(measurement_ts) AS measurement_date,
        AVG(value) AS average_value,
        COUNT(value) AS observation_count,
        MIN(measurement_ts) AS range_start,
        MAX(measurement_ts) AS range_end
    FROM fact_measurement
    WHERE value IS NOT NULL
      AND measurement_ts >= :start_ts
      AND measurement_ts < :end_ts
    GROUP BY station_id, sensor_id, pollutant_code, DATE(measurement_ts)
), qualified AS (
    SELECT *
    FROM daily
    WHERE observation_count >= :minimum_daily_observations
)
SELECT
    station_id,
    sensor_id,
    pollutant_code,
    measurement_date,
    average_value,
    observation_count,
    range_start,
    range_end,
    EXTRACT(YEAR FROM measurement_date)::INTEGER AS measurement_year,
    EXTRACT(MONTH FROM measurement_date)::INTEGER AS measurement_month
FROM qualified
ORDER BY station_id, sensor_id, pollutant_code, measurement_date;
