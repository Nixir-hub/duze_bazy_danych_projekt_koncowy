-- Q2: roczna agregacja dla stacji i zanieczyszczenia
SELECT
    station_id,
    sensor_id,
    pollutant_code,
    EXTRACT(YEAR FROM measurement_ts)::INTEGER AS measurement_year,
    AVG(value) AS average_value,
    COUNT(value) AS observation_count,
    COUNT(DISTINCT DATE(measurement_ts)) AS measurement_days
FROM fact_measurement
WHERE value IS NOT NULL
  AND measurement_ts >= :start_ts
  AND measurement_ts < :end_ts
GROUP BY station_id, sensor_id, pollutant_code, EXTRACT(YEAR FROM measurement_ts)
ORDER BY station_id, sensor_id, pollutant_code, measurement_year;
