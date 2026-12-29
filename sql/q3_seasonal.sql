-- Q3: profil miesięczny i heatmapa rok x miesiąc
SELECT
    station_id,
    sensor_id,
    pollutant_code,
    EXTRACT(YEAR FROM measurement_ts)::INTEGER AS measurement_year,
    EXTRACT(MONTH FROM measurement_ts)::INTEGER AS measurement_month,
    AVG(value) AS average_value,
    COUNT(value) AS observation_count
FROM fact_measurement
WHERE value IS NOT NULL
  AND measurement_ts >= :start_ts
  AND measurement_ts < :end_ts
GROUP BY station_id, sensor_id, pollutant_code,
         EXTRACT(YEAR FROM measurement_ts),
         EXTRACT(MONTH FROM measurement_ts)
ORDER BY station_id, sensor_id, pollutant_code, measurement_year, measurement_month;
