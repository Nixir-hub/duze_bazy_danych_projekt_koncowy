-- Q4: 30-dniowa średnia krocząca z liczbą obserwacji
WITH daily AS (
    SELECT
        station_id,
        sensor_id,
        pollutant_code,
        DATE(measurement_ts) AS measurement_date,
        AVG(value) AS daily_average
    FROM fact_measurement
    WHERE value IS NOT NULL
      AND measurement_ts >= :start_ts
      AND measurement_ts < :end_ts
    GROUP BY station_id, sensor_id, pollutant_code, DATE(measurement_ts)
)
SELECT
    station_id,
    sensor_id,
    pollutant_code,
    measurement_date,
    AVG(daily_average) OVER (
        PARTITION BY station_id, sensor_id, pollutant_code
        ORDER BY measurement_date
        RANGE BETWEEN INTERVAL '29 days' PRECEDING AND CURRENT ROW
    ) AS moving_average_30d,
    COUNT(*) OVER (
        PARTITION BY station_id, sensor_id, pollutant_code
        ORDER BY measurement_date
        RANGE BETWEEN INTERVAL '29 days' PRECEDING AND CURRENT ROW
    ) AS measurement_days_in_window
FROM daily
ORDER BY station_id, sensor_id, pollutant_code, measurement_date;
