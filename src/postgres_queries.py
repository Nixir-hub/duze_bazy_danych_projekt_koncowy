from src.config import load_config

MINIMUM_DAILY_OBSERVATIONS = int(
    load_config()["quality"]["minimum_daily_observations"]
)

QUERIES = {
    "q1_daily": f"""
        WITH daily AS (
            SELECT station_id, sensor_id, pollutant_code,
                   CAST(measurement_ts AS date) AS measurement_date,
                   AVG(value) AS average_value,
                   COUNT(value) AS observation_count,
                   MIN(measurement_ts) AS range_start,
                   MAX(measurement_ts) AS range_end
            FROM fact_measurement
            WHERE value IS NOT NULL
            GROUP BY station_id, sensor_id, pollutant_code, CAST(measurement_ts AS date)
        )
        SELECT station_id, sensor_id, pollutant_code, measurement_date,
               average_value, observation_count, range_start, range_end
        FROM daily
        WHERE observation_count >= {MINIMUM_DAILY_OBSERVATIONS}
        ORDER BY station_id, sensor_id, pollutant_code, measurement_date
    """,
    "q1_monthly": """
        WITH monthly AS (
            SELECT station_id, sensor_id, pollutant_code,
                   DATE_TRUNC('month', measurement_ts) AS measurement_month,
                   AVG(value) AS average_value,
                   COUNT(value) AS observation_count,
                   COUNT(DISTINCT CAST(measurement_ts AS date)) AS measurement_days
            FROM fact_measurement
            WHERE value IS NOT NULL
            GROUP BY station_id, sensor_id, pollutant_code, DATE_TRUNC('month', measurement_ts)
        )
        SELECT * FROM monthly
        ORDER BY station_id, sensor_id, pollutant_code, measurement_month
    """,
    "q2_annual": """
        SELECT station_id, sensor_id, pollutant_code,
               EXTRACT(YEAR FROM measurement_ts)::INTEGER AS measurement_year,
               AVG(value) AS average_value,
               COUNT(value) AS observation_count,
               COUNT(DISTINCT CAST(measurement_ts AS date)) AS measurement_days
        FROM fact_measurement
        WHERE value IS NOT NULL
        GROUP BY station_id, sensor_id, pollutant_code, EXTRACT(YEAR FROM measurement_ts)
        ORDER BY station_id, sensor_id, pollutant_code, measurement_year
    """,
    "q3_seasonal": """
        SELECT station_id, sensor_id, pollutant_code,
               EXTRACT(YEAR FROM measurement_ts)::INTEGER AS measurement_year,
               EXTRACT(MONTH FROM measurement_ts)::INTEGER AS measurement_month,
               AVG(value) AS average_value,
               COUNT(value) AS observation_count
        FROM fact_measurement
        WHERE value IS NOT NULL
        GROUP BY station_id, sensor_id, pollutant_code,
                 EXTRACT(YEAR FROM measurement_ts), EXTRACT(MONTH FROM measurement_ts)
        ORDER BY station_id, sensor_id, pollutant_code, measurement_year, measurement_month
    """,
    "q4_moving_30d": """
        WITH daily AS (
            SELECT station_id, sensor_id, pollutant_code,
                   CAST(measurement_ts AS date) AS measurement_date,
                   AVG(value) AS daily_average
            FROM fact_measurement
            WHERE value IS NOT NULL
            GROUP BY station_id, sensor_id, pollutant_code, CAST(measurement_ts AS date)
        )
        SELECT station_id, sensor_id, pollutant_code, measurement_date,
               AVG(daily_average) OVER (
                   PARTITION BY station_id, sensor_id, pollutant_code
                   ORDER BY CAST(measurement_date AS timestamp)
                   RANGE BETWEEN INTERVAL '29 days' PRECEDING AND CURRENT ROW
               ) AS moving_average_30d,
               COUNT(*) OVER (
                   PARTITION BY station_id, sensor_id, pollutant_code
                   ORDER BY CAST(measurement_date AS timestamp)
                   RANGE BETWEEN INTERVAL '29 days' PRECEDING AND CURRENT ROW
               ) AS measurement_days_in_window
        FROM daily
        ORDER BY station_id, sensor_id, pollutant_code, measurement_date
    """,
}


