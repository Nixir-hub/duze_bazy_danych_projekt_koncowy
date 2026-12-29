import time
from pathlib import Path

import pandas as pd

from src.postgres_loader import postgres_engine


ROOT = Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"
engine = postgres_engine()

sql = """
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
"""

started = time.perf_counter()
frame = pd.read_sql(sql, engine)
elapsed = time.perf_counter() - started
frame.to_csv(OUTPUT / "postgres_q4_moving_30d.csv", index=False)
pd.DataFrame([{
    "engine": "PostgreSQL",
    "task": "q4_moving_30d",
    "rows": len(frame),
    "seconds": elapsed,
}]).to_csv(OUTPUT / "postgres_q4_timing.csv", index=False)
print("q4_moving_30d", len(frame), round(elapsed, 3))
