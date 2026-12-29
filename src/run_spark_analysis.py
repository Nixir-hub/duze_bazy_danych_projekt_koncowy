from __future__ import annotations

import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, Window


spark = (
    SparkSession.builder
    .appName("GIOS-Q1-Q4")
    .master("spark://gios-spark-master:7077")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

ROOT = Path("/workspace") if Path("/workspace").exists() else Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"
OUTPUT.mkdir(parents=True, exist_ok=True)

df = spark.read.parquet(str(ROOT / "data" / "processed" / "year=*/*.parquet"))
df = df.filter(F.col("value").isNotNull())

timings = []

def run_task(name, result):
    started = time.perf_counter()
    path = OUTPUT / f"spark_{name}"
    result.write.mode("overwrite").option("header", "true").csv(str(path))
    elapsed = time.perf_counter() - started
    count = result.count()
    timing = {"engine": "Spark", "task": name, "rows": count, "seconds": elapsed}
    timings.append(timing)
    print(name, count, round(elapsed, 3), path)


date_col = F.to_date("measurement_ts").alias("measurement_date")

q1_daily = (
    df.groupBy("station_id", "sensor_id", "pollutant_code", date_col)
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
        F.min("measurement_ts").alias("range_start"),
        F.max("measurement_ts").alias("range_end"),
    )
    .filter(F.col("observation_count") >= 18)
)
run_task("q1_daily", q1_daily)

q1_monthly = (
    df.withColumn("measurement_month", F.trunc("measurement_ts", "month"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_month")
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
        F.countDistinct(F.to_date("measurement_ts")).alias("measurement_days"),
    )
)
run_task("q1_monthly", q1_monthly)

q2_annual = (
    df.withColumn("measurement_year", F.year("measurement_ts"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_year")
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
        F.countDistinct(F.to_date("measurement_ts")).alias("measurement_days"),
    )
)
run_task("q2_annual", q2_annual)

q3_seasonal = (
    df.withColumn("measurement_year", F.year("measurement_ts"))
    .withColumn("measurement_month", F.month("measurement_ts"))
    .groupBy(
        "station_id",
        "sensor_id",
        "pollutant_code",
        "measurement_year",
        "measurement_month",
    )
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
    )
)
run_task("q3_seasonal", q3_seasonal)

daily = (
    df.groupBy("station_id", "sensor_id", "pollutant_code", F.to_date("measurement_ts").alias("measurement_date"))
    .agg(F.avg("value").alias("daily_average"))
)
window = (
    Window.partitionBy("station_id", "sensor_id", "pollutant_code")
    .orderBy(F.unix_timestamp("measurement_date"))
    .rangeBetween(-29 * 86400, 0)
)
q4_moving = (
    daily.withColumn("moving_average_30d", F.avg("daily_average").over(window))
    .withColumn("measurement_days_in_window", F.count("*").over(window))
)
run_task("q4_moving_30d", q4_moving)

timing_path = OUTPUT / "spark_q_timings.csv"
timing_df = spark.createDataFrame(timings)
timing_df.write.mode("overwrite").option("header", "true").csv(str(timing_path))

spark.stop()
