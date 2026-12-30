from pathlib import Path
import time
import os
import sys

import pandas as pd
from pyspark.sql import SparkSession, functions as F, Window

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import load_config


ROOT = Path("/workspace") if Path("/workspace").exists() else Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"
CONFIG = load_config()
BENCHMARK = CONFIG["benchmark"]
REPETITIONS = int(BENCHMARK["repetitions"])
WARMUP_REPETITIONS = int(BENCHMARK["warmup_repetitions"])
MINIMUM_DAILY_OBSERVATIONS = int(
    CONFIG["quality"]["minimum_daily_observations"]
)

spark = (
    SparkSession.builder
    .appName(CONFIG["spark"]["app_name"])
    .master(os.getenv("SPARK_MASTER_URL", CONFIG["spark"]["master"]))
    .config(
        "spark.sql.shuffle.partitions",
        str(CONFIG["spark"]["shuffle_partitions"]),
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(str(ROOT / "data" / "processed" / "year=*/*.parquet"))
df = df.filter(F.col("value").isNotNull())

queries = {}

queries["q1_daily"] = (
    df.groupBy("station_id", "sensor_id", "pollutant_code", F.to_date("measurement_ts").alias("measurement_date"))
    .agg(F.avg("value").alias("average_value"), F.count("value").alias("observation_count"))
    .filter(F.col("observation_count") >= MINIMUM_DAILY_OBSERVATIONS)
)
queries["q1_monthly"] = (
    df.withColumn("measurement_month", F.trunc("measurement_ts", "month"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_month")
    .agg(F.avg("value").alias("average_value"), F.count("value").alias("observation_count"))
)
queries["q2_annual"] = (
    df.withColumn("measurement_year", F.year("measurement_ts"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_year")
    .agg(F.avg("value").alias("average_value"), F.count("value").alias("observation_count"))
)
queries["q3_seasonal"] = (
    df.withColumn("measurement_year", F.year("measurement_ts"))
    .withColumn("measurement_month", F.month("measurement_ts"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_year", "measurement_month")
    .agg(F.avg("value").alias("average_value"), F.count("value").alias("observation_count"))
)
daily = (
    df.groupBy("station_id", "sensor_id", "pollutant_code", F.to_date("measurement_ts").alias("measurement_date"))
    .agg(F.avg("value").alias("daily_average"))
)
window = (
    Window.partitionBy("station_id", "sensor_id", "pollutant_code")
    .orderBy(F.unix_timestamp("measurement_date"))
    .rangeBetween(-29 * 86400, 0)
)
queries["q4_moving_30d"] = (
    daily.withColumn("moving_average_30d", F.avg("daily_average").over(window))
)

rows = []
for name, query in queries.items():
    for repetition in range(1, WARMUP_REPETITIONS + REPETITIONS + 1):
        started = time.perf_counter()
        result_rows = query.count()
        elapsed = time.perf_counter() - started
        if repetition <= WARMUP_REPETITIONS:
            continue
        rows.append({
            "engine": "Spark",
            "task": name,
            "cold_warm": "single" if WARMUP_REPETITIONS == 0 else "warm",
            "repetition": repetition - WARMUP_REPETITIONS,
            "seconds": elapsed,
            "result_rows": result_rows,
        })
        print(name, repetition, round(elapsed, 3), result_rows)

benchmark = pd.DataFrame(rows)
benchmark.to_csv(OUTPUT / "spark_benchmark_repetitions.csv", index=False)
summary = benchmark.groupby(["engine", "task"], as_index=False).agg(
    median_seconds=("seconds", "median"),
    min_seconds=("seconds", "min"),
    max_seconds=("seconds", "max"),
    mean_seconds=("seconds", "mean"),
    result_rows=("result_rows", "first"),
)
summary.to_csv(OUTPUT / "spark_benchmark_summary.csv", index=False)

spark.stop()
