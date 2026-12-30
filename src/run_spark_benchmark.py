from __future__ import annotations

from pathlib import Path
import csv
import os
import sys
import time
from statistics import mean, median
from pyspark.sql import SparkSession, functions as F, Window

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
from src.config import load_config

ROOT = Path("/workspace") if Path("/workspace").exists() else PROJECT_ROOT
OUTPUT = ROOT / "results" / "tables"
MATERIALIZED = ROOT / "results" / "benchmark_materialized" / "spark"
OUTPUT.mkdir(parents=True, exist_ok=True)
MATERIALIZED.mkdir(parents=True, exist_ok=True)
CONFIG = load_config()
BENCHMARK = CONFIG["benchmark"]
REPETITIONS = int(BENCHMARK["repetitions"])
WARMUP_REPETITIONS = int(BENCHMARK["warmup_repetitions"])
MINIMUM_DAILY_OBSERVATIONS = int(CONFIG["quality"]["minimum_daily_observations"])

spark = (
    SparkSession.builder
    .appName(CONFIG["spark"]["app_name"] + "-RepeatedBenchmark")
    .master(os.getenv("SPARK_MASTER_URL", CONFIG["spark"]["master"]))
    .config("spark.sql.shuffle.partitions", str(CONFIG["spark"]["shuffle_partitions"]))
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
df = spark.read.parquet(str(ROOT / "data" / "processed" / "year=*/*.parquet"))
df = df.filter(F.col("value").isNotNull())
queries = {}
queries["q1_daily"] = (
    df.groupBy("station_id", "sensor_id", "pollutant_code", F.to_date("measurement_ts").alias("measurement_date"))
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
        F.min("measurement_ts").alias("range_start"),
        F.max("measurement_ts").alias("range_end"),
    )
    .filter(F.col("observation_count") >= MINIMUM_DAILY_OBSERVATIONS)
)
queries["q1_monthly"] = (
    df.withColumn("measurement_month", F.trunc("measurement_ts", "month"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_month")
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
        F.countDistinct(F.to_date("measurement_ts")).alias("measurement_days"),
    )
)
queries["q2_annual"] = (
    df.withColumn("measurement_year", F.year("measurement_ts"))
    .groupBy("station_id", "sensor_id", "pollutant_code", "measurement_year")
    .agg(
        F.avg("value").alias("average_value"),
        F.count("value").alias("observation_count"),
        F.countDistinct(F.to_date("measurement_ts")).alias("measurement_days"),
    )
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
window = Window.partitionBy("station_id", "sensor_id", "pollutant_code").orderBy(F.unix_timestamp("measurement_date")).rangeBetween(-29 * 86400, 0)
queries["q4_moving_30d"] = (
    daily.withColumn("moving_average_30d", F.avg("daily_average").over(window))
    .withColumn("measurement_days_in_window", F.count("*").over(window))
    .drop("daily_average")
)

rows = []
for name, query in queries.items():
    output_path = MATERIALIZED / name
    for repetition in range(1, WARMUP_REPETITIONS + REPETITIONS + 1):
        started = time.perf_counter()
        query.write.mode("overwrite").option("header", "true").csv(str(output_path))
        elapsed = time.perf_counter() - started
        output_bytes = sum(p.stat().st_size for p in output_path.glob("part-*.csv"))
        if repetition <= WARMUP_REPETITIONS:
            print(name, "warmup", round(elapsed, 3), output_bytes)
            continue
        rows.append({
            "engine": "Spark",
            "task": name,
            "repetition": repetition - WARMUP_REPETITIONS,
            "seconds": elapsed,
            "output_bytes": output_bytes,
            "scope": "read_parquet_compute_and_write_csv",
        })
        print(name, repetition - WARMUP_REPETITIONS, round(elapsed, 3), output_bytes)

repetitions_path = OUTPUT / "spark_benchmark_repetitions.csv"
with repetitions_path.open("w", newline="", encoding="utf-8") as handle:
    writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
summary = []
for task in queries:
    task_rows = [row for row in rows if row["task"] == task]
    times = [row["seconds"] for row in task_rows]
    summary.append({
        "engine": "Spark",
        "task": task,
        "median_seconds": median(times),
        "min_seconds": min(times),
        "max_seconds": max(times),
        "mean_seconds": mean(times),
        "output_bytes": task_rows[0]["output_bytes"],
    })
summary_path = OUTPUT / "spark_benchmark_summary.csv"
with summary_path.open("w", newline="", encoding="utf-8") as handle:
    writer = csv.DictWriter(handle, fieldnames=list(summary[0]))
    writer.writeheader()
    writer.writerows(summary)
spark.stop()
print("Saved Spark repetition and summary tables")
