from pathlib import Path
import time

from pyspark.sql import SparkSession, functions as F, Window


ROOT = Path("/workspace") if Path("/workspace").exists() else Path(__file__).resolve().parent.parent
OUTPUT = ROOT / "results" / "tables"

spark = (
    SparkSession.builder
    .appName("GIOS-Benchmark")
    .master("spark://gios-spark-master:7077")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(str(ROOT / "data" / "processed" / "year=*/*.parquet"))
df = df.filter(F.col("value").isNotNull())

queries = {}

queries["q1_daily"] = (
    df.groupBy("station_id", "sensor_id", "pollutant_code", F.to_date("measurement_ts").alias("measurement_date"))
    .agg(F.avg("value").alias("average_value"), F.count("value").alias("observation_count"))
    .filter(F.col("observation_count") >= 18)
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
    query.count()
    for repetition in range(1, 6):
        started = time.perf_counter()
        result_rows = query.count()
        elapsed = time.perf_counter() - started
        rows.append({
            "engine": "Spark",
            "task": name,
            "cold_warm": "warm",
            "repetition": repetition,
            "seconds": elapsed,
            "result_rows": result_rows,
        })
        print(name, repetition, round(elapsed, 3), result_rows)

import pandas as pd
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
