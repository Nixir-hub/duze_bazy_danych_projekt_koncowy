from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession


def create_spark(app_name: str = "GIOS-Benchmark"):
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def read_canonical(spark: SparkSession, processed_dir: str | Path):
    processed_dir = Path(processed_dir)
    return spark.read.parquet(str(processed_dir / "year=*"))
