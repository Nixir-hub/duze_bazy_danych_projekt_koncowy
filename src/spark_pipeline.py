from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

from src.config import load_config


def create_spark(app_name: str = "GIOS-Benchmark"):
    config = load_config()
    return (
        SparkSession.builder
        .appName(app_name or config["spark"]["app_name"])
        .master(os.getenv("SPARK_MASTER_URL", config["spark"]["master"]))
        .config(
            "spark.sql.shuffle.partitions",
            str(config["spark"]["shuffle_partitions"]),
        )
        .getOrCreate()
    )


def read_canonical(spark: SparkSession, processed_dir: str | Path):
    processed_dir = Path(processed_dir)
    return spark.read.parquet(str(processed_dir / "year=*"))
