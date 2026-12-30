import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import load_config

CONFIG = load_config()
ROOT = Path("/workspace") if Path("/workspace").exists() else PROJECT_ROOT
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

df = spark.read.parquet(str(ROOT / "data" / "processed" / "year=*/*.parquet"))
print("SPARK_ROWS", df.count())
print("SPARK_PARTITIONS", df.rdd.getNumPartitions())
spark.stop()
