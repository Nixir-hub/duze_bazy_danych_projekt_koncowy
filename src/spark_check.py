from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("GIOS-Parquet-Check")
    .master("spark://gios-spark-master:7077")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

df = spark.read.parquet("/workspace/data/processed/year=*/*.parquet")
print("SPARK_ROWS", df.count())
print("SPARK_PARTITIONS", df.rdd.getNumPartitions())
spark.stop()
