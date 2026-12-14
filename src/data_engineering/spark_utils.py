"""Création centralisée de la SparkSession pour tout le projet."""
from pyspark.sql import SparkSession

SPARK_TEMP = r"D:\spark-temp"


def get_spark(app_name: str, driver_memory: str = "6g", cores: int = 4,
              shuffle_partitions: int = 8) -> SparkSession:
    spark = (
        SparkSession.builder
        .master(f"local[{cores}]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.local.dir", SPARK_TEMP)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
