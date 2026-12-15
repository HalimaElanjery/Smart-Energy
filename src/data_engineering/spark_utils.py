"""Création centralisée de la SparkSession (avec Delta Lake) pour tout le projet."""
from pyspark.sql import SparkSession

SPARK_TEMP = r"D:\spark-temp"
IVY_DIR = r"D:\ivy-cache"
# Delta apporte ses propres hadoop-client (3.4.2), en conflit avec ceux de PySpark (3.5.0).
EXCLUDES = "org.apache.hadoop:hadoop-client-api,org.apache.hadoop:hadoop-client-runtime"


def get_spark(app_name: str, driver_memory: str = "6g", cores: int = 4,
              shuffle_partitions: int = 8, delta: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder
        .master(f"local[{cores}]")
        .appName(app_name)
        .config("spark.driver.memory", driver_memory)
        .config("spark.local.dir", SPARK_TEMP)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if delta:
        from delta import configure_spark_with_delta_pip
        builder = (
            builder
            .config("spark.jars.ivy", IVY_DIR)
            .config("spark.jars.excludes", EXCLUDES)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark



