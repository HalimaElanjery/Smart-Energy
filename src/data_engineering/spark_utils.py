"""Création centralisée de la SparkSession (avec Delta Lake) pour tout le projet."""
from pathlib import Path

from pyspark.sql import SparkSession

SPARK_TEMP = r"D:\spark-temp"
IVY_DIR = r"D:\ivy-cache"
# Delta apporte ses propres hadoop-client (3.4.2), en conflit avec ceux de PySpark (3.5.0).
EXCLUDES = "org.apache.hadoop:hadoop-client-api,org.apache.hadoop:hadoop-client-runtime"

# JARs Delta/Kafka strictement non dupliques avec PySpark 4.2 (evite FileDownloadChannel sous Windows).
LOCAL_DELTA_PREFIXES = (
    "io.delta_",
    "io.unitycatalog_",
    "commons-logging_",
    "javax.annotation_",
)
LOCAL_KAFKA_PREFIXES = (
    "org.apache.spark_spark-sql-kafka",
    "org.apache.spark_spark-token-provider-kafka",
    "org.apache.kafka_kafka-clients",
    "org.apache.commons_commons-pool2",
)


def _cached_jars(include_kafka: bool) -> list[str]:
    jars_dir = Path(IVY_DIR) / "jars"
    if not jars_dir.exists():
        return []
    prefixes = LOCAL_DELTA_PREFIXES + (LOCAL_KAFKA_PREFIXES if include_kafka else ())
    return [str(p) for p in sorted(jars_dir.glob("*.jar")) if p.name.startswith(prefixes)]


def get_spark(app_name: str, driver_memory: str = "6g", cores: int = 4,
              shuffle_partitions: int = 8, delta: bool = True,
              extra_packages: list[str] | None = None) -> SparkSession:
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
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        pkgs = extra_packages or []
        only_known_kafka = all("spark-sql-kafka-0-10_2.13:4.2.0" in p for p in pkgs)
        cached = _cached_jars(include_kafka=bool(pkgs)) if only_known_kafka else []
        has_delta = any("delta-spark_4.2_2.13-4.4.1" in j for j in cached)
        has_kafka = (not pkgs) or any("spark-sql-kafka-0-10_2.13-4.2.0" in j for j in cached)
        if has_delta and has_kafka:
            builder = builder.config("spark.driver.extraClassPath", ";".join(cached))
        else:
            from delta import configure_spark_with_delta_pip
            builder = (
                builder
                .config("spark.jars.ivy", IVY_DIR)
                .config("spark.jars.excludes", EXCLUDES)
            )
            builder = configure_spark_with_delta_pip(builder, extra_packages=extra_packages)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark



