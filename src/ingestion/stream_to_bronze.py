"""Bronze Streaming : Kafka (se.readings) -> Delta Lake (data/lakehouse/bronze/readings_stream).

Lecture par Spark Structured Streaming (trigger availableNow=True, micro-lots bornes).
Conserve tous les messages bruts sans deduplication, avec metadonnees Kafka,
horodatage d'ingestion et marquage REPLAY_SIMULATION.

Usage :
  python -u src\ingestion\stream_to_bronze.py --check-only
  python -u src\ingestion\stream_to_bronze.py
"""
import argparse
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0"

PAYLOAD_SCHEMA = StructType([
    StructField("lcl_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("datetime_raw", StringType()),
    StructField("kwh_raw", StringType()),
    StructField("source_system", StringType()),
])


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:29092")
    parser.add_argument("--topic", default="se.readings")
    parser.add_argument("--out-dir", default=r"data\lakehouse\bronze\readings_stream")
    parser.add_argument("--checkpoint-dir", default=r"data\checkpoints\bronze_readings_stream")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=100_000)
    parser.add_argument("--driver-memory", default="3g")
    parser.add_argument("--check-only", action="store_true",
                        help="Verifie uniquement la resolution Maven et le chargement du connecteur Kafka.")
    return parser.parse_args()


def main():
    args = parse_args()
    out_path = PROJECT_ROOT / args.out_dir
    ckpt_path = PROJECT_ROOT / args.checkpoint_dir

    spark = get_spark(
        "stream-to-bronze",
        driver_memory=args.driver_memory,
        shuffle_partitions=4,
        extra_packages=[KAFKA_PACKAGE],
    )

    if args.check_only:
        jvm = spark._jvm
        cl = jvm.java.lang.Thread.currentThread().getContextClassLoader()
        provider_cls = cl.loadClass("org.apache.spark.sql.kafka010.KafkaSourceProvider")
        print("## Connecteur Kafka charge :", provider_cls.getName())
        print("## Packages Spark          :", spark.conf.get("spark.jars.packages"))
        schema_df = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .load()
        )
        print("## Schema source Kafka     :", schema_df.schema.simpleString())
        spark.stop()
        return 0

    out_path.parent.mkdir(parents=True, exist_ok=True)
    ckpt_path.parent.mkdir(parents=True, exist_ok=True)

    if ckpt_path.exists():
        print("## Checkpoint existant detecte :", ckpt_path, "(reprise incrementale sans reset)")
    else:
        print("## Nouveau checkpoint :", ckpt_path, "(utilisation de startingOffsets='earliest')")

    t0 = time.time()
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(args.max_offsets_per_trigger))
        .option("failOnDataLoss", "true")
        .load()
    )

    bronze_stream = (
        raw_stream
        .withColumn("raw_value", F.col("value").cast("string"))
        .withColumn("parsed", F.from_json(F.col("raw_value"), PAYLOAD_SCHEMA))
        .select(
            F.col("parsed.lcl_id").alias("lcl_id"),
            F.col("parsed.tariff_type").alias("tariff_type"),
            F.col("parsed.datetime_raw").alias("datetime_raw"),
            F.col("parsed.kwh_raw").alias("kwh_raw"),
            F.col("raw_value"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.coalesce(F.col("parsed.source_system"), F.lit("REPLAY_SIMULATION")).alias("source_system"),
            F.current_timestamp().alias("ingested_at"),
        )
    )

    query = (
        bronze_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(ckpt_path))
        .trigger(availableNow=True)
        .start(out_path.as_uri())
    )
    query.awaitTermination()
    elapsed = round(time.time() - t0, 1)
    print(f"## Streaming termine en {elapsed} s")

    # Verification immediate post-ecriture
    uri = out_path.as_uri()
    df = spark.read.format("delta").load(uri)
    df.printSchema()

    total = df.count()
    distinct_po = df.select("kafka_partition", "kafka_offset").distinct().count()
    stats = df.agg(
        F.min("kafka_offset").alias("min_off"),
        F.max("kafka_offset").alias("max_off"),
        F.sum(F.when(F.col("raw_value").isNull(), 1).otherwise(0)).alias("null_raw"),
        F.sum(F.when(F.col("lcl_id").isNull(), 1).otherwise(0)).alias("null_lcl"),
        F.sum(F.when(F.col("kafka_topic").isNull(), 1).otherwise(0)).alias("null_topic"),
        F.sum(F.when(F.col("kafka_partition").isNull(), 1).otherwise(0)).alias("null_part"),
        F.sum(F.when(F.col("kafka_offset").isNull(), 1).otherwise(0)).alias("null_off"),
        F.sum(F.when(F.col("kafka_timestamp").isNull(), 1).otherwise(0)).alias("null_kts"),
        F.sum(F.when(F.col("ingested_at").isNull(), 1).otherwise(0)).alias("null_ing"),
        F.min("ingested_at").alias("min_ing"),
        F.max("ingested_at").alias("max_ing"),
    ).collect()[0]

    print("## Lignes totales               :", total)
    print("## Distinct (partition, offset) :", distinct_po)
    print("## Doublons techniques          :", total - distinct_po)
    print("## Offsets (min -> max)         :", stats["min_off"], "->", stats["max_off"])
    print("## Nulls (raw/lcl/topic/part/off/kts/ing) :",
          stats["null_raw"], stats["null_lcl"], stats["null_topic"],
          stats["null_part"], stats["null_off"], stats["null_kts"], stats["null_ing"])
    print("## Fenetre ingestion            :", stats["min_ing"], "->", stats["max_ing"])
    print("## Repartition source_system    :")
    df.groupBy("source_system").count().show(truncate=False)
    print("## Historique Delta             :")
    DeltaTable.forPath(spark, uri).history().select(
        "version", "operation", "operationMetrics.numOutputRows"
    ).show(20, truncate=False)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
