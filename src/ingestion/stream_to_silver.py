"""Silver Streaming : Bronze Streaming (Delta) -> Silver Streaming (Delta), via module commun.

Lit data/lakehouse/bronze/readings_stream en Spark Structured Streaming
(trigger availableNow=True, maxFilesPerTrigger=1 pour tester la fusion entre micro-lots),
applique les regles exactes de silver_transforms.clean_readings(), et fusionne de facon
idempotente (Delta MERGE sur (lcl_id, ts) + partition month) dans data/lakehouse/silver/readings_stream.
"""
import argparse
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.data_engineering.silver_transforms import clean_readings, merge_silver_batch
from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
TRACE_COLS = ["source_system", "kafka_partition", "kafka_offset", "ingested_at"]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze-dir", default=r"data\lakehouse\bronze\readings_stream")
    parser.add_argument("--out-dir", default=r"data\lakehouse\silver\readings_stream")
    parser.add_argument("--checkpoint-dir", default=r"data\checkpoints\silver_readings_stream")
    parser.add_argument("--max-files-per-trigger", type=int, default=1)
    parser.add_argument("--driver-memory", default="3g")
    return parser.parse_args()


def main():
    args = parse_args()
    bronze_uri = (PROJECT_ROOT / args.bronze_dir).as_uri()
    out_path = PROJECT_ROOT / args.out_dir
    out_path.parent.mkdir(parents=True, exist_ok=True)
    silver_uri = out_path.as_uri()
    ckpt_path = PROJECT_ROOT / args.checkpoint_dir
    ckpt_path.parent.mkdir(parents=True, exist_ok=True)

    if ckpt_path.exists():
        print("## Checkpoint existant detecte :", ckpt_path, "(reprise incrementale sans reset)")
    else:
        print("## Nouveau checkpoint :", ckpt_path)

    spark = get_spark("stream-to-silver", driver_memory=args.driver_memory, shuffle_partitions=8)
    t0 = time.time()
    batch_stats = []

    def process_microbatch(batch_df, batch_id: int) -> None:
        raw_n = batch_df.count()
        cleaned = clean_readings(batch_df, extra_cols=TRACE_COLS)
        clean_n = cleaned.count()
        merge_silver_batch(spark, cleaned, silver_uri)
        batch_stats.append((batch_id, raw_n, clean_n))
        print(f"## Micro-lot {batch_id} : bruts={raw_n} -> nettoyes_intra_lot={clean_n}")

    bronze_stream = (
        spark.readStream.format("delta")
        .option("maxFilesPerTrigger", str(args.max_files_per_trigger))
        .load(bronze_uri)
    )

    query = (
        bronze_stream.writeStream
        .foreachBatch(process_microbatch)
        .option("checkpointLocation", str(ckpt_path))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    elapsed = round(time.time() - t0, 1)
    print(f"## Silver Streaming termine en {elapsed} s ({len(batch_stats)} micro-lot(s))")

    silver = spark.read.format("delta").load(silver_uri)
    silver.printSchema()
    n = silver.count()
    distinct_keys = silver.select("lcl_id", "ts").distinct().count()
    st = silver.agg(
        F.countDistinct("lcl_id").alias("hh"),
        F.sum(F.when(F.col("kwh").isNull(), 1).otherwise(0)).alias("null_kwh"),
        F.sum(F.when(F.col("ts").isNull(), 1).otherwise(0)).alias("null_ts"),
        F.sum(F.when(~F.minute("ts").isin(0, 30), 1).otherwise(0)).alias("bad_min"),
        F.sum(F.when(F.second("ts") != 0, 1).otherwise(0)).alias("bad_sec"),
        F.sum(F.when(F.col("kwh") < 0, 1).otherwise(0)).alias("neg_kwh"),
        F.min("ts").alias("min_ts"),
        F.max("ts").alias("max_ts"),
        F.min("kwh").alias("min_kwh"),
        F.max("kwh").alias("max_kwh"),
        F.sum("kwh").alias("sum_kwh"),
    ).collect()[0]

    print("## Lignes Silver Streaming      :", n)
    print("## Foyers distincts             :", st["hh"])
    print("## Doublons (lcl_id, ts)        :", n - distinct_keys)
    print("## NULL (kwh / ts)              :", st["null_kwh"], "/", st["null_ts"])
    print("## Hors grille (min / sec)      :", st["bad_min"], "/", st["bad_sec"])
    print("## kWh negatifs                 :", st["neg_kwh"])
    print("## Periode                      :", st["min_ts"], "->", st["max_ts"])
    print("## kWh min / max / sum          :", st["min_kwh"], "/", st["max_kwh"], "/", st["sum_kwh"])
    silver.groupBy("tariff").agg(
        F.countDistinct("lcl_id").alias("foyers"), F.count("*").alias("lignes")
    ).show()
    silver.groupBy("source_system").count().show()
    DeltaTable.forPath(spark, silver_uri).history().select(
        "version", "operation", "operationMetrics.numOutputRows",
        "operationMetrics.numTargetRowsInserted", "operationMetrics.numTargetRowsUpdated"
    ).show(20, truncate=False)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
