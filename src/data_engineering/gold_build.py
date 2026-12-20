"""Construction des tables Delta Gold (Batch et/ou Streaming) de facon idempotente.

Usage :
  python -u src\data_engineering\gold_build.py --mode batch
  python -u src\data_engineering\gold_build.py --mode stream
"""
import argparse
import sys
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.data_engineering.gold_transforms import GOLD_BUILDERS, GOLD_KEYS, merge_gold_table
from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["batch", "stream"], required=True)
    parser.add_argument("--silver-batch-dir", default=r"data\lakehouse\silver\readings")
    parser.add_argument("--silver-stream-dir", default=r"data\lakehouse\silver\readings_stream")
    parser.add_argument("--gold-dir", default=r"data\lakehouse\gold")
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--shuffle-partitions", type=int, default=16)
    return parser.parse_args()


def run_gold_pipeline(spark, silver_uri: str, gold_sub_dir: Path, data_source: str) -> None:
    gold_sub_dir.mkdir(parents=True, exist_ok=True)
    silver_df = spark.read.format("delta").load(silver_uri).select("lcl_id", "tariff", "ts", "kwh", "month")

    for name, builder in GOLD_BUILDERS.items():
        t0 = time.time()
        out_path = gold_sub_dir / name
        out_uri = out_path.as_uri()
        agg_df = builder(silver_df, data_source)
        op = merge_gold_table(spark, agg_df, out_uri, GOLD_KEYS[name])

        written = spark.read.format("delta").load(out_uri)
        stats = written.agg(
            F.count("*").alias("rows"),
            F.sum("n_measures").alias("sum_measures"),
            F.sum("total_kwh").alias("sum_kwh"),
        ).collect()[0]
        distinct_keys = written.select(*GOLD_KEYS[name]).distinct().count()
        version = DeltaTable.forPath(spark, out_uri).history(1).collect()[0]["version"]
        print(
            f"## [{data_source}] {name:24s} | op={op:5s} v={version} | "
            f"lignes={stats['rows']} (cles_distinctes={distinct_keys}) | "
            f"sum_measures={stats['sum_measures']} | sum_kwh={stats['sum_kwh']:.6f} | "
            f"{round(time.time() - t0, 1)} s"
        )


def main():
    args = parse_args()
    t_start = time.time()
    mem = args.driver_memory if args.mode == "batch" else "3g"
    parts = args.shuffle_partitions if args.mode == "batch" else 8
    spark = get_spark(f"gold-build-{args.mode}", driver_memory=mem, shuffle_partitions=parts)
    print(f"## spark.sql.session.timeZone = {spark.conf.get('spark.sql.session.timeZone')}")

    if args.mode == "batch":
        silver_uri = (PROJECT_ROOT / args.silver_batch_dir).as_uri()
        gold_sub = PROJECT_ROOT / args.gold_dir / "batch"
        run_gold_pipeline(spark, silver_uri, gold_sub, "BATCH")
    else:
        silver_uri = (PROJECT_ROOT / args.silver_stream_dir).as_uri()
        gold_sub = PROJECT_ROOT / args.gold_dir / "stream"
        run_gold_pipeline(spark, silver_uri, gold_sub, "REPLAY_SIMULATION")

    print(f"## Gold {args.mode} termine en {round(time.time() - t_start, 1)} s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
