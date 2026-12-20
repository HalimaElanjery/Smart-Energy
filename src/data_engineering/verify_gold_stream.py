"""Controle qualite, verification d'idempotence et compatibilite schema pour Gold Streaming.

Usage :
  python -u src\data_engineering\verify_gold_stream.py --snapshot reports\quality\gold_stream_v0_snapshot.json
  python -u src\data_engineering\verify_gold_stream.py --compare-snapshot reports\quality\gold_stream_v0_snapshot.json
"""
import argparse
import json
import sys
import time
from pathlib import Path
from urllib.parse import unquote

import pyarrow.dataset as ds
from pyspark.sql import functions as F

from src.data_engineering.gold_transforms import GOLD_KEYS
from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ABS_TOL_FLOAT = 1e-6  # ~2.2e-9 observe sur 483 614 additions IEEE-754 double (~1e5 kWh)
REL_TOL_FLOAT = 1e-9


def float_close(a: float, b: float) -> bool:
    return abs(a - b) <= max(ABS_TOL_FLOAT, REL_TOL_FLOAT * max(abs(a), abs(b)))


def read_delta_arrow_schema(table_dir: Path) -> list[tuple[str, str]]:
    live = {}
    for c in sorted((table_dir / "_delta_log").glob("*.json")):
        for line in c.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            act = json.loads(line)
            if "add" in act:
                live[unquote(act["add"]["path"])] = True
            elif "remove" in act:
                live.pop(unquote(act["remove"]["path"]), None)
    files = [str(table_dir / k) for k in live]
    schema = ds.dataset(files, format="parquet").schema
    return [(f.name, str(f.type)) for f in schema]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--gold-dir", default=r"data\lakehouse\gold")
    p.add_argument("--silver-stream-dir", default=r"data\lakehouse\silver\readings_stream")
    p.add_argument("--snapshot", default=None, help="Enregistre un instantane JSON avant relance.")
    p.add_argument("--compare-snapshot", default=None, help="Compare l'etat courant a un instantane.")
    p.add_argument("--quality-out", default=r"reports\quality\gold_stream_quality.json")
    p.add_argument("--idemp-out", default=r"reports\quality\gold_stream_idempotence.json")
    return p.parse_args()


def collect_metrics(spark, gold_stream_dir: Path, gold_batch_dir: Path, silver_stream_dir: Path) -> dict:
    silver = spark.read.format("delta").load(silver_stream_dir.as_uri())
    s_agg = silver.agg(
        F.count("*").alias("n_rows"),
        F.countDistinct("lcl_id").alias("n_hh"),
        F.sum("kwh").alias("sum_kwh"),
        F.min("ts").alias("min_ts"),
        F.max("ts").alias("max_ts"),
    ).collect()[0]

    ref_rows = int(s_agg["n_rows"])
    ref_hh = int(s_agg["n_hh"])
    ref_kwh = float(s_agg["sum_kwh"])

    tables_report = {}
    all_ok = True

    for name, keys in GOLD_KEYS.items():
        s_path = gold_stream_dir / name
        b_path = gold_batch_dir / name
        df = spark.read.format("delta").load(s_path.as_uri())

        row_count = df.count()
        distinct_keys = df.select(*keys).distinct().count()
        dup_keys = row_count - distinct_keys

        null_keys = {k: df.filter(F.col(k).isNull()).count() for k in keys}
        neg_total = df.filter(F.col("total_kwh") < 0).count()
        neg_avg = df.filter(F.col("avg_kwh_per_measure") < 0).count()

        agg = df.agg(
            F.sum("n_measures").alias("sum_measures"),
            F.sum("total_kwh").alias("sum_kwh"),
            F.max(F.abs(F.col("avg_kwh_per_measure") - (F.col("total_kwh") / F.col("n_measures")))).alias("max_avg_err"),
        ).collect()[0]

        sum_measures = int(agg["sum_measures"])
        sum_kwh = float(agg["sum_kwh"])
        max_avg_err = float(agg["max_avg_err"] or 0.0)

        # Empreinte des valeurs metier (hors gold_processed_at) pour controle d'idempotence strict
        biz_cols = [c for c in df.columns if c != "gold_processed_at"]
        fp_row = df.agg(
            F.sum(F.crc32(F.concat_ws("|", *[F.col(c).cast("string") for c in biz_cols])))
        ).collect()[0][0]

        # Compatibilite de schema avec Gold Batch
        s_schema = [(f.name, f.dataType.simpleString()) for f in df.schema]
        b_schema = [(f.name, f.dataType.simpleString()) for f in spark.read.format("delta").load(b_path.as_uri()).schema]
        schema_match = (s_schema == b_schema)

        extra = {}
        if name == "daily_consumption":
            extra["dates"] = [
                {
                    "date": str(r["reading_date"]),
                    "n_households": int(r["n_households"]),
                    "n_measures": int(r["n_measures"]),
                    "total_kwh": float(r["total_kwh"]),
                    "n_distinct_slots": int(r["n_distinct_slots"]),
                    "is_partial_period": bool(r["is_partial_period"]),
                }
                for r in df.orderBy("reading_date").collect()
            ]
        elif name == "monthly_consumption":
            r = df.collect()[0]
            extra["month"] = {
                "month": r["month"],
                "n_households": int(r["n_households"]),
                "n_measures": int(r["n_measures"]),
                "total_kwh": float(r["total_kwh"]),
                "n_days_present": int(r["n_days_present"]),
                "n_distinct_slots": int(r["n_distinct_slots"]),
                "is_partial_period": bool(r["is_partial_period"]),
            }
        elif name == "tariff_analysis":
            extra["tariffs"] = [
                {
                    "tariff": r["tariff"],
                    "n_households": int(r["n_households"]),
                    "n_measures": int(r["n_measures"]),
                    "total_kwh": float(r["total_kwh"]),
                    "avg_kwh_per_measure": float(r["avg_kwh_per_measure"]),
                    "avg_kwh_per_household": float(r["avg_kwh_per_household"]),
                }
                for r in df.orderBy("tariff").collect()
            ]

        checks = {
            "row_count_positive": row_count > 0,
            "unique_natural_key": dup_keys == 0,
            "no_null_keys": all(v == 0 for v in null_keys.values()),
            "no_negative_kwh": (neg_total == 0 and neg_avg == 0),
            "sum_measures_matches_silver": sum_measures == ref_rows,
            "sum_kwh_matches_silver": float_close(sum_kwh, ref_kwh),
            "avg_formula_exact": max_avg_err <= 1e-12,
            "schema_matches_gold_batch": schema_match,
            "data_source_is_replay_simulation": df.filter(F.col("data_source") != "REPLAY_SIMULATION").count() == 0,
        }
        table_ok = all(checks.values())
        all_ok = all_ok and table_ok

        tables_report[name] = {
            "keys": list(keys),
            "row_count": row_count,
            "distinct_keys": distinct_keys,
            "duplicate_keys": dup_keys,
            "null_keys": null_keys,
            "sum_measures": sum_measures,
            "sum_kwh": sum_kwh,
            "kwh_diff_vs_silver": abs(sum_kwh - ref_kwh),
            "max_avg_formula_error": max_avg_err,
            "business_crc32_sum": int(fp_row or 0),
            "schema_matches_gold_batch": schema_match,
            "checks": checks,
            "ok": table_ok,
            **extra,
        }
        print(
            f"## [QUALITY] {name:24s} | rows={row_count:4d} | dups={dup_keys} | "
            f"measures={sum_measures} | sum_kwh={sum_kwh:.6f} | schema_batch={schema_match} | ok={table_ok}"
        )

    return {
        "silver_stream_reference": {
            "rows": ref_rows,
            "distinct_households": ref_hh,
            "sum_kwh": ref_kwh,
            "min_ts": str(s_agg["min_ts"]),
            "max_ts": str(s_agg["max_ts"]),
        },
        "abs_tol_float": ABS_TOL_FLOAT,
        "rel_tol_float": REL_TOL_FLOAT,
        "all_checks_ok": all_ok,
        "tables": tables_report,
    }


def main():
    args = parse_args()
    t0 = time.time()
    gold_dir = PROJECT_ROOT / args.gold_dir
    gold_stream_dir = gold_dir / "stream"
    gold_batch_dir = gold_dir / "batch"
    silver_stream_dir = PROJECT_ROOT / args.silver_stream_dir

    spark = get_spark("verify-gold-stream", driver_memory="3g", shuffle_partitions=8)
    metrics = collect_metrics(spark, gold_stream_dir, gold_batch_dir, silver_stream_dir)
    spark.stop()
    metrics["duration_sec"] = round(time.time() - t0, 1)

    if args.snapshot:
        snap_path = PROJECT_ROOT / args.snapshot
        snap_path.parent.mkdir(parents=True, exist_ok=True)
        snap_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
        print(f"## Snapshot enregistre : {snap_path}")
        return 0 if metrics["all_checks_ok"] else 1

    q_path = PROJECT_ROOT / args.quality_out
    q_path.parent.mkdir(parents=True, exist_ok=True)
    q_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(f"## Rapport qualite ecrit : {q_path}")

    if args.compare_snapshot:
        before = json.loads((PROJECT_ROOT / args.compare_snapshot).read_text(encoding="utf-8"))
        idemp_tables = {}
        idemp_ok = True
        for name in GOLD_KEYS:
            b = before["tables"][name]
            a = metrics["tables"][name]
            same_rows = b["row_count"] == a["row_count"]
            same_keys = b["distinct_keys"] == a["distinct_keys"]
            same_measures = b["sum_measures"] == a["sum_measures"]
            same_kwh = float_close(b["sum_kwh"], a["sum_kwh"])
            same_crc = b["business_crc32_sum"] == a["business_crc32_sum"]
            ok = same_rows and same_keys and same_measures and same_kwh and same_crc and (a["duplicate_keys"] == 0)
            idemp_ok = idemp_ok and ok
            idemp_tables[name] = {
                "before_rows": b["row_count"],
                "after_rows": a["row_count"],
                "before_distinct_keys": b["distinct_keys"],
                "after_distinct_keys": a["distinct_keys"],
                "after_duplicates": a["duplicate_keys"],
                "before_measures": b["sum_measures"],
                "after_measures": a["sum_measures"],
                "before_sum_kwh": b["sum_kwh"],
                "after_sum_kwh": a["sum_kwh"],
                "same_business_crc32": same_crc,
                "idempotent": ok,
            }
            print(
                f"## [IDEMPOTENCE] {name:24s} | rows {b['row_count']}->{a['row_count']} | "
                f"dups={a['duplicate_keys']} | crc_match={same_crc} | ok={ok}"
            )
        idemp_report = {"idempotent_all": idemp_ok, "tables": idemp_tables}
        i_path = PROJECT_ROOT / args.idemp_out
        i_path.parent.mkdir(parents=True, exist_ok=True)
        i_path.write_text(json.dumps(idemp_report, indent=2), encoding="utf-8")
        print(f"## Rapport idempotence ecrit : {i_path} (idempotent_all={idemp_ok})")
        return 0 if (metrics["all_checks_ok"] and idemp_ok) else 1

    return 0 if metrics["all_checks_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
