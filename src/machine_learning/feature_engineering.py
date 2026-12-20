"""Feature Engineering v2 (alignement temporel exact) et preparation Train/Validation/Test sans fuite.

Corrige l'anomalie de la v1 : les variables historiques sont calculees par intervalles
temporels exacts (Window.rangeBetween sur unix_timestamp('ts')) et non par nombre de lignes :
  - lag_1   : consommation exactement a ts - 30 min (-1800 s)
  - lag_2   : consommation exactement a ts - 1 h (-3600 s)
  - lag_48  : consommation exactement a ts - 24 h (-86400 s)
  - lag_336 : consommation exactement a ts - 7 j (-604800 s)
  - rolling_mean_4  : moyenne sur [ts - 2 h, ts - 30 min] (exclut t et le futur)
  - rolling_mean_48 : moyenne sur [ts - 24 h, ts - 30 min] (exclut t et le futur)
  - household_past_mean_kwh : moyenne du foyer strictement avant ts ([-inf, -1 s])

Horizon strict t+30 min :
  - Les observations dont le creneau ts - 30 min est absent (lag_1 IS NULL) sont identifiees
    et exclues afin que l'ecart entre la derniere observation et la cible soit exactement de 30 min.
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, Window, functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]

TRAIN_START, TRAIN_END = "2012-10-01 00:00:00", "2013-09-30 23:30:00"
VAL_START, VAL_END = "2013-10-01 00:00:00", "2013-11-30 23:30:00"
TEST_START, TEST_END = "2013-12-01 00:00:00", "2014-02-28 00:00:00"

LAG_COLS = [
    "lag_1",
    "lag_2",
    "lag_48",
    "lag_336",
    "rolling_mean_4",
    "rolling_mean_48",
    "household_past_mean_kwh",
]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--silver-dir", default=r"data\lakehouse\silver\readings")
    p.add_argument("--out-dir", default=r"data\interim\ml_features_v2")
    p.add_argument("--summary-out", default=r"reports\ml_v2\feature_engineering_summary.json")
    p.add_argument("--n-households", type=int, default=250,
                   help="Nombre de foyers echantillonnes de facon deterministe (0 = tous).")
    p.add_argument("--driver-memory", default="4g")
    return p.parse_args()


def select_deterministic_households(silver: DataFrame, n_households: int) -> list[str]:
    """Selectionne le meme echantillon stratifie Std/ToU reproductible de foyers actifs sur 2012-10..2014-02."""
    hh = (
        silver
        .filter((F.col("month") >= "2012-10") & (F.col("month") <= "2014-02"))
        .groupBy("lcl_id", "tariff")
        .agg(
            F.min("ts").alias("min_ts"),
            F.max("ts").alias("max_ts"),
            F.count("*").alias("n_rows"),
        )
        .filter((F.col("min_ts") <= F.lit("2012-10-15").cast("timestamp")) &
                (F.col("max_ts") >= F.lit("2014-02-01").cast("timestamp")))
        .orderBy("tariff", F.abs(F.xxhash64("lcl_id")), "lcl_id")
    )
    rows = hh.select("lcl_id", "tariff").collect()
    if n_households <= 0 or n_households >= len(rows):
        return [r["lcl_id"] for r in rows]

    std_ids = [r["lcl_id"] for r in rows if r["tariff"] == "Std"]
    tou_ids = [r["lcl_id"] for r in rows if r["tariff"] == "ToU"]
    n_tou = max(1, round(n_households * (len(tou_ids) / len(rows))))
    n_std = n_households - n_tou
    return sorted(std_ids[:n_std] + tou_ids[:n_tou])


def build_features(df: DataFrame) -> DataFrame:
    """Construit variables temporelles (Europe/London) et historiques par intervalles temporels exacts."""
    base = df.withColumn("ts_epoch", F.unix_timestamp("ts").cast("long"))
    w_time = Window.partitionBy("lcl_id").orderBy("ts_epoch")

    with_lags = (
        base
        .withColumn("lag_1", F.avg("kwh").over(w_time.rangeBetween(-1800, -1800)))
        .withColumn("lag_2", F.avg("kwh").over(w_time.rangeBetween(-3600, -3600)))
        .withColumn("lag_48", F.avg("kwh").over(w_time.rangeBetween(-86400, -86400)))
        .withColumn("lag_336", F.avg("kwh").over(w_time.rangeBetween(-604800, -604800)))
        .withColumn("rolling_mean_4", F.avg("kwh").over(w_time.rangeBetween(-7200, -1800)))
        .withColumn("rolling_mean_48", F.avg("kwh").over(w_time.rangeBetween(-86400, -1800)))
        .withColumn("household_past_mean_kwh", F.avg("kwh").over(w_time.rangeBetween(Window.unboundedPreceding, -1)))
        .withColumn("has_exact_30m_origin", F.col("lag_1").isNotNull())
    )

    ts_lon = F.from_utc_timestamp("ts", "Europe/London")
    return (
        with_lags
        .withColumn("hour_london", F.hour(ts_lon).cast("int"))
        .withColumn("minute_london", F.minute(ts_lon).cast("int"))
        .withColumn("slot_london", (F.col("hour_london") * 2 + (F.col("minute_london") / 30).cast("int")).cast("int"))
        .withColumn("day_of_week_london", (((F.dayofweek(ts_lon) + F.lit(5)) % F.lit(7)) + F.lit(1)).cast("int"))
        .withColumn("month_num", F.month(ts_lon).cast("int"))
        .withColumn("is_weekend", F.when(F.col("day_of_week_london") >= 6, 1.0).otherwise(0.0))
        .withColumn(
            "period_of_day",
            F.when(F.col("hour_london").between(0, 5), F.lit("night"))
            .when(F.col("hour_london").between(6, 11), F.lit("morning"))
            .when(F.col("hour_london").between(12, 17), F.lit("afternoon"))
            .otherwise(F.lit("evening")),
        )
        .drop("minute_london", "ts_epoch")
    )


def main():
    args = parse_args()
    t0 = time.time()
    out_root = PROJECT_ROOT / args.out_dir
    out_root.mkdir(parents=True, exist_ok=True)

    spark = get_spark("ml-feature-engineering-v2", driver_memory=args.driver_memory, shuffle_partitions=8)
    silver = spark.read.format("delta").load((PROJECT_ROOT / args.silver_dir).as_uri())

    selected_ids = select_deterministic_households(silver, args.n_households)
    print(f"## Foyers selectionnes : {len(selected_ids)} (echantillon stratifie deterministe)")

    raw_sub = (
        silver
        .filter((F.col("month") >= "2012-09") & (F.col("month") <= "2014-02"))
        .filter(F.col("lcl_id").isin(selected_ids))
        .select("lcl_id", "tariff", "ts", "kwh", "month")
    )

    feat_all = build_features(raw_sub)

    raw_splits = {
        "train": feat_all.filter((F.col("ts") >= F.lit(TRAIN_START).cast("timestamp")) & (F.col("ts") <= F.lit(TRAIN_END).cast("timestamp"))),
        "validation": feat_all.filter((F.col("ts") >= F.lit(VAL_START).cast("timestamp")) & (F.col("ts") <= F.lit(VAL_END).cast("timestamp"))),
        "test": feat_all.filter((F.col("ts") >= F.lit(TEST_START).cast("timestamp")) & (F.col("ts") <= F.lit(TEST_END).cast("timestamp"))),
    }

    summary = {
        "version": "v2_exact_temporal_alignment",
        "n_households_selected": len(selected_ids),
        "sample_strategy": "deterministic_stratified_Std_ToU_active_2012-10_to_2014-02",
        "horizon_rule": "Excluded observations where ts - 30m (lag_1) is missing so every row predicts exactly t+30m.",
        "splits": {},
    }

    for split_name, raw_sdf in raw_splits.items():
        # Comptage avant exclusion des horizons invalides (ts - 30m manquant)
        pre_agg = raw_sdf.agg(
            F.count("*").alias("raw_rows"),
            F.sum(F.when(F.col("lag_1").isNull(), 1).otherwise(0)).alias("excluded_missing_30m"),
        ).collect()[0]
        raw_rows = int(pre_agg["raw_rows"])
        excluded_30m = int(pre_agg["excluded_missing_30m"])

        valid_sdf = raw_sdf.filter(F.col("has_exact_30m_origin")).drop("has_exact_30m_origin")
        s_dir = out_root / split_name
        valid_sdf.write.mode("overwrite").parquet(s_dir.as_uri())
        saved = spark.read.parquet(s_dir.as_uri())

        null_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}") for c in LAG_COLS]
        agg = saved.agg(
            F.count("*").alias("rows"),
            F.countDistinct("lcl_id").alias("households"),
            F.date_format(F.min("ts"), "yyyy-MM-dd HH:mm:ss").alias("min_ts"),
            F.date_format(F.max("ts"), "yyyy-MM-dd HH:mm:ss").alias("max_ts"),
            F.mean("kwh").alias("mean_kwh"),
            F.stddev("kwh").alias("std_kwh"),
            *null_exprs,
        ).collect()[0]

        t_counts = {
            r["tariff"]: {"rows": int(r["n"]), "households": int(r["hh"])}
            for r in saved.groupBy("tariff").agg(F.count("*").alias("n"), F.countDistinct("lcl_id").alias("hh")).collect()
        }
        nulls = {c: int(agg[f"null_{c}"]) for c in LAG_COLS}
        summary["splits"][split_name] = {
            "raw_rows_before_horizon_filter": raw_rows,
            "excluded_invalid_30m_horizon": excluded_30m,
            "rows": int(agg["rows"]),
            "households": int(agg["households"]),
            "min_ts_utc": agg["min_ts"],
            "max_ts_utc": agg["max_ts"],
            "mean_kwh": float(agg["mean_kwh"]),
            "std_kwh": float(agg["std_kwh"]),
            "tariffs": t_counts,
            "missing_timestamp_nulls": nulls,
        }
        print(
            f"## [{split_name:10s}] raw={raw_rows} | excluded_no_30m={excluded_30m} | kept={agg['rows']} | "
            f"{agg['min_ts']} -> {agg['max_ts']} | nulls={nulls}"
        )

    assert summary["splits"]["train"]["max_ts_utc"] < summary["splits"]["validation"]["min_ts_utc"]
    assert summary["splits"]["validation"]["max_ts_utc"] < summary["splits"]["test"]["min_ts_utc"]

    meta_path = PROJECT_ROOT / args.summary_out
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    summary["duration_sec"] = round(time.time() - t0, 1)
    meta_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(f"## Feature Engineering v2 termine en {summary['duration_sec']} s | {meta_path}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
