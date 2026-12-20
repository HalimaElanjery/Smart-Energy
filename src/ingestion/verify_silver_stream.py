"""Validation approfondie de Silver Streaming et comparaison cle-a-cle / valeur-a-valeur avec Silver Batch."""
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BATCH_URI = (PROJECT_ROOT / "data" / "lakehouse" / "silver" / "readings").as_uri()
STREAM_URI = (PROJECT_ROOT / "data" / "lakehouse" / "silver" / "readings_stream").as_uri()

START_TS = "2014-02-26 00:00:00"
END_TS = "2014-02-28 00:00:00"


def fingerprint(df):
    key = F.concat_ws(
        "|",
        F.col("lcl_id"),
        F.col("tariff"),
        F.unix_timestamp("ts").cast("string"),
        F.col("kwh").cast("string"),
    )
    return tuple(df.agg(F.count("*"), F.sum(F.crc32(key))).collect()[0])


def main():
    t0 = time.time()
    spark = get_spark("verify-silver-stream", driver_memory="3g", shuffle_partitions=8)

    batch = (
        spark.read.format("delta").load(BATCH_URI)
        .filter(F.col("month") == "2014-02")
        .filter(
            (F.col("ts") >= F.lit(START_TS).cast("timestamp"))
            & (F.col("ts") <= F.lit(END_TS).cast("timestamp"))
        )
        .select("lcl_id", "tariff", "ts", "kwh", "month")
    )
    stream = (
        spark.read.format("delta").load(STREAM_URI)
        .select("lcl_id", "tariff", "ts", "kwh", "month")
    )

    fb = fingerprint(batch)
    fs = fingerprint(stream)
    print("## Empreinte Batch (fenetre)  :", fb)
    print("## Empreinte Silver Streaming :", fs)
    print("## Empreintes identiques      :", fb == fs)

    # Controles internes Silver Streaming
    n_stream = fs[0]
    distinct_keys = stream.select("lcl_id", "ts").distinct().count()
    q = stream.agg(
        F.countDistinct("lcl_id").alias("hh"),
        F.sum(F.when(F.col("lcl_id").isNull(), 1).otherwise(0)).alias("null_lcl"),
        F.sum(F.when(F.col("tariff").isNull(), 1).otherwise(0)).alias("null_tariff"),
        F.sum(F.when(F.col("ts").isNull(), 1).otherwise(0)).alias("null_ts"),
        F.sum(F.when(F.col("kwh").isNull(), 1).otherwise(0)).alias("null_kwh"),
        F.sum(F.when(~F.minute("ts").isin(0, 30), 1).otherwise(0)).alias("bad_min"),
        F.sum(F.when(F.second("ts") != 0, 1).otherwise(0)).alias("bad_sec"),
        F.sum(F.when(F.col("kwh") < 0, 1).otherwise(0)).alias("neg_kwh"),
        F.min("ts").alias("min_ts"),
        F.max("ts").alias("max_ts"),
        F.min("kwh").alias("min_kwh"),
        F.max("kwh").alias("max_kwh"),
        F.sum("kwh").alias("sum_kwh"),
    ).collect()[0]

    print("## Doublons (lcl_id, ts)      :", n_stream - distinct_keys)
    print("## NULLs (lcl/tariff/ts/kwh)  :", q["null_lcl"], q["null_tariff"], q["null_ts"], q["null_kwh"])
    print("## Hors grille (min/sec)      :", q["bad_min"], q["bad_sec"])
    print("## kWh negatifs               :", q["neg_kwh"])
    print("## Foyers distincts           :", q["hh"])
    print("## Min/Max ts                 :", q["min_ts"], "->", q["max_ts"])
    print("## kWh min/max/sum            :", q["min_kwh"], "/", q["max_kwh"], "/", q["sum_kwh"])

    # Comparaison cle-a-cle et valeur-a-valeur
    b = batch.alias("b")
    s = stream.alias("s")
    batch_only = b.join(s, on=["lcl_id", "ts"], how="left_anti").count()
    stream_only = s.join(b, on=["lcl_id", "ts"], how="left_anti").count()
    joined = b.join(s, on=["lcl_id", "ts"], how="inner")
    diffs = joined.agg(
        F.count("*").alias("matched_keys"),
        F.sum(F.when(F.col("b.tariff") != F.col("s.tariff"), 1).otherwise(0)).alias("tariff_diff"),
        F.sum(F.when(F.col("b.kwh") != F.col("s.kwh"), 1).otherwise(0)).alias("kwh_exact_diff"),
        F.sum(F.when(F.abs(F.col("b.kwh") - F.col("s.kwh")) > 1e-12, 1).otherwise(0)).alias("kwh_tol_diff"),
        F.max(F.abs(F.col("b.kwh") - F.col("s.kwh"))).alias("max_abs_diff"),
    ).collect()[0]

    print("## Cles uniquement Batch      :", batch_only)
    print("## Cles uniquement Streaming  :", stream_only)
    print("## Cles communes              :", diffs["matched_keys"])
    print("## Ecarts tariff              :", diffs["tariff_diff"])
    print("## Ecarts kWh exacts          :", diffs["kwh_exact_diff"])
    print("## Ecarts kWh > 1e-12         :", diffs["kwh_tol_diff"])
    print("## Ecart kWh max absolu       :", diffs["max_abs_diff"])

    # Repartition par foyer et par tarif
    hh_b = batch.groupBy("lcl_id").agg(F.count("*").alias("bn"), F.sum("kwh").alias("bs"))
    hh_s = stream.groupBy("lcl_id").agg(F.count("*").alias("sn"), F.sum("kwh").alias("ss"))
    hh_diff = (
        hh_b.join(hh_s, on="lcl_id", how="full_outer")
        .filter(
            F.col("bn").isNull()
            | F.col("sn").isNull()
            | (F.col("bn") != F.col("sn"))
            | (F.abs(F.col("bs") - F.col("ss")) > 1e-9)
        )
        .count()
    )
    print("## Foyers avec ecart (n/sum)  :", hh_diff)

    print("## Repartition par tarif (Batch vs Streaming) :")
    tb = batch.groupBy("tariff").agg(F.countDistinct("lcl_id").alias("b_hh"), F.count("*").alias("b_rows"), F.sum("kwh").alias("b_sum"))
    ts_df = stream.groupBy("tariff").agg(F.countDistinct("lcl_id").alias("s_hh"), F.count("*").alias("s_rows"), F.sum("kwh").alias("s_sum"))
    tb.join(ts_df, on="tariff", how="full_outer").show(truncate=False)

    print(f"## Verification terminee en {round(time.time() - t0, 1)} s")
    spark.stop()

    ok = (
        fb == fs
        and batch_only == 0
        and stream_only == 0
        and diffs["tariff_diff"] == 0
        and diffs["kwh_exact_diff"] == 0
        and hh_diff == 0
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
