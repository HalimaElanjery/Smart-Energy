"""Audit des CSV bruts par lots de fichiers (reprise possible).

Usage : python src\data_engineering\audit_all_files.py --n-files 168 --batch-size 10
"""
import argparse
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "lcl" / "partitioned"
OUT_DIR = PROJECT_ROOT / "data" / "interim"
BATCH_DIR = OUT_DIR / "audit_batches"
TS_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSSS"

RAW_SCHEMA = StructType([
    StructField("lcl_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("datetime_raw", StringType()),
    StructField("kwh_raw", StringType()),
])

parser = argparse.ArgumentParser()
parser.add_argument("--n-files", type=int, default=168)
parser.add_argument("--batch-size", type=int, default=10)
args = parser.parse_args()

files = sorted(RAW_DIR.glob("*.csv"), key=lambda p: int(p.stem.split("_")[-1]))
files = files[: args.n_files]
batches = [files[i:i + args.batch_size] for i in range(0, len(files), args.batch_size)]
BATCH_DIR.mkdir(parents=True, exist_ok=True)
print(f"{len(files)} fichiers, {len(batches)} lots de {args.batch_size}")


def audit_batch(spark, batch_files):
    """Renvoie un DataFrame pandas : une ligne par foyer pour ce lot."""
    raw = spark.read.csv([f.as_uri() for f in batch_files], header=True, schema=RAW_SCHEMA)
    df = (
        raw
        .withColumn("kwh", F.expr("try_cast(trim(kwh_raw) AS DOUBLE)"))
        .withColumn("ts", F.expr(f"try_to_timestamp(datetime_raw, '{TS_FORMAT}')"))
        .withColumn("on_grid", F.minute("ts").isin(0, 30))
        .withColumn(
            "file_idx",
            F.regexp_extract(F.col("_metadata.file_name"), r"_(\d+)\.csv$", 1).cast("int"),
        )
    )
    hh = df.groupBy("lcl_id").agg(
        F.count("*").alias("n_rows"),
        F.min("tariff_type").alias("tariff_min"),
        F.max("tariff_type").alias("tariff_max"),
        F.min("file_idx").alias("file_min"),
        F.max("file_idx").alias("file_max"),
        F.sum(F.when(F.col("kwh").isNull(), 1).otherwise(0)).alias("n_null"),
        F.sum(F.when(F.trim("kwh_raw") == "Null", 1).otherwise(0)).alias("n_null_text"),
        F.sum(F.when(F.col("on_grid"), 0).otherwise(1)).alias("n_off_grid"),
        F.min(F.when(F.col("on_grid"), F.col("ts"))).alias("ts_min"),
        F.max(F.when(F.col("on_grid"), F.col("ts"))).alias("ts_max"),
        F.min("kwh").alias("kwh_min"),
        F.max("kwh").alias("kwh_max"),
    )
    keyed = df.groupBy("lcl_id", "datetime_raw").agg(
        F.count("*").alias("n"),
        F.countDistinct("kwh_raw").alias("n_vals"),
    )
    hh2 = (
        keyed
        .withColumn(
            "on_grid",
            F.minute(F.expr(f"try_to_timestamp(datetime_raw, '{TS_FORMAT}')")).isin(0, 30),
        )
        .groupBy("lcl_id")
        .agg(
            F.count("*").alias("n_cles"),
            F.sum(F.when(F.col("on_grid"), 1).otherwise(0)).alias("n_ts_grille"),
            F.sum(F.when(F.col("n") > 1, 1).otherwise(0)).alias("cles_dupliquees"),
            F.sum(F.when(F.col("n") > 1, F.col("n") - 1).otherwise(0)).alias("lignes_en_trop"),
            F.sum(F.when(F.col("n_vals") > 1, 1).otherwise(0)).alias("cles_contradictoires"),
        )
    )
    return hh.join(hh2, "lcl_id").toPandas()


t_start = time.time()
spark = get_spark("audit-par-lots", shuffle_partitions=32)
batch_paths = []
for i, batch in enumerate(batches):
    out = BATCH_DIR / f"bs{args.batch_size}_n{args.n_files}_{i:03d}.csv"
    batch_paths.append(out)
    if out.exists():
        print(f"Lot {i + 1}/{len(batches)} déjà fait, ignoré")
        continue
    t0 = time.time()
    pdf = audit_batch(spark, batch)
    pdf.to_csv(out, index=False)
    print(f"Lot {i + 1}/{len(batches)} ({batch[0].name} -> {batch[-1].name}) : "
          f"{len(pdf)} foyers, {round(time.time() - t0)} s")
spark.stop()

# --- Fusion des lots : un foyer coupé entre deux lots est regroupé ici ----------
allp = pd.concat(
    [pd.read_csv(p, parse_dates=["ts_min", "ts_max"]) for p in batch_paths],
    ignore_index=True,
)
pdf = allp.groupby("lcl_id").agg(
    n_rows=("n_rows", "sum"),
    n_lots=("n_rows", "size"),
    tariff_min=("tariff_min", "min"),
    tariff_max=("tariff_max", "max"),
    file_min=("file_min", "min"),
    file_max=("file_max", "max"),
    n_null=("n_null", "sum"),
    n_null_text=("n_null_text", "sum"),
    n_off_grid=("n_off_grid", "sum"),
    ts_min=("ts_min", "min"),
    ts_max=("ts_max", "max"),
    kwh_min=("kwh_min", "min"),
    kwh_max=("kwh_max", "max"),
    n_ts_grille=("n_ts_grille", "sum"),
    cles_dupliquees=("cles_dupliquees", "sum"),
    lignes_en_trop=("lignes_en_trop", "sum"),
    cles_contradictoires=("cles_contradictoires", "sum"),
).reset_index().sort_values("lcl_id").reset_index(drop=True)

pdf["nb_attendu"] = (pdf["ts_max"] - pdf["ts_min"]).dt.total_seconds() // 1800 + 1
pdf["manquants"] = pdf["nb_attendu"] - pdf["n_ts_grille"]

out = OUT_DIR / f"household_audit_{len(files)}files.csv"
pdf.to_csv(out, index=False)

print("\n=== Résumé ===")
print("Durée totale (secondes)           :", round(time.time() - t_start))
print("Lignes lues                       :", int(pdf["n_rows"].sum()))
print("Foyers                            :", len(pdf))
print("Foyers avec un seul type de tarif :", int((pdf["tariff_min"] == pdf["tariff_max"]).sum()))
print("\nFoyers par tarif (tariff_min) :")
print(pdf.groupby("tariff_min").size().rename("nb_foyers").to_string())

split = pdf[pdf["file_min"] != pdf["file_max"]]
print(f"\nFoyers répartis sur au moins 2 fichiers : {len(split)}")
print("  dont répartis sur plus de 2 fichiers    :", int((split["file_max"] - split["file_min"] > 1).sum()))
print("Foyers présents dans 2 lots (frontière)   :", int((pdf["n_lots"] > 1).sum()))

print("\nkWh non convertibles              :", int(pdf["n_null"].sum()),
      "(dont texte 'Null' :", int(pdf["n_null_text"].sum()), ")")
print("Lignes hors grille de 30 min      :", int(pdf["n_off_grid"].sum()))
print("Clés dupliquées                   :", int(pdf["cles_dupliquees"].sum()))
print("Clés CONTRADICTOIRES              :", int(pdf["cles_contradictoires"].sum()))
print("Demi-heures manquantes            :", int(pdf["manquants"].sum()),
      f"sur {int(pdf['nb_attendu'].sum())} attendues "
      f"({100 * pdf['manquants'].sum() / pdf['nb_attendu'].sum():.3f} %)")
print("Période (grille)                  :", pdf["ts_min"].min(), "->", pdf["ts_max"].max())
print("kWh min / max                     :", pdf["kwh_min"].min(), "/", pdf["kwh_max"].max())

print("\nTop 5 foyers par trous :")
print(pdf.nlargest(5, "manquants")[["lcl_id", "tariff_min", "manquants", "nb_attendu"]].to_string(index=False))
print("\nTop 5 foyers par kWh max :")
print(pdf.nlargest(5, "kwh_max")[["lcl_id", "tariff_min", "kwh_max"]].to_string(index=False))
print("\nFichier de sortie :", out)
print("NB : un doublon dont les 2 lignes tombent dans 2 lots différents n'est pas détecté ;")
print("     l'écart possible est de l'ordre du nombre de frontières de lots (16 au plus).")
