"""Nettoyage des CSV bruts -> Parquet, par lots de fichiers (reprise possible).

Règles : kWh trim+cast (le texte 'Null' devient NULL, ligne supprimée), horodatage parsé
avec format explicite, lignes hors grille de 30 min supprimées, doublons
(foyer, horodatage) dédoublonnés. Aucune imputation.

Usage : python src\data_engineering\clean_to_parquet.py --n-files 10 --out-dir data\interim\clean_test
"""
import argparse
import shutil
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "lcl" / "partitioned"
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
parser.add_argument("--out-dir", default=r"data\interim\clean_batches")
args = parser.parse_args()

out_root = PROJECT_ROOT / args.out_dir
out_root.mkdir(parents=True, exist_ok=True)
for leftover in out_root.glob("*.tmp"):  # lot interrompu lors d'une exécution précédente
    shutil.rmtree(leftover)

files = sorted(RAW_DIR.glob("*.csv"), key=lambda p: int(p.stem.split("_")[-1]))
files = files[: args.n_files]
batches = [files[i:i + args.batch_size] for i in range(0, len(files), args.batch_size)]
print(f"{len(files)} fichiers, {len(batches)} lots -> {out_root}")


def clean_batch(spark, batch_files):
    raw = spark.read.csv([f.as_uri() for f in batch_files], header=True, schema=RAW_SCHEMA)
    return (
        raw
        .withColumn("kwh", F.expr("try_cast(trim(kwh_raw) AS DOUBLE)"))
        .withColumn("ts", F.expr(f"try_to_timestamp(datetime_raw, '{TS_FORMAT}')"))
        .filter(F.col("kwh").isNotNull() & F.col("ts").isNotNull())
        .filter(F.minute("ts").isin(0, 30))
        .select("lcl_id", F.col("tariff_type").alias("tariff"), "ts", "kwh")
        .dropDuplicates(["lcl_id", "ts"])
    )


t_start = time.time()
spark = get_spark("clean-to-parquet", shuffle_partitions=32)
for i, batch in enumerate(batches):
    final = out_root / f"batch_{i:03d}"
    tmp = out_root / f"batch_{i:03d}.tmp"
    if final.exists():
        print(f"Lot {i + 1}/{len(batches)} déjà fait, ignoré")
        continue
    t0 = time.time()
    clean_batch(spark, batch).coalesce(4).write.mode("overwrite").parquet(tmp.as_uri())
    shutil.move(str(tmp), str(final))
    n = spark.read.parquet(final.as_uri()).count()
    print(f"Lot {i + 1}/{len(batches)} ({batch[0].name} -> {batch[-1].name}) : "
          f"{n} lignes, {round(time.time() - t0)} s")

total = spark.read.parquet(out_root.as_uri() + "/batch_*").count()
print("\nTotal lignes nettoyées :", total)
print("Durée totale (s)       :", round(time.time() - t_start))
spark.stop()

