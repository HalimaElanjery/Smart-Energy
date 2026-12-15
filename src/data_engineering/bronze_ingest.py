"""Couche Bronze : CSV bruts -> table Delta, sans perte, avec source et horodatage d'ingestion.

Aucune transformation : colonnes en texte, 'Null' et doublons conservés.
Reprise possible : un lot déjà présent dans la table est ignoré.

Usage : python src\data_engineering\bronze_ingest.py --n-files 10 --out-dir data\lakehouse_test\bronze\readings
"""
import argparse
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / "lcl" / "partitioned"
SOURCE_SYSTEM = "LCL_UKPN_csv"

RAW_SCHEMA = StructType([
    StructField("lcl_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("datetime_raw", StringType()),
    StructField("kwh_raw", StringType()),
])

parser = argparse.ArgumentParser()
parser.add_argument("--n-files", type=int, default=168)
parser.add_argument("--batch-size", type=int, default=10)
parser.add_argument("--out-dir", default=r"data\lakehouse\bronze\readings")
args = parser.parse_args()

files = sorted(RAW_DIR.glob("*.csv"), key=lambda p: int(p.stem.split("_")[-1]))[: args.n_files]
batches = [files[i:i + args.batch_size] for i in range(0, len(files), args.batch_size)]
out = PROJECT_ROOT / args.out_dir
out.parent.mkdir(parents=True, exist_ok=True)
uri = out.as_uri()
print(f"{len(files)} fichiers, {len(batches)} lots -> {out}")

t_start = time.time()
spark = get_spark("bronze-ingest", driver_memory="4g")
for i, batch in enumerate(batches):
    if DeltaTable.isDeltaTable(spark, uri):
        already = spark.read.format("delta").load(uri).filter(F.col("batch_id") == i).limit(1).count()
        if already > 0:
            print(f"Lot {i + 1}/{len(batches)} déjà présent, ignoré")
            continue
    t0 = time.time()
    df = (
        spark.read.csv([f.as_uri() for f in batch], header=True, schema=RAW_SCHEMA)
        .withColumn("source_file", F.col("_metadata.file_name"))
        .withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("batch_id", F.lit(i))
        .withColumn("ingested_at", F.current_timestamp())
    )
    df.coalesce(4).write.format("delta").mode("append").save(uri)
    n = spark.read.format("delta").load(uri).filter(F.col("batch_id") == i).count()
    print(f"Lot {i + 1}/{len(batches)} ({batch[0].name} -> {batch[-1].name}) : "
          f"{n} lignes, {round(time.time() - t0)} s")

print("\nTotal lignes Bronze :", spark.read.format("delta").load(uri).count())
print("Durée totale (s)    :", round(time.time() - t_start))
spark.stop()



