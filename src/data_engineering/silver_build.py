"""Couche Silver : Bronze (Delta) -> Delta type, nettoye, deduplique, partitionne par mois.

Regles (issues de l'audit des 168 fichiers) :
  1. kWh : trim puis conversion en nombre ; le texte 'Null' devient NULL, ligne supprimee
  2. horodatage parse avec un format explicite
  3. lignes hors grille de 30 minutes supprimees
  4. doublons (foyer, horodatage) : une seule ligne gardee
  5. aucune imputation
Traitement par tranches de foyers (un foyer n'est jamais coupe : deduplication exacte).
Reprise possible : une tranche deja ecrite est ignoree.
"""
import argparse
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
TS_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSSS"

parser = argparse.ArgumentParser()
parser.add_argument("--bronze-dir", default=r"data\lakehouse\bronze\readings")
parser.add_argument("--out-dir", default=r"data\lakehouse\silver\readings")
parser.add_argument("--households-per-tranche", type=int, default=500)
args = parser.parse_args()

bronze_uri = (PROJECT_ROOT / args.bronze_dir).as_uri()
out = PROJECT_ROOT / args.out_dir
out.parent.mkdir(parents=True, exist_ok=True)
silver_uri = out.as_uri()

t_start = time.time()
spark = get_spark("silver-build", driver_memory="4g", shuffle_partitions=16)
bronze = spark.read.format("delta").load(bronze_uri)

ids = sorted(r[0] for r in bronze.select("lcl_id").distinct().collect())
n = args.households_per_tranche
tranches = [ids[i:i + n] for i in range(0, len(ids), n)]
print(f"## {len(ids)} foyers dans Bronze, {len(tranches)} tranches de {n} foyers")

for k, tr in enumerate(tranches):
    lo, hi = tr[0], tr[-1]
    cond = (F.col("lcl_id") >= lo) & (F.col("lcl_id") <= hi)
    if DeltaTable.isDeltaTable(spark, silver_uri):
        if spark.read.format("delta").load(silver_uri).filter(cond).limit(1).count() > 0:
            print(f"## Tranche {k + 1}/{len(tranches)} ({lo} -> {hi}) deja presente, ignoree")
            continue
    t0 = time.time()
    df = (
        bronze.filter(cond)
        .withColumn("kwh", F.expr("try_cast(trim(kwh_raw) AS DOUBLE)"))
        .withColumn("ts", F.expr(f"try_to_timestamp(datetime_raw, '{TS_FORMAT}')"))
        .filter(F.col("kwh").isNotNull() & F.col("ts").isNotNull())
        .filter(F.minute("ts").isin(0, 30) & (F.second("ts") == 0))
        .select("lcl_id", F.col("tariff_type").alias("tariff"), "ts", "kwh")
        .dropDuplicates(["lcl_id", "ts"])
        .withColumn("month", F.date_format("ts", "yyyy-MM"))
        .withColumn("silver_processed_at", F.current_timestamp())
        .repartition("month")
    )
    df.write.format("delta").mode("append").partitionBy("month").save(silver_uri)
    rows = spark.read.format("delta").load(silver_uri).filter(cond).count()
    print(f"## Tranche {k + 1}/{len(tranches)} ({lo} -> {hi}) : {rows} lignes, {round(time.time() - t0)} s")

print("## Total lignes Silver :", spark.read.format("delta").load(silver_uri).count())
print("## Duree totale (s)    :", round(time.time() - t_start))
spark.stop()

