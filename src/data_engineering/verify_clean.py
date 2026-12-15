"""Vérifie un dossier de Parquet nettoyés : schéma, valeurs, doublons, tarifs, taille."""
import argparse
from pathlib import Path

from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser()
parser.add_argument("--dir", default=r"data\interim\clean_test")
args = parser.parse_args()
path = PROJECT_ROOT / args.dir

spark = get_spark("verify-clean", shuffle_partitions=32)
df = spark.read.parquet(path.as_uri() + "/batch_*")
df.printSchema()

n = df.count()
print("Lignes                         :", n)
print("Foyers                         :", df.select("lcl_id").distinct().count())
print("kWh NULL                       :", df.filter(F.col("kwh").isNull()).count())
print("Horodatage NULL                :", df.filter(F.col("ts").isNull()).count())
print("Minute hors {0,30}             :", df.filter(~F.minute("ts").isin(0, 30)).count())
print("Secondes différentes de 0      :", df.filter(F.second("ts") != 0).count())
print("kWh négatifs                   :", df.filter(F.col("kwh") < 0).count())
print("Doublons (foyer, horodatage)   :", n - df.select("lcl_id", "ts").distinct().count())
print("Période                        :", *df.agg(F.min("ts"), F.max("ts")).collect()[0])
print("kWh min / max                  :", *df.agg(F.min("kwh"), F.max("kwh")).collect()[0])
print("\nPar tarif :")
df.groupBy("tariff").agg(F.countDistinct("lcl_id").alias("foyers"), F.count("*").alias("lignes")).show()

size_mb = sum(f.stat().st_size for f in path.rglob("*.parquet")) / 1e6
print(f"Taille des Parquet sur disque  : {size_mb:.0f} Mo")
spark.stop()

