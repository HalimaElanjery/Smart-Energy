"""Verifie la couche Silver : schema, valeurs, doublons, comparaison avec le Parquet deja valide."""
import argparse
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser()
parser.add_argument("--dir", default=r"data\lakehouse\silver\readings")
parser.add_argument("--compare-parquet", default=None)
parser.add_argument("--check-duplicates", action="store_true")
args = parser.parse_args()
uri = (PROJECT_ROOT / args.dir).as_uri()

spark = get_spark("verify-silver", driver_memory="4g", shuffle_partitions=16)
silver = spark.read.format("delta").load(uri)
silver.printSchema()

n = silver.count()
print("## Lignes                       :", n)
print("## Foyers                       :", silver.select("lcl_id").distinct().count())
print("## kWh NULL                     :", silver.filter(F.col("kwh").isNull()).count())
print("## Horodatage NULL              :", silver.filter(F.col("ts").isNull()).count())
print("## Minute hors {0,30}           :", silver.filter(~F.minute("ts").isin(0, 30)).count())
print("## Secondes differentes de 0    :", silver.filter(F.second("ts") != 0).count())
print("## kWh negatifs                 :", silver.filter(F.col("kwh") < 0).count())
if args.check_duplicates:
    print("## Doublons (foyer, horodatage) :", n - silver.select("lcl_id", "ts").distinct().count())
p = silver.agg(
    F.date_format(F.min("ts"), "yyyy-MM-dd HH:mm:ss"),
    F.date_format(F.max("ts"), "yyyy-MM-dd HH:mm:ss"),
    F.min("kwh"), F.max("kwh"),
).collect()[0]
print("## Periode (UTC, cote Spark)    :", p[0], "->", p[1])
print("## kWh min / max                :", p[2], "/", p[3])
print("## Mois (partitions)            :", silver.select("month").distinct().count())
print("## Fichiers de donnees          :", len(silver.inputFiles()))
silver.groupBy("tariff").agg(
    F.countDistinct("lcl_id").alias("foyers"), F.count("*").alias("lignes")).show()

if args.compare_parquet:
    old_uri = (PROJECT_ROOT / args.compare_parquet).as_uri() + "/batch_*"

    def fingerprint(df):
        key = F.concat_ws("|", F.col("lcl_id"), F.col("tariff"),
                          F.unix_timestamp("ts").cast("string"), F.col("kwh").cast("string"))
        return tuple(df.agg(F.count("*"), F.sum(F.crc32(key))).collect()[0])

    fs, fo = fingerprint(silver), fingerprint(spark.read.parquet(old_uri))
    print("## Empreinte Silver             :", fs)
    print("## Empreinte Parquet valide     :", fo)
    print("## Comparaison                  :", "IDENTIQUE" if fs == fo else "DIFFERENT")

DeltaTable.forPath(spark, uri).history().select("version", "operation").show()
spark.stop()

