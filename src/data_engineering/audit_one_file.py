"""Audit brut d'un seul fichier CSV. Rien n'est sauvegardé."""
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV = PROJECT_ROOT / "data" / "raw" / "lcl" / "partitioned" / "LCL-June2015v2_0.csv"

# Tout en texte : on veut voir les valeurs brutes avant de décider quoi nettoyer.
RAW_SCHEMA = StructType([
    StructField("lcl_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("datetime_raw", StringType()),
    StructField("kwh_raw", StringType()),
])

spark = get_spark("audit-un-fichier")
print("Mode ANSI :", spark.conf.get("spark.sql.ansi.enabled"))

raw = spark.read.csv(CSV.as_uri(), header=True, schema=RAW_SCHEMA)

# try_cast / try_to_timestamp renvoient NULL au lieu de planter si la valeur est invalide.
df = (
    raw
    .withColumn("kwh", F.expr("try_cast(trim(kwh_raw) AS DOUBLE)"))
    .withColumn("ts", F.expr("try_to_timestamp(datetime_raw, 'yyyy-MM-dd HH:mm:ss.SSSSSSS')"))
    .cache()
)

print("\n=== 1. Nombre de lignes ===")
print(df.count())

print("\n=== 2. Aperçu (valeurs brutes) ===")
df.select("lcl_id", "tariff_type", "datetime_raw", "kwh_raw").show(5, truncate=False)

print("\n=== 3. Répartition par type de tarif ===")
df.groupBy("tariff_type").count().show()

print("\n=== 4. Foyers ===")
df.agg(F.countDistinct("lcl_id").alias("nb_foyers")).show()

print("\n=== 5. Valeurs kWh non convertibles en nombre ===")
df.filter(F.col("kwh").isNull()).groupBy("kwh_raw").count().show(truncate=False)

print("\n=== 6. Statistiques kWh (valeurs valides) ===")
df.agg(
    F.min("kwh").alias("min"),
    F.max("kwh").alias("max"),
    F.round(F.mean("kwh"), 4).alias("moyenne"),
    F.sum(F.when(F.col("kwh") < 0, 1).otherwise(0)).alias("nb_negatifs"),
).show()

print("\n=== 7. Horodatages ===")
df.agg(
    F.sum(F.when(F.col("ts").isNull(), 1).otherwise(0)).alias("ts_invalides"),
    F.min("ts").alias("date_min"),
    F.max("ts").alias("date_max"),
).show(truncate=False)

print("\n=== 8. Lignes hors pas de 30 min (minute différente de 0 ou 30) ===")
print(df.filter(~F.minute("ts").isin(0, 30)).count())

print("\n=== 9. Doublons (même foyer + même horodatage) ===")
print(df.groupBy("lcl_id", "datetime_raw").count().filter("count > 1").count())

print("\n=== 10. Lignes par foyer (min / médiane / max) ===")
per_hh = df.groupBy("lcl_id").count()
per_hh.agg(
    F.min("count").alias("min"),
    F.expr("percentile_approx(count, 0.5)").alias("mediane"),
    F.max("count").alias("max"),
).show()

spark.stop()

