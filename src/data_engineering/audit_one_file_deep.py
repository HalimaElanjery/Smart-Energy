"""Audit approfondi d'un fichier : Null, lignes hors grille, doublons, trous."""
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV = PROJECT_ROOT / "data" / "raw" / "lcl" / "partitioned" / "LCL-June2015v2_0.csv"

RAW_SCHEMA = StructType([
    StructField("lcl_id", StringType()),
    StructField("tariff_type", StringType()),
    StructField("datetime_raw", StringType()),
    StructField("kwh_raw", StringType()),
])

spark = get_spark("audit-approfondi")
raw = spark.read.csv(CSV.as_uri(), header=True, schema=RAW_SCHEMA)
df = (
    raw
    .withColumn("kwh", F.expr("try_cast(trim(kwh_raw) AS DOUBLE)"))
    .withColumn("ts", F.expr("try_to_timestamp(datetime_raw, 'yyyy-MM-dd HH:mm:ss.SSSSSSS')"))
    .withColumn("on_grid", F.minute("ts").isin(0, 30))
    .cache()
)

# ---------------------------------------------------------------- A
print("\n=== A1. Lignes kWh Null : sont-elles hors grille ? ===")
nulls = df.filter(F.col("kwh").isNull())
print("Lignes kWh Null            :", nulls.count())
print("  dont hors grille 30 min  :", nulls.filter(~F.col("on_grid")).count())

print("\n=== A2. Exemples de lignes hors grille ===")
off = df.filter(~F.col("on_grid"))
off.select("lcl_id", "datetime_raw", "kwh_raw").show(10, truncate=False)
print("Hors grille avec kWh valide :", off.filter(F.col("kwh").isNotNull()).count())

# ---------------------------------------------------------------- B
print("\n=== B1. Doublons : combien de lignes par clé, combien de valeurs distinctes ===")
dup_keys = (
    df.groupBy("lcl_id", "datetime_raw")
    .agg(F.count("*").alias("n"), F.countDistinct("kwh_raw").alias("valeurs_distinctes"))
    .filter("n > 1")
    .cache()
)
print("Clés dupliquées :", dup_keys.count())
dup_keys.groupBy("n", "valeurs_distinctes").count().orderBy("n", "valeurs_distinctes").show()

print("\n=== B2. Dates des doublons (top 10) ===")
(dup_keys.withColumn("jour", F.substring("datetime_raw", 1, 10))
    .groupBy("jour").count().orderBy(F.desc("count")).show(10))

print("\n=== B3. Foyers concernés (top 10) ===")
dup_keys.groupBy("lcl_id").count().orderBy(F.desc("count")).show(10)

print("\n=== B4. Exemples de lignes dupliquées ===")
ex = dup_keys.orderBy("lcl_id", "datetime_raw").limit(4).select("lcl_id", "datetime_raw")
(df.join(ex, ["lcl_id", "datetime_raw"])
   .select("lcl_id", "datetime_raw", "kwh_raw")
   .orderBy("lcl_id", "datetime_raw")
   .show(12, truncate=False))

# ---------------------------------------------------------------- C
print("\n=== C. Couverture temporelle par foyer (grille de 30 min uniquement) ===")
cov = (
    df.filter(F.col("on_grid"))
    .groupBy("lcl_id")
    .agg(
        F.min("ts").alias("debut"),
        F.max("ts").alias("fin"),
        F.countDistinct("ts").alias("nb_ts_distincts"),
    )
    .withColumn(
        "nb_attendu",
        ((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 1800 + 1).cast("long"),
    )
    .withColumn("manquants", F.col("nb_attendu") - F.col("nb_ts_distincts"))
    .cache()
)
cov.orderBy("lcl_id").show(40, truncate=False)

tot = cov.agg(F.sum("manquants").alias("m"), F.sum("nb_attendu").alias("a")).collect()[0]
print(f"Demi-heures manquantes : {tot['m']} sur {tot['a']} attendues "
      f"({100 * tot['m'] / tot['a']:.3f} %)")

spark.stop()
