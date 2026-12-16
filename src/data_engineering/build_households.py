"""Construit le referentiel des foyers (5 561 lignes) depuis Silver, pour PostgreSQL (source du CDC)."""
from pathlib import Path

from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
uri = (PROJECT_ROOT / "data" / "lakehouse" / "silver" / "readings").as_uri()
out = PROJECT_ROOT / "data" / "interim" / "households.csv"
out.parent.mkdir(parents=True, exist_ok=True)

spark = get_spark("build-households", driver_memory="4g", shuffle_partitions=8)
hh = (
    spark.read.format("delta").load(uri)
    .groupBy("lcl_id", "tariff")
    .agg(
        F.date_format(F.min("ts"), "yyyy-MM-dd HH:mm:ss").alias("first_reading_utc"),
        F.date_format(F.max("ts"), "yyyy-MM-dd HH:mm:ss").alias("last_reading_utc"),
        F.count("*").alias("n_readings"),
    )
    .orderBy("lcl_id")
)
pdf = hh.toPandas()
spark.stop()
pdf.to_csv(out, index=False)
print("## foyers :", len(pdf), "| tarifs :", pdf["tariff"].value_counts().to_dict(),
      "| lignes :", int(pdf["n_readings"].sum()), "| doublons d'identifiant :", int(pdf["lcl_id"].duplicated().sum()))
print("## fichier :", out)
