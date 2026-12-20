"""Module commun de transformation Silver (partage entre la voie Batch et la voie Streaming).

Evite toute duplication de logique metier dans l'architecture Lambda.
Regles exactes issues de l'audit des 168 CSV :
  1. kWh : trim puis conversion en double (try_cast) ; 'Null' et valeurs invalides deviennent NULL et sont ecartes
  2. Horodatage : parsing explicite yyyy-MM-dd HH:mm:ss.SSSSSSS (try_to_timestamp)
  3. Grille : conservation stricte des minutes {0, 30} et secondes == 0
  4. Deduplication : une seule ligne par (lcl_id, ts)
  5. Aucune imputation des demi-heures manquantes
  6. Enrichissement : colonne de partition month (yyyy-MM) et horodatage silver_processed_at
"""
from typing import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

TS_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSSS"


def clean_readings(df: DataFrame, extra_cols: Sequence[str] | None = None) -> DataFrame:
    """Applique les regles Silver communes a un DataFrame Bronze (batch ou micro-lot streaming)."""
    select_cols = [
        F.col("lcl_id"),
        F.col("tariff_type").alias("tariff"),
        F.col("ts"),
        F.col("kwh"),
    ]
    if extra_cols:
        select_cols.extend(F.col(c) for c in extra_cols)

    return (
        df
        .withColumn("kwh", F.expr("try_cast(trim(kwh_raw) AS DOUBLE)"))
        .withColumn("ts", F.expr(f"try_to_timestamp(datetime_raw, '{TS_FORMAT}')"))
        .filter(F.col("kwh").isNotNull() & F.col("ts").isNotNull())
        .filter(F.minute("ts").isin(0, 30) & (F.second("ts") == 0))
        .select(*select_cols)
        .dropDuplicates(["lcl_id", "ts"])
        .withColumn("month", F.date_format("ts", "yyyy-MM"))
        .withColumn("silver_processed_at", F.current_timestamp())
    )


def merge_silver_batch(spark: SparkSession, cleaned_df: DataFrame, silver_uri: str) -> None:
    """Ecrit ou fusionne de facon idempotente un micro-lot Silver nettoye sur (lcl_id, ts)."""
    if cleaned_df.isEmpty():
        return
    if not DeltaTable.isDeltaTable(spark, silver_uri):
        (
            cleaned_df.repartition("month")
            .write.format("delta")
            .mode("append")
            .partitionBy("month")
            .save(silver_uri)
        )
        return

    dt = DeltaTable.forPath(spark, silver_uri)
    (
        dt.alias("t")
        .merge(
            cleaned_df.alias("s"),
            "t.lcl_id = s.lcl_id AND t.ts = s.ts AND t.month = s.month",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
