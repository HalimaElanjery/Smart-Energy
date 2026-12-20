"""Transformations Gold partagees (Batch et Streaming) et fusion Delta idempotente.

Convention temporelle verifiee (logs/verify_ts_convention.log) :
  - spark.sql.session.timeZone = 'UTC'
  - Les horodatages Silver (ts) ne presentent ni saut au passage a l'heure d'ete (2013-03-31 : 48 creneaux)
    ni creneau double a l'heure d'hiver (2013-10-27 : 48 creneaux, 0 doublon). Ils sont en temps continu UTC.
  - Les tables calendaires (daily_consumption, monthly_consumption) conservent le referentiel UTC de Silver
    pour garantir la coherence exacte des sommes avec la colonne de partition month (yyyy-MM).
  - Les profils horaires et indicateurs de pointe (hourly_peak_indicators) convertissent explicitement
    ts vers l'heure locale de Londres via from_utc_timestamp(ts, 'Europe/London').
"""
from typing import Sequence

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

PEAK_HOURS_LONDON = (17, 18, 19, 20)  # 17:00 a 20:59 heure de Londres (pic du soir)

GOLD_KEYS: dict[str, tuple[str, ...]] = {
    "daily_consumption": ("reading_date",),
    "monthly_consumption": ("month",),
    "household_consumption": ("lcl_id", "tariff"),
    "tariff_analysis": ("tariff",),
    "hourly_peak_indicators": ("hour_london", "day_of_week_london", "tariff"),
}


def build_daily_consumption(silver_df: DataFrame, data_source: str) -> DataFrame:
    """Agregation quotidienne (UTC) avec detection des journees partielles (< 48 creneaux)."""
    return (
        silver_df
        .withColumn("reading_date", F.to_date("ts"))
        .groupBy("reading_date")
        .agg(
            F.countDistinct("lcl_id").alias("n_households"),
            F.count("*").alias("n_measures"),
            F.sum("kwh").alias("total_kwh"),
            F.countDistinct("ts").cast("int").alias("n_distinct_slots"),
        )
        .withColumn("avg_kwh_per_measure", F.col("total_kwh") / F.col("n_measures"))
        .withColumn("avg_kwh_per_household", F.col("total_kwh") / F.col("n_households"))
        .withColumn("is_partial_period", F.col("n_distinct_slots") < 48)
        .withColumn("data_source", F.lit(data_source))
        .withColumn("gold_processed_at", F.current_timestamp())
        .orderBy("reading_date")
    )


def build_monthly_consumption(silver_df: DataFrame, data_source: str) -> DataFrame:
    """Agregation mensuelle (partition Silver) avec evolution MoM et detection des mois partiels."""
    w = Window.orderBy("month")
    base = (
        silver_df
        .groupBy("month")
        .agg(
            F.countDistinct("lcl_id").alias("n_households"),
            F.count("*").alias("n_measures"),
            F.sum("kwh").alias("total_kwh"),
            F.countDistinct(F.to_date("ts")).cast("int").alias("n_days_present"),
            F.countDistinct("ts").cast("int").alias("n_distinct_slots"),
        )
        .withColumn(
            "expected_days_in_month",
            F.dayofmonth(F.last_day(F.to_date(F.concat(F.col("month"), F.lit("-01"))))),
        )
        .withColumn("expected_slots_in_month", F.col("expected_days_in_month") * F.lit(48))
        .withColumn("is_partial_period", F.col("n_distinct_slots") < F.col("expected_slots_in_month"))
        .withColumn("avg_kwh_per_measure", F.col("total_kwh") / F.col("n_measures"))
        .withColumn("avg_kwh_per_household", F.col("total_kwh") / F.col("n_households"))
        .withColumn("prev_month_total_kwh", F.lag("total_kwh").over(w))
        .withColumn(
            "mom_pct_change",
            F.when(
                F.col("prev_month_total_kwh").isNotNull() & (F.col("prev_month_total_kwh") > 0),
                ((F.col("total_kwh") - F.col("prev_month_total_kwh")) / F.col("prev_month_total_kwh")) * 100.0,
            ),
        )
        .withColumn("data_source", F.lit(data_source))
        .withColumn("gold_processed_at", F.current_timestamp())
        .orderBy("month")
    )
    return base


def build_household_consumption(silver_df: DataFrame, data_source: str) -> DataFrame:
    """Agregation par foyer et tarif avec couverture temporelle et detection des trous."""
    return (
        silver_df
        .groupBy("lcl_id", "tariff")
        .agg(
            F.count("*").alias("n_measures"),
            F.sum("kwh").alias("total_kwh"),
            F.max("kwh").alias("max_kwh"),
            F.min("ts").alias("first_ts"),
            F.max("ts").alias("last_ts"),
        )
        .withColumn("avg_kwh_per_measure", F.col("total_kwh") / F.col("n_measures"))
        .withColumn(
            "expected_slots",
            (((F.unix_timestamp("last_ts") - F.unix_timestamp("first_ts")) / F.lit(1800)).cast("long") + F.lit(1)),
        )
        .withColumn("completeness_pct", (F.col("n_measures") * F.lit(100.0)) / F.col("expected_slots"))
        .withColumn("is_partial_period", F.col("n_measures") < F.col("expected_slots"))
        .withColumn("data_source", F.lit(data_source))
        .withColumn("gold_processed_at", F.current_timestamp())
        .orderBy("lcl_id", "tariff")
    )


def build_tariff_analysis(silver_df: DataFrame, data_source: str) -> DataFrame:
    """Comparaison globale des tarifs Std et ToU (moyennes calculees depuis sommes / effectifs)."""
    return (
        silver_df
        .groupBy("tariff")
        .agg(
            F.countDistinct("lcl_id").alias("n_households"),
            F.count("*").alias("n_measures"),
            F.sum("kwh").alias("total_kwh"),
            F.max("kwh").alias("max_kwh"),
        )
        .withColumn("avg_kwh_per_measure", F.col("total_kwh") / F.col("n_measures"))
        .withColumn("avg_kwh_per_household", F.col("total_kwh") / F.col("n_households"))
        .withColumn("data_source", F.lit(data_source))
        .withColumn("gold_processed_at", F.current_timestamp())
        .orderBy("tariff")
    )


def build_hourly_peak_indicators(silver_df: DataFrame, data_source: str) -> DataFrame:
    """Cube heure (Europe/London) x jour de semaine (1=Lun..7=Dim) x tarif et part de pointe (17h-20h59)."""
    w_tariff = Window.partitionBy("tariff")
    with_london = (
        silver_df
        .withColumn("ts_london", F.from_utc_timestamp("ts", "Europe/London"))
        .withColumn("hour_london", F.hour("ts_london").cast("int"))
        .withColumn("day_of_week_london", (((F.dayofweek("ts_london") + F.lit(5)) % F.lit(7)) + F.lit(1)).cast("int"))
    )
    agg = (
        with_london
        .groupBy("hour_london", "day_of_week_london", "tariff")
        .agg(
            F.countDistinct("lcl_id").alias("n_households"),
            F.count("*").alias("n_measures"),
            F.sum("kwh").alias("total_kwh"),
            F.max("kwh").alias("max_kwh"),
        )
        .withColumn("avg_kwh_per_measure", F.col("total_kwh") / F.col("n_measures"))
        .withColumn("is_weekend", F.col("day_of_week_london") >= 6)
        .withColumn("is_peak_window", F.col("hour_london").isin(*PEAK_HOURS_LONDON))
        .withColumn("tariff_total_kwh", F.sum("total_kwh").over(w_tariff))
        .withColumn("share_of_tariff_kwh_pct", (F.col("total_kwh") * F.lit(100.0)) / F.col("tariff_total_kwh"))
        .withColumn(
            "peak_kwh_share_in_tariff_pct",
            (F.sum(F.when(F.col("is_peak_window"), F.col("total_kwh")).otherwise(F.lit(0.0))).over(w_tariff) * F.lit(100.0))
            / F.col("tariff_total_kwh"),
        )
        .drop("tariff_total_kwh")
        .withColumn("data_source", F.lit(data_source))
        .withColumn("gold_processed_at", F.current_timestamp())
        .orderBy("tariff", "day_of_week_london", "hour_london")
    )
    return agg


GOLD_BUILDERS = {
    "daily_consumption": build_daily_consumption,
    "monthly_consumption": build_monthly_consumption,
    "household_consumption": build_household_consumption,
    "tariff_analysis": build_tariff_analysis,
    "hourly_peak_indicators": build_hourly_peak_indicators,
}


def merge_gold_table(spark: SparkSession, df: DataFrame, out_uri: str, key_cols: Sequence[str]) -> str:
    """Cree la table Delta Gold si absente, ou fusionne de facon idempotente sur les cles naturelles."""
    if not DeltaTable.isDeltaTable(spark, out_uri):
        df.write.format("delta").mode("append").save(out_uri)
        return "WRITE"
    cond = " AND ".join(f"t.{c} = s.{c}" for c in key_cols)
    dt = DeltaTable.forPath(spark, out_uri)
    (
        dt.alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    return "MERGE"
