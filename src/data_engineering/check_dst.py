"""Test du fuseau : la nuit du changement d'heure (2013-03-31). Creneaux 00:00-03:00, nombre de foyers."""
from pathlib import Path

from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
uri = (PROJECT_ROOT / "data" / "lakehouse" / "silver" / "readings").as_uri()

spark = get_spark("check-dst", driver_memory="3g", shuffle_partitions=8)
df = (
    spark.read.format("delta").load(uri)
    .filter(F.col("month").isin("2013-03", "2013-04"))
    .withColumn("jour", F.date_format("ts", "yyyy-MM-dd"))
    .withColumn("hhmm", F.date_format("ts", "HH:mm"))
    .filter(F.col("jour").isin("2013-03-30", "2013-03-31", "2013-04-01"))
    .filter(F.col("hhmm").between("00:00", "03:00"))
)
rows = df.groupBy("hhmm", "jour").agg(F.countDistinct("lcl_id").alias("foyers")).collect()
spark.stop()

table = {}
for r in rows:
    table.setdefault(r["hhmm"], {})[r["jour"]] = r["foyers"]

print("\n## creneau   30 mars   31 mars   1er avril   (nombre de foyers avec une mesure)")
for hhmm in sorted(table):
    t = table[hhmm]
    print(f"## {hhmm}     {t.get('2013-03-30', 0):6d}    {t.get('2013-03-31', 0):6d}     {t.get('2013-04-01', 0):6d}")

missing = [h for h in ("01:00", "01:30") if table.get(h, {}).get("2013-03-31", 0) == 0]
print("\n## Creneaux 01:00 et 01:30 absents le 31 mars :", missing if missing else "aucun")
print("## Lecture : 01:00 ET 01:30 absents pour tous les foyers = heure locale de Londres ;")
print("##           tous presents = pas de saut d'horloge (UTC, ou heure fixe).")
