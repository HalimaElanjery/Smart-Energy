"""Test du fuseau des horodatages : profil journalier hiver vs ete (Std, jours de semaine)."""
from pathlib import Path

import numpy as np
from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
uri = (PROJECT_ROOT / "data" / "lakehouse" / "silver" / "readings").as_uri()

spark = get_spark("check-timezone", driver_memory="4g", shuffle_partitions=16)
df = (
    spark.read.format("delta").load(uri)
    .filter(F.col("tariff") == "Std")
    .filter(F.dayofweek("ts").between(2, 6))  # lundi a vendredi
    .withColumn("slot", F.hour("ts") * 2 + (F.minute("ts") / 30).cast("int"))
)


def profile(months):
    rows = (
        df.filter(F.col("month").isin(*months))
        .groupBy("slot").agg(F.avg("kwh").alias("kwh"))
        .orderBy("slot").collect()
    )
    return np.array([r["kwh"] for r in rows])


winter = profile(["2012-12", "2013-01", "2013-02"])
summer = profile(["2013-06", "2013-07", "2013-08"])
spark.stop()

assert len(winter) == 48 and len(summer) == 48, "il manque des creneaux"
wn, sn = winter / winter.mean(), summer / summer.mean()  # on compare les formes, pas les niveaux


def hhmm(slot):
    return f"{slot // 2:02d}:{30 * (slot % 2):02d}"


print("\n## creneau  hiver  ete   (kWh moyens, ts tel que stocke)")
for s in range(48):
    print(f"## {hhmm(s)}   {winter[s]:.3f}  {summer[s]:.3f}")

print("\n## Creneau du pic du soir (16:00-23:00)  hiver :", hhmm(32 + int(np.argmax(winter[32:46]))),
      "| ete :", hhmm(32 + int(np.argmax(summer[32:46]))))
print("## Creneau du creux de nuit (00:00-06:00) hiver :", hhmm(int(np.argmin(winter[0:12]))),
      "| ete :", hhmm(int(np.argmin(summer[0:12]))))

errors = {k: float(np.mean((wn - np.roll(sn, k)) ** 2)) for k in range(-6, 7)}
best = min(errors, key=errors.get)
print("\n## Erreur selon le decalage (en demi-heures) appliqué au profil d'ete :")
for k in sorted(errors):
    print(f"##   decalage {k:+d} : {errors[k]:.5f}")
print(f"\n## Meilleur decalage : {best:+d} demi-heure(s)")
print("## Lecture : 0 = les horodatages semblent deja en heure locale ; +2 = ete en avance d'1 h, "
      "ce qui evoque de l'UTC.")
