"""Controle qualite Great Expectations a l'entree de Silver, sur un mois.

Usage :
  python -u src\data_quality\gx_validate_silver.py --month 2013-06
  python -u src\data_quality\gx_validate_silver.py --month 2013-06 --inject-bad
Le mode --inject-bad ajoute des lignes volontairement fausses : c'est une SIMULATION, destinee a
prouver que le controle detecte les erreurs. Code de sortie 1 si le controle echoue (hors simulation).
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")  # pas d'envoi de statistiques d'usage

import great_expectations as gx
from great_expectations import expectations as gxe
from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser()
parser.add_argument("--month", default="2013-06",
                    help="Mois yyyy-MM a valider, ou ALL pour valider la table complete.")
parser.add_argument("--silver-dir", default=r"data\lakehouse\silver\readings")
parser.add_argument("--out-json", default=None)
parser.add_argument("--inject-bad", action="store_true")
args = parser.parse_args()

t0 = time.time()
spark = get_spark("gx-validate-silver", driver_memory="3g", shuffle_partitions=8)
df = spark.read.format("delta").load((PROJECT_ROOT / args.silver_dir).as_uri())
if args.month != "ALL":
    df = df.filter(F.col("month") == args.month)
df = df.withColumn("minute", F.minute("ts")).withColumn("second", F.second("ts"))
if args.inject_bad:
    bad = (
        df.limit(3)
        .withColumn("lcl_id", F.lit("BADID"))
        .withColumn("tariff", F.lit("X"))
        .withColumn("kwh", F.lit(-1.0))
        .withColumn("minute", F.lit(15))
    )
    dup = df.limit(1)  # copie exacte d'une ligne existante : doublon (lcl_id, ts)
    df = df.unionByName(bad).unionByName(dup)
    print("## SIMULATION : 3 lignes fausses et 1 doublon injectes (pour tester le controle)")

context = gx.get_context(mode="ephemeral")
source = context.data_sources.add_spark(name="silver_spark")
asset = source.add_dataframe_asset(name="silver_month")
batch_def = asset.add_batch_definition_whole_dataframe("whole_month")

suite = gx.ExpectationSuite(name="silver_entry_suite")
for exp in [
    gxe.ExpectTableRowCountToBeBetween(min_value=1),
    gxe.ExpectColumnValuesToNotBeNull(column="lcl_id"),
    gxe.ExpectColumnValuesToMatchRegex(column="lcl_id", regex=r"^MAC\d{6}$"),
    gxe.ExpectColumnValuesToBeInSet(column="tariff", value_set=["Std", "ToU"]),
    gxe.ExpectColumnValuesToNotBeNull(column="ts"),
    gxe.ExpectColumnValuesToBeInSet(column="minute", value_set=[0, 30]),
    gxe.ExpectColumnValuesToBeInSet(column="second", value_set=[0]),
    gxe.ExpectColumnValuesToNotBeNull(column="kwh"),
    gxe.ExpectColumnValuesToBeBetween(column="kwh", min_value=0, max_value=15),
    gxe.ExpectCompoundColumnsToBeUnique(column_list=["lcl_id", "ts"]),
    (gxe.ExpectColumnValuesToMatchRegex(column="month", regex=r"^\d{4}-\d{2}$")
     if args.month == "ALL"
     else gxe.ExpectColumnValuesToBeInSet(column="month", value_set=[args.month])),
]:
    suite.add_expectation(exp)
suite = context.suites.add(suite)
vdef = context.validation_definitions.add(
    gx.ValidationDefinition(name="silver_validation", data=batch_def, suite=suite)
)
result = vdef.run(batch_parameters={"dataframe": df})

rows = []
for r in result.results:
    cfg = r.expectation_config
    col = cfg.kwargs.get("column", cfg.kwargs.get("column_list"))
    res = r.result or {}
    rows.append({
        "expectation": cfg.type, "column": col, "success": bool(r.success),
        "unexpected_count": res.get("unexpected_count"), "element_count": res.get("element_count"),
    })
    print(f"## {'OK  ' if r.success else 'ECHEC'}  {cfg.type}  {col}  "
          f"(anormaux : {res.get('unexpected_count')} / {res.get('element_count')})")

out = (
    PROJECT_ROOT / args.out_json
    if args.out_json
    else PROJECT_ROOT / "reports" / "quality" / (
        f"gx_silver_{args.month}{'_inject_bad' if args.inject_bad else ''}.json"
    )
)
out.write_text(json.dumps({"month": args.month, "simulation_inject_bad": args.inject_bad,
                           "success": bool(result.success), "results": rows},
                          indent=2, default=str), encoding="utf-8")
print(f"## RESULTAT GLOBAL : {'SUCCES' if result.success else 'ECHEC'} | duree {round(time.time() - t0)} s | {out}")
spark.stop()
if args.inject_bad:
    print("## (simulation : un ECHEC est le resultat attendu)")
    sys.exit(0)
sys.exit(0 if result.success else 1)
