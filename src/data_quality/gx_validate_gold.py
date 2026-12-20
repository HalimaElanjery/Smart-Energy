"""Validation Great Expectations des 10 tables Gold (5 Batch + 5 Streaming) et test negatif controle.

N'altere aucune table Delta existante. Le test negatif s'execute sur une copie temporaire
de gold/stream/tariff_analysis dans data/interim/gold_tmp_gx_bad/tariff_analysis.

Usage :
  python -u src\data_quality\gx_validate_gold.py
"""
import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")

import great_expectations as gx
from great_expectations import expectations as gxe
from pyspark.sql import DataFrame, functions as F

from src.data_engineering.gold_transforms import GOLD_KEYS, PEAK_HOURS_LONDON
from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ABS_TOL = 1e-6
REL_TOL = 1e-9


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--gold-dir", default=r"data\lakehouse\gold")
    p.add_argument("--silver-batch-dir", default=r"data\lakehouse\silver\readings")
    p.add_argument("--silver-stream-dir", default=r"data\lakehouse\silver\readings_stream")
    p.add_argument("--out-json", default=r"reports\quality\gold_gx_validation.json")
    p.add_argument("--out-md", default=r"reports\quality\gold_gx_validation.md")
    return p.parse_args()


def enrich_for_gx(name: str, df: DataFrame) -> DataFrame:
    """Ajoute en memoire uniquement des colonnes d'assertion derivees pour Great Expectations."""
    out = df.withColumn(
        "avg_formula_err",
        F.when(F.col("n_measures") > 0, F.abs(F.col("avg_kwh_per_measure") - (F.col("total_kwh") / F.col("n_measures"))))
        .otherwise(F.lit(999.0)),
    )
    if name == "daily_consumption":
        out = (
            out
            .withColumn("reading_date_str", F.date_format("reading_date", "yyyy-MM-dd"))
            .withColumn("partial_ok", F.col("is_partial_period") == (F.col("n_distinct_slots") < 48))
            .withColumn("date_range_ok", (F.col("reading_date_str") >= "2011-11-23") & (F.col("reading_date_str") <= "2014-02-28"))
        )
    elif name == "monthly_consumption":
        out = (
            out
            .withColumn("expected_slots_ok", F.col("expected_slots_in_month") == (F.col("expected_days_in_month") * 48))
            .withColumn("partial_ok", F.col("is_partial_period") == (F.col("n_distinct_slots") < F.col("expected_slots_in_month")))
        )
    elif name == "hourly_peak_indicators":
        out = (
            out
            .withColumn("weekend_ok", F.col("is_weekend") == (F.col("day_of_week_london") >= 6))
            .withColumn("peak_ok", F.col("is_peak_window") == F.col("hour_london").isin(*PEAK_HOURS_LONDON))
        )
    return out


def build_expectations(name: str, expected_source: str, ref_measures: int, ref_kwh: float) -> list:
    keys = list(GOLD_KEYS[name])
    kwh_tol = max(ABS_TOL, REL_TOL * abs(ref_kwh))

    exps = [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        *(gxe.ExpectColumnValuesToNotBeNull(column=k) for k in keys),
        (
            gxe.ExpectColumnValuesToBeUnique(column=keys[0])
            if len(keys) == 1
            else gxe.ExpectCompoundColumnsToBeUnique(column_list=keys)
        ),
        gxe.ExpectColumnValuesToBeOfType(column="n_measures", type_="LongType"),
        gxe.ExpectColumnValuesToBeOfType(column="total_kwh", type_="DoubleType"),
        gxe.ExpectColumnValuesToBeOfType(column="avg_kwh_per_measure", type_="DoubleType"),
        gxe.ExpectColumnValuesToBeBetween(column="n_measures", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="total_kwh", min_value=0.0),
        gxe.ExpectColumnValuesToBeBetween(column="avg_kwh_per_measure", min_value=0.0),
        gxe.ExpectColumnValuesToBeBetween(column="avg_formula_err", min_value=0.0, max_value=1e-12),
        gxe.ExpectColumnSumToBeBetween(column="n_measures", min_value=ref_measures, max_value=ref_measures),
        gxe.ExpectColumnSumToBeBetween(column="total_kwh", min_value=ref_kwh - kwh_tol, max_value=ref_kwh + kwh_tol),
        gxe.ExpectColumnValuesToBeInSet(column="data_source", value_set=[expected_source]),
    ]

    if name == "daily_consumption":
        exps.extend([
            gxe.ExpectColumnValuesToBeOfType(column="reading_date", type_="DateType"),
            gxe.ExpectColumnValuesToBeBetween(column="n_households", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(column="n_distinct_slots", min_value=1, max_value=48),
            gxe.ExpectColumnValuesToMatchRegex(column="reading_date_str", regex=r"^\d{4}-\d{2}-\d{2}$"),
            gxe.ExpectColumnValuesToBeInSet(column="date_range_ok", value_set=[True]),
            gxe.ExpectColumnValuesToBeInSet(column="partial_ok", value_set=[True]),
        ])
    elif name == "monthly_consumption":
        exps.extend([
            gxe.ExpectColumnValuesToBeOfType(column="month", type_="StringType"),
            gxe.ExpectColumnValuesToMatchRegex(column="month", regex=r"^\d{4}-\d{2}$"),
            gxe.ExpectColumnValuesToBeBetween(column="n_households", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(column="n_days_present", min_value=1, max_value=31),
            gxe.ExpectColumnValuesToBeBetween(column="expected_days_in_month", min_value=28, max_value=31),
            gxe.ExpectColumnValuesToBeInSet(column="expected_slots_ok", value_set=[True]),
            gxe.ExpectColumnValuesToBeInSet(column="partial_ok", value_set=[True]),
        ])
    elif name == "household_consumption":
        exps.extend([
            gxe.ExpectColumnValuesToBeOfType(column="lcl_id", type_="StringType"),
            gxe.ExpectColumnValuesToMatchRegex(column="lcl_id", regex=r"^MAC\d{6}$"),
            gxe.ExpectColumnValuesToBeInSet(column="tariff", value_set=["Std", "ToU"]),
            gxe.ExpectColumnValuesToBeBetween(column="max_kwh", min_value=0.0, max_value=15.0),
            gxe.ExpectColumnValuesToBeBetween(column="completeness_pct", min_value=0.0, max_value=100.0),
            gxe.ExpectColumnPairValuesAToBeGreaterThanB(column_A="last_ts", column_B="first_ts", or_equal=True),
        ])
    elif name == "tariff_analysis":
        exps.extend([
            gxe.ExpectTableRowCountToBeBetween(min_value=2, max_value=2),
            gxe.ExpectColumnValuesToBeOfType(column="tariff", type_="StringType"),
            gxe.ExpectColumnValuesToBeInSet(column="tariff", value_set=["Std", "ToU"]),
            gxe.ExpectColumnValuesToBeBetween(column="n_households", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(column="avg_kwh_per_household", min_value=0.0),
            gxe.ExpectColumnPairValuesAToBeGreaterThanB(column_A="n_measures", column_B="n_households", or_equal=True),
        ])
    elif name == "hourly_peak_indicators":
        exps.extend([
            gxe.ExpectColumnValuesToBeOfType(column="hour_london", type_="IntegerType"),
            gxe.ExpectColumnValuesToBeOfType(column="day_of_week_london", type_="IntegerType"),
            gxe.ExpectColumnValuesToBeBetween(column="hour_london", min_value=0, max_value=23),
            gxe.ExpectColumnValuesToBeBetween(column="day_of_week_london", min_value=1, max_value=7),
            gxe.ExpectColumnValuesToBeInSet(column="tariff", value_set=["Std", "ToU"]),
            gxe.ExpectColumnValuesToBeBetween(column="share_of_tariff_kwh_pct", min_value=0.0, max_value=100.0),
            gxe.ExpectColumnValuesToBeBetween(column="peak_kwh_share_in_tariff_pct", min_value=0.0, max_value=100.0),
            gxe.ExpectColumnValuesToBeInSet(column="weekend_ok", value_set=[True]),
            gxe.ExpectColumnValuesToBeInSet(column="peak_ok", value_set=[True]),
        ])
    return exps


def run_gx_on_df(context, idx: int, name: str, df: DataFrame, exps: list) -> dict:
    source = context.data_sources.add_spark(name=f"gold_spark_{idx}")
    asset = source.add_dataframe_asset(name=f"asset_{idx}")
    bdef = asset.add_batch_definition_whole_dataframe(f"batch_{idx}")
    suite = gx.ExpectationSuite(name=f"suite_{idx}_{name}")
    for e in exps:
        suite.add_expectation(e)
    suite = context.suites.add(suite)
    vdef = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"vdef_{idx}_{name}", data=bdef, suite=suite)
    )
    res = vdef.run(batch_parameters={"dataframe": df})
    rules = []
    passed = 0
    failed = 0
    for r in res.results:
        cfg = r.expectation_config
        col = cfg.kwargs.get("column", cfg.kwargs.get("column_list"))
        if col is None and "column_A" in cfg.kwargs:
            col = [cfg.kwargs["column_A"], cfg.kwargs["column_B"]]
        ok = bool(r.success)
        if ok:
            passed += 1
        else:
            failed += 1
        rr = r.result or {}
        rules.append({
            "expectation": cfg.type,
            "column": col,
            "success": ok,
            "unexpected_count": rr.get("unexpected_count"),
            "observed_value": rr.get("observed_value"),
            "element_count": rr.get("element_count"),
        })
    return {
        "total_rules": len(rules),
        "passed_rules": passed,
        "failed_rules": failed,
        "status": "PASS" if bool(res.success) else "FAIL",
        "rules": rules,
    }


def render_markdown(report: dict) -> str:
    lines = [
        "# Validation Great Expectations — Couche Gold",
        "",
        f"- **Version Great Expectations** : `{report['gx_version']}`",
        f"- **Verdict global (10 tables)** : **{report['global_status']}**",
        f"- **Test négatif contrôlé (SIMULATION sur copie temporaire)** : **{report['negative_test']['simulation_result']}** ({report['negative_test']['failed_rules']} règles en échec sur {report['negative_test']['total_rules']})",
        "",
        "## 1. Résultats par voie et par table",
        "",
        "| Voie | Table | Règles | Réussies | Échouées | Statut |",
        "|---|---|---:|---:|---:|:---:|",
    ]
    for entry in report["validations"]:
        lines.append(
            f"| {entry['lane']} | `{entry['table']}` | {entry['total_rules']} | "
            f"{entry['passed_rules']} | {entry['failed_rules']} | **{entry['status']}** |"
        )
    lines.extend([
        "",
        "## 2. Test négatif contrôlé (copie temporaire `tariff_analysis`)",
        "",
        "Anomalies injectées dans la copie temporaire (`data/interim/gold_tmp_gx_bad/tariff_analysis`) :",
        "- 1 ligne corrompue (`tariff='BAD'`, `n_measures=-5`, `total_kwh=-10.0`, `avg_kwh_per_measure=99.0`)",
        "- 1 doublon sur `tariff='Std'`",
        "",
        "| Règle déclenchée | Colonne | Anormaux / Observé | Statut attendu |",
        "|---|---|---:|:---:|",
    ])
    for r in report["negative_test"]["rules"]:
        if not r["success"]:
            obs = r["unexpected_count"] if r["unexpected_count"] is not None else r["observed_value"]
            lines.append(f"| `{r['expectation']}` | `{r['column']}` | {obs} | **ECHEC détecté** |")
    return "\n".join(lines) + "\n"


def main():
    args = parse_args()
    t0 = time.time()
    gold_dir = PROJECT_ROOT / args.gold_dir

    spark = get_spark("gx-validate-gold", driver_memory="3g", shuffle_partitions=8)
    context = gx.get_context(mode="ephemeral")

    # References Silver reelles par voie
    sb = spark.read.format("delta").load((PROJECT_ROOT / args.silver_batch_dir).as_uri()).agg(
        F.count("*").alias("n"), F.sum("kwh").alias("k")
    ).collect()[0]
    ss = spark.read.format("delta").load((PROJECT_ROOT / args.silver_stream_dir).as_uri()).agg(
        F.count("*").alias("n"), F.sum("kwh").alias("k")
    ).collect()[0]

    lanes = [
        ("batch", "BATCH", int(sb["n"]), float(sb["k"])),
        ("stream", "REPLAY_SIMULATION", int(ss["n"]), float(ss["k"])),
    ]

    validations = []
    idx = 0
    for lane, src_label, ref_n, ref_k in lanes:
        for name in GOLD_KEYS:
            idx += 1
            t_uri = (gold_dir / lane / name).as_uri()
            raw_df = spark.read.format("delta").load(t_uri)
            enriched = enrich_for_gx(name, raw_df)
            exps = build_expectations(name, src_label, ref_n, ref_k)
            res = run_gx_on_df(context, idx, f"{lane}_{name}", enriched, exps)
            validations.append({"lane": lane, "table": name, **res})
            print(
                f"## [GX {lane:6s}] {name:24s} | regles={res['total_rules']:2d} | "
                f"ok={res['passed_rules']:2d} | echec={res['failed_rules']:2d} | {res['status']}"
            )

    # Test negatif controle sur copie temporaire de gold/stream/tariff_analysis
    tmp_dir = PROJECT_ROOT / "data" / "interim" / "gold_tmp_gx_bad" / "tariff_analysis"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)
    shutil.copytree(gold_dir / "stream" / "tariff_analysis", tmp_dir)

    tmp_df = spark.read.format("delta").load(tmp_dir.as_uri())
    bad_row = (
        tmp_df.limit(1)
        .withColumn("tariff", F.lit("BAD"))
        .withColumn("n_measures", F.lit(-5).cast("long"))
        .withColumn("total_kwh", F.lit(-10.0))
        .withColumn("avg_kwh_per_measure", F.lit(99.0))
        .withColumn("avg_kwh_per_household", F.lit(-1.0))
    )
    dup_row = tmp_df.filter(F.col("tariff") == "Std").limit(1)
    bad_df = enrich_for_gx("tariff_analysis", tmp_df.unionByName(bad_row).unionByName(dup_row))
    bad_exps = build_expectations("tariff_analysis", "REPLAY_SIMULATION", int(ss["n"]), float(ss["k"]))
    neg_res = run_gx_on_df(context, 99, "negative_sim_tariff", bad_df, bad_exps)
    neg_res["simulation_result"] = "ECHEC_DETECTE_ATTENDU" if neg_res["status"] == "FAIL" else "ANOMALIE_NON_DETECTEE"
    print(
        f"## [GX NEGATIF SIMULATION] tariff_analysis_tmp | regles={neg_res['total_rules']} | "
        f"ok={neg_res['passed_rules']} | echec={neg_res['failed_rules']} | {neg_res['simulation_result']}"
    )

    spark.stop()

    all_pass = all(v["status"] == "PASS" for v in validations)
    neg_ok = (neg_res["status"] == "FAIL" and neg_res["failed_rules"] > 0)
    global_status = "PASS" if (all_pass and neg_ok) else "FAIL"

    report = {
        "gx_version": gx.__version__,
        "global_status": global_status,
        "duration_sec": round(time.time() - t0, 1),
        "silver_references": {
            "batch": {"measures": int(sb["n"]), "sum_kwh": float(sb["k"])},
            "stream": {"measures": int(ss["n"]), "sum_kwh": float(ss["k"])},
        },
        "validations": validations,
        "negative_test": neg_res,
    }

    out_json = PROJECT_ROOT / args.out_json
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    out_md = PROJECT_ROOT / args.out_md
    out_md.write_text(render_markdown(report), encoding="utf-8")

    print(f"## GX GOLD GLOBAL : {global_status} | {round(time.time() - t0, 1)} s")
    print(f"## JSON : {out_json}")
    print(f"## MD   : {out_md}")
    return 0 if global_status == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
