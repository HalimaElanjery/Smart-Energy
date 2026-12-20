"""Evaluation comparative v2 des modeles Spark MLlib, audit de conformite temporelle et comparaison vs v1.

Genere reports/ml_v2/model_comparison.{json,md} sans modifier reports/ml/.
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import DataFrame, Window, functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--feat-dir", default=r"data\interim\ml_features_v2")
    p.add_argument("--models-dir", default=r"models\spark_mllib_v2")
    p.add_argument("--summary-path", default=r"reports\ml_v2\feature_engineering_summary.json")
    p.add_argument("--out-dir", default=r"reports\ml_v2")
    p.add_argument("--v1-report", default=r"reports\ml\model_comparison.json")
    return p.parse_args()


def compute_metrics(df: DataFrame, pred_col: str) -> dict:
    sub = df.filter(F.col(pred_col).isNotNull() & F.col("kwh").isNotNull())
    n = sub.count()
    if n == 0:
        return {"rows": 0, "rmse": None, "mae": None, "r2": None, "wape": None}

    ev_rmse = RegressionEvaluator(labelCol="kwh", predictionCol=pred_col, metricName="rmse")
    ev_mae = RegressionEvaluator(labelCol="kwh", predictionCol=pred_col, metricName="mae")
    ev_r2 = RegressionEvaluator(labelCol="kwh", predictionCol=pred_col, metricName="r2")

    w_agg = sub.agg(
        F.sum(F.abs(F.col("kwh") - F.col(pred_col))).alias("abs_err_sum"),
        F.sum(F.abs(F.col("kwh"))).alias("abs_y_sum"),
    ).collect()[0]
    wape = float(w_agg["abs_err_sum"] / w_agg["abs_y_sum"]) if w_agg["abs_y_sum"] else None

    return {
        "rows": int(n),
        "rmse": float(ev_rmse.evaluate(sub)),
        "mae": float(ev_mae.evaluate(sub)),
        "r2": float(ev_r2.evaluate(sub)),
        "wape": wape,
    }


def verify_temporal_alignment(spark, silver_uri: str, feat_dir: Path) -> dict:
    """Controle independant (par jointures temporelles sur les 250 foyers) des lags exacts ts - 30m / 24h / 7j."""
    all_feat = (
        spark.read.parquet((feat_dir / "train").as_uri())
        .unionByName(spark.read.parquet((feat_dir / "validation").as_uri()))
        .unionByName(spark.read.parquet((feat_dir / "test").as_uri()))
        .select("lcl_id", "ts", "lag_1", "lag_2", "lag_48", "lag_336")
    )
    selected_ids = [r[0] for r in all_feat.select("lcl_id").distinct().collect()]
    silver = (
        spark.read.format("delta").load(silver_uri)
        .filter((F.col("month") >= "2012-09") & (F.col("month") <= "2014-02"))
        .filter(F.col("lcl_id").isin(selected_ids))
        .select("lcl_id", "ts", "kwh")
        .cache()
    )
    silver.count()

    s30 = silver.select("lcl_id", (F.col("ts") + F.expr("INTERVAL 30 MINUTES")).alias("ts"), F.col("kwh").alias("ref_30m"))
    s60 = silver.select("lcl_id", (F.col("ts") + F.expr("INTERVAL 1 HOUR")).alias("ts"), F.col("kwh").alias("ref_1h"))
    s24 = silver.select("lcl_id", (F.col("ts") + F.expr("INTERVAL 24 HOURS")).alias("ts"), F.col("kwh").alias("ref_24h"))
    s7d = silver.select("lcl_id", (F.col("ts") + F.expr("INTERVAL 7 DAYS")).alias("ts"), F.col("kwh").alias("ref_7d"))

    chk = (
        all_feat
        .join(s30, on=["lcl_id", "ts"], how="left")
        .join(s60, on=["lcl_id", "ts"], how="left")
        .join(s24, on=["lcl_id", "ts"], how="left")
        .join(s7d, on=["lcl_id", "ts"], how="left")
        .agg(
            F.count("*").alias("total_rows"),
            F.sum(F.when(~F.col("lag_1").eqNullSafe(F.col("ref_30m")) | F.col("lag_1").isNull(), 1).otherwise(0)).alias("bad_lag1"),
            F.sum(F.when(~F.col("lag_2").eqNullSafe(F.col("ref_1h")), 1).otherwise(0)).alias("bad_lag2"),
            F.sum(F.when(~F.col("lag_48").eqNullSafe(F.col("ref_24h")), 1).otherwise(0)).alias("bad_lag48"),
            F.sum(F.when(~F.col("lag_336").eqNullSafe(F.col("ref_7d")), 1).otherwise(0)).alias("bad_lag336"),
        )
        .collect()[0]
    )
    silver.unpersist()
    return {
        "total_rows_checked": int(chk["total_rows"]),
        "lag_1_exact_30m_mismatches": int(chk["bad_lag1"]),
        "lag_2_exact_1h_mismatches": int(chk["bad_lag2"]),
        "lag_48_exact_24h_mismatches": int(chk["bad_lag48"]),
        "lag_336_exact_7d_mismatches": int(chk["bad_lag336"]),
        "temporal_alignment_ok": (
            chk["bad_lag1"] == 0 and chk["bad_lag2"] == 0 and chk["bad_lag48"] == 0 and chk["bad_lag336"] == 0
        ),
    }


def error_breakdown(pred_df: DataFrame, pred_col: str = "prediction") -> dict:
    scored = pred_df.withColumn("abs_err", F.abs(F.col("kwh") - F.col(pred_col))).withColumn(
        "sq_err", F.pow(F.col("kwh") - F.col(pred_col), 2)
    )
    by_tariff = [
        {
            "tariff": r["tariff"],
            "rows": int(r["n"]),
            "mean_actual_kwh": float(r["mean_y"]),
            "mae": float(r["mae"]),
            "rmse": float(r["rmse"]),
            "wape": float(r["abs_sum"] / r["y_sum"]),
        }
        for r in scored.groupBy("tariff").agg(
            F.count("*").alias("n"),
            F.mean("kwh").alias("mean_y"),
            F.mean("abs_err").alias("mae"),
            F.sqrt(F.mean("sq_err")).alias("rmse"),
            F.sum("abs_err").alias("abs_sum"),
            F.sum(F.abs(F.col("kwh"))).alias("y_sum"),
        ).orderBy("tariff").collect()
    ]
    by_month = [
        {
            "month": r["month"],
            "rows": int(r["n"]),
            "mean_actual_kwh": float(r["mean_y"]),
            "mae": float(r["mae"]),
            "rmse": float(r["rmse"]),
        }
        for r in scored.groupBy("month").agg(
            F.count("*").alias("n"),
            F.mean("kwh").alias("mean_y"),
            F.mean("abs_err").alias("mae"),
            F.sqrt(F.mean("sq_err")).alias("rmse"),
        ).orderBy("month").collect()
    ]
    return {"by_tariff": by_tariff, "by_month": by_month}


def render_markdown(rep: dict) -> str:
    lines = [
        "# Comparaison des modèles Spark MLlib — v2 (alignement temporel exact)",
        "",
        f"- **Échantillon** : `{rep['dataset']['n_households_selected']}` foyers (`Std`/`ToU`), horizon exact **$t+30\\text{{ min}}$** (`lag_1` = `ts - 30m`, `lag_48` = `ts - 24h`, `lag_336` = `ts - 7j`).",
        f"- **Audit d'alignement temporel** : `{rep['temporal_alignment_audit']['total_rows_checked']:,}` lignes vérifiées — écarts `lag_1`=`{rep['temporal_alignment_audit']['lag_1_exact_30m_mismatches']}`, `lag_48`=`{rep['temporal_alignment_audit']['lag_48_exact_24h_mismatches']}`, `lag_336`=`{rep['temporal_alignment_audit']['lag_336_exact_7d_mismatches']}` (**OK={rep['temporal_alignment_audit']['temporal_alignment_ok']}**).",
        f"- **Rechargement des 3 pipelines** : `{rep['pipelines_reload_ok']}`.",
        f"- **Meilleur modèle sur Validation (RMSE)** : **`{rep['best_model_on_validation']}`**",
        "",
        "## 1. Lignes conservées, exclues et timestamps manquants",
        "",
        "| Split | Lignes brutes | Exclues (`ts-30m` absent) | Conservées | `lag_2` NULL | `lag_48` NULL | `lag_336` NULL |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for sp in ("train", "validation", "test"):
        s = rep["dataset"]["splits"][sp]
        m = s["missing_timestamp_nulls"]
        lines.append(
            f"| {sp} | {s['raw_rows_before_horizon_filter']:,} | {s['excluded_invalid_30m_horizon']:,} | {s['rows']:,} | "
            f"{m['lag_2']:,} | {m['lag_48']:,} | {m['lag_336']:,} |"
        )

    lines.extend([
        "",
        "## 2. Performances v2 (Validation et Test)",
        "",
        "| Modèle | Split | Lignes | RMSE | MAE | R² | WAPE |",
        "|---|---|---:|---:|---:|---:|---:|",
    ])
    for mname in ("baseline_lag1", "baseline_lag48", "linear_regression", "random_forest", "gbt"):
        for sp in ("train", "validation", "test"):
            m = rep["metrics"][mname][sp]
            lines.append(
                f"| `{mname}` | {sp} | {m['rows']:,} | {m['rmse']:.4f} | {m['mae']:.4f} | {m['r2']:.4f} | {m['wape']*100:.2f}% |"
            )

    if rep.get("comparison_vs_v1"):
        lines.extend([
            "",
            "## 3. Comparaison v2 vs v1 sur Test",
            "",
            "| Modèle | RMSE v1 | RMSE v2 | Δ RMSE | MAE v1 | MAE v2 | R² v1 | R² v2 |",
            "|---|---:|---:|---:|---:|---:|---:|---:|",
        ])
        for mname, c in rep["comparison_vs_v1"].items():
            lines.append(
                f"| `{mname}` | {c['v1_rmse']:.4f} | {c['v2_rmse']:.4f} | {c['delta_rmse']:+.4f} | "
                f"{c['v1_mae']:.4f} | {c['v2_mae']:.4f} | {c['v1_r2']:.4f} | {c['v2_r2']:.4f} |"
            )

    return "\n".join(lines) + "\n"


def main():
    args = parse_args()
    t0 = time.time()
    feat_dir = PROJECT_ROOT / args.feat_dir
    models_root = PROJECT_ROOT / args.models_dir
    out_dir = PROJECT_ROOT / args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    spec = json.loads((models_root / "mlflow_run_spec.json").read_text(encoding="utf-8"))
    feat_summary = json.loads((PROJECT_ROOT / args.summary_path).read_text(encoding="utf-8"))
    v1_rep = json.loads((PROJECT_ROOT / args.v1_report).read_text(encoding="utf-8"))

    spark = get_spark("ml-evaluate-models-v2", driver_memory="4g", shuffle_partitions=16)
    silver_uri = (PROJECT_ROOT / "data" / "lakehouse" / "silver" / "readings").as_uri()

    align_audit = verify_temporal_alignment(spark, silver_uri, feat_dir)
    print("## [TEMPORAL AUDIT]", align_audit)

    splits = {
        sp: spark.read.parquet((feat_dir / sp).as_uri()).filter(F.col("kwh").isNotNull())
        for sp in ("train", "validation", "test")
    }

    metrics = {k: {} for k in ("baseline_lag1", "baseline_lag48", "linear_regression", "random_forest", "gbt")}
    for sp_name, sdf in splits.items():
        metrics["baseline_lag1"][sp_name] = compute_metrics(sdf, "lag_1")
        metrics["baseline_lag48"][sp_name] = compute_metrics(sdf, "lag_48")

    reload_ok = {}
    for mname in ("linear_regression", "random_forest", "gbt"):
        pmodel = PipelineModel.load(str(models_root / mname))
        reload_ok[mname] = (len(pmodel.stages) >= 5)
        for sp_name, sdf in splits.items():
            pred = pmodel.transform(sdf)
            m_raw = compute_metrics(pred, "prediction")
            metrics[mname][sp_name] = m_raw
            print(
                f"## [v2 {mname:17s} {sp_name:10s}] RMSE={m_raw['rmse']:.4f} | MAE={m_raw['mae']:.4f} | R2={m_raw['r2']:.4f}"
            )

    best_model = min(["linear_regression", "random_forest", "gbt"], key=lambda m: metrics[m]["validation"]["rmse"])
    best_pipeline = PipelineModel.load(str(models_root / best_model))
    err_info = error_breakdown(best_pipeline.transform(splits["test"]), "prediction")

    cmp_v1 = {}
    for mname in ("baseline_lag1", "baseline_lag48", "linear_regression", "random_forest", "gbt"):
        v1t = v1_rep["metrics"][mname]["test"]
        v2t = metrics[mname]["test"]
        cmp_v1[mname] = {
            "v1_rmse": v1t["rmse"],
            "v2_rmse": v2t["rmse"],
            "delta_rmse": v2t["rmse"] - v1t["rmse"],
            "v1_mae": v1t["mae"],
            "v2_mae": v2t["mae"],
            "v1_r2": v1t["r2"],
            "v2_r2": v2t["r2"],
        }

    report = {
        "version": "v2_exact_temporal_alignment",
        "evaluated_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "duration_sec": round(time.time() - t0, 1),
        "dataset": {
            "n_households_selected": feat_summary["n_households_selected"],
            "sample_strategy": feat_summary["sample_strategy"],
            "periods": spec["periods"],
            "splits": feat_summary["splits"],
        },
        "temporal_alignment_audit": align_audit,
        "pipelines_reload_ok": reload_ok,
        "best_model_on_validation": best_model,
        "metrics": metrics,
        "comparison_vs_v1": cmp_v1,
        "top_feature_importances": spec["models"][best_model].get("feature_importances", []),
        "test_error_analysis": err_info,
    }

    out_json = out_dir / "model_comparison.json"
    out_json.write_text(json.dumps(report, indent=2), encoding="utf-8")
    out_md = out_dir / "model_comparison.md"
    out_md.write_text(render_markdown(report), encoding="utf-8")

    spec["metrics"] = metrics
    spec["best_model_on_validation"] = best_model
    (models_root / "mlflow_run_spec.json").write_text(json.dumps(spec, indent=2), encoding="utf-8")

    print(f"## Evaluation v2 terminee en {report['duration_sec']} s | {out_json}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
