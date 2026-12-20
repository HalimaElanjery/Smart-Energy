"""Enregistrement des experiences v1 et v2 et des pipelines Spark MLlib v2 dans MLflow.

N'effectue aucun reentrainement : exploite les modeles sauvegardes dans
models/spark_mllib/ (v1) et models/spark_mllib_v2/ (v2) ainsi que leurs
rapports JSON/Markdown existants.

Usage :
  python -u src\machine_learning\log_mlflow.py
"""
import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow
import mlflow.spark
from pyspark.ml import PipelineModel

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TRACKING_URI = f"sqlite:///{(PROJECT_ROOT / 'mlflow.db').as_posix()}"
DEFAULT_ARTIFACT_ROOT = (PROJECT_ROOT / "mlruns").resolve().as_uri()
DFS_TMPDIR = Path(r"D:\spark-temp\mlflow_dfs_tmp")


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--tracking-uri", default=DEFAULT_TRACKING_URI)
    p.add_argument("--artifact-root", default=DEFAULT_ARTIFACT_ROOT)
    p.add_argument("--skip-existing", action="store_true", default=True)
    return p.parse_args()


def ensure_experiment(name: str, artifact_root: str) -> str:
    exp = mlflow.get_experiment_by_name(name)
    if exp is not None:
        return exp.experiment_id
    return mlflow.create_experiment(name, artifact_location=f"{artifact_root}/{name}")


def log_version_experiment(
    spark,
    feature_version: str,
    exp_name: str,
    artifact_root: str,
    spec_path: Path,
    comparison_json: Path,
    comparison_md: Path,
    fe_summary_json: Path,
    models_dir: Path,
    log_spark_models: bool,
) -> list[dict]:
    exp_id = ensure_experiment(exp_name, artifact_root)
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    comp = json.loads(comparison_json.read_text(encoding="utf-8"))
    fe_sum = json.loads(fe_summary_json.read_text(encoding="utf-8"))

    splits = fe_sum["splits"]
    periods = spec["periods"]
    best_model = comp["best_model_on_validation"]
    n_households = fe_sum["n_households_selected"]

    existing_runs = {
        r.info.run_name: r.info.run_id
        for r in mlflow.search_runs(experiment_ids=[exp_id], output_format="list")
    }

    logged = []
    for model_name in ("linear_regression", "random_forest", "gbt"):
        run_name = f"{model_name}_{feature_version}"
        if run_name in existing_runs:
            print(f"## [MLflow] Run deja present, ignore : {exp_name}/{run_name} ({existing_runs[run_name]})")
            logged.append({
                "experiment": exp_name,
                "feature_version": feature_version,
                "model_name": model_name,
                "run_name": run_name,
                "run_id": existing_runs[run_name],
                "model_logged": log_spark_models,
            })
            continue

        m_spec = spec["models"][model_name]
        m_metrics = comp["metrics"][model_name]

        with mlflow.start_run(experiment_id=exp_id, run_name=run_name) as run:
            mlflow.set_tags({
                "project": "smart-energy",
                "framework": "pyspark-ml",
                "feature_version": feature_version,
                "dataset": "low-carbon-london",
                "model_type": "regression",
                "is_best_on_validation": str(model_name == best_model).lower(),
                "data_version": spec.get("data_version", ""),
                "trained_at_utc": spec.get("trained_at_utc", ""),
            })

            params = {
                "model_name": model_name,
                "feature_version": feature_version,
                "data_version": spec.get("data_version", ""),
                "n_households": n_households,
                "train_rows": splits["train"]["rows"],
                "validation_rows": splits["validation"]["rows"],
                "test_rows": splits["test"]["rows"],
                "train_period": periods["train"],
                "validation_period": periods["validation"],
                "test_period": periods["test"],
            }
            for k, v in m_spec["params"].items():
                params[f"hp_{k}"] = v
            mlflow.log_params(params)

            metrics_to_log = {"train_duration_sec": float(m_spec["train_duration_sec"])}
            for split_name in ("train", "validation", "test"):
                sm = m_metrics[split_name]
                for metric_key in ("rmse", "mae", "r2", "wape"):
                    val = sm.get(metric_key)
                    if val is not None:
                        metrics_to_log[f"{split_name}_{metric_key}"] = float(val)
            mlflow.log_metrics(metrics_to_log)

            for art in (comparison_json, comparison_md, fe_summary_json, spec_path):
                mlflow.log_artifact(str(art), artifact_path="reports")

            model_uri = None
            if log_spark_models:
                model_path = models_dir / model_name
                pmodel = PipelineModel.load(str(model_path.resolve()))
                DFS_TMPDIR.mkdir(parents=True, exist_ok=True)
                reg_name = "SmartEnergy_GBT_v2" if model_name == best_model else None
                minfo = mlflow.spark.log_model(
                    spark_model=pmodel,
                    artifact_path="model",
                    dfs_tmpdir=DFS_TMPDIR.as_uri(),
                    registered_model_name=reg_name,
                    pip_requirements=["pyspark==4.2.0"],
                )
                model_uri = minfo.model_uri

            print(
                f"## [MLflow] {exp_name} | {run_name} | run_id={run.info.run_id} | "
                f"test_rmse={m_metrics['test']['rmse']:.4f} | spark_model={bool(model_uri)}"
            )
            logged.append({
                "experiment": exp_name,
                "feature_version": feature_version,
                "model_name": model_name,
                "run_name": run_name,
                "run_id": run.info.run_id,
                "model_uri": model_uri or f"runs:/{run.info.run_id}/model",
                "model_logged": log_spark_models,
            })

    return logged


def main():
    args = parse_args()
    t0 = time.time()
    mlflow.set_tracking_uri(args.tracking_uri)
    print(f"## MLflow Tracking URI : {args.tracking_uri}")
    print(f"## MLflow Artifact Root: {args.artifact_root}")

    spark = get_spark("mlflow-log-experiments", driver_memory="3g", shuffle_partitions=4)

    all_logged = []
    # 1. Enregistrement metriques/parametres/artefacts v1 (sans modifier les modeles v1)
    all_logged.extend(log_version_experiment(
        spark=spark,
        feature_version="v1",
        exp_name="SmartEnergy_ML_v1",
        artifact_root=args.artifact_root,
        spec_path=PROJECT_ROOT / "models" / "spark_mllib" / "mlflow_run_spec.json",
        comparison_json=PROJECT_ROOT / "reports" / "ml" / "model_comparison.json",
        comparison_md=PROJECT_ROOT / "reports" / "ml" / "model_comparison.md",
        fe_summary_json=PROJECT_ROOT / "reports" / "ml" / "feature_engineering_summary.json",
        models_dir=PROJECT_ROOT / "models" / "spark_mllib",
        log_spark_models=False,
    ))

    # 2. Enregistrement complet v2 (metriques + artefacts + 3 PipelineModel Spark MLlib + Registry pour best)
    all_logged.extend(log_version_experiment(
        spark=spark,
        feature_version="v2",
        exp_name="SmartEnergy_ML_v2",
        artifact_root=args.artifact_root,
        spec_path=PROJECT_ROOT / "models" / "spark_mllib_v2" / "mlflow_run_spec.json",
        comparison_json=PROJECT_ROOT / "reports" / "ml_v2" / "model_comparison.json",
        comparison_md=PROJECT_ROOT / "reports" / "ml_v2" / "model_comparison.md",
        fe_summary_json=PROJECT_ROOT / "reports" / "ml_v2" / "feature_engineering_summary.json",
        models_dir=PROJECT_ROOT / "models" / "spark_mllib_v2",
        log_spark_models=True,
    ))

    spark.stop()
    shutil.rmtree(DFS_TMPDIR, ignore_errors=True)

    summary_out = PROJECT_ROOT / "reports" / "ml_v2" / "mlflow_tracking_summary.json"
    summary_out.write_text(
        json.dumps(
            {
                "tracking_uri": args.tracking_uri,
                "artifact_root": args.artifact_root,
                "registered_model_name": "SmartEnergy_GBT_v2",
                "duration_sec": round(time.time() - t0, 1),
                "runs": all_logged,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"## MLflow logging termine en {round(time.time() - t0, 1)} s | {summary_out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
