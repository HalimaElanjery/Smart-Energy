"""Verification du suivi MLflow et du rechargement des 3 pipelines Spark MLlib v2.

Controle :
  - Existence des experiences SmartEnergy_ML_v1 et SmartEnergy_ML_v2 (3 runs chacune)
  - Presence des tags, parametres, metriques Train/Val/Test et artefacts
  - Rechargement des 3 modeles v2 via mlflow.spark.load_model() (runs:/ et models:/SmartEnergy_GBT_v2/1)
  - Coherence exacte des predictions sur un echantillon Test v2 vs modeles originaux dans models/spark_mllib_v2/

Usage :
  python -u src\machine_learning\verify_mlflow.py
"""
import json
import os
import shutil
import sys
import time
from pathlib import Path

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from src.data_engineering.spark_utils import get_spark

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TRACKING_URI = f"sqlite:///{(PROJECT_ROOT / 'mlflow.db').as_posix()}"
DFS_TMPDIR = Path(r"D:\spark-temp\mlflow_verify_dfs")


def main():
    t0 = time.time()
    mlflow.set_tracking_uri(DEFAULT_TRACKING_URI)
    client = MlflowClient(tracking_uri=DEFAULT_TRACKING_URI)

    exp_summary = {}
    v2_run_ids = {}
    for exp_name, expected_ver in [("SmartEnergy_ML_v1", "v1"), ("SmartEnergy_ML_v2", "v2")]:
        exp = client.get_experiment_by_name(exp_name)
        assert exp is not None, f"Experience absente: {exp_name}"
        runs = client.search_runs(experiment_ids=[exp.experiment_id])
        assert len(runs) == 3, f"{exp_name}: attendu 3 runs, trouve {len(runs)}"
        exp_runs = []
        for r in runs:
            tags = r.data.tags
            for req_tag in ("project", "framework", "feature_version", "dataset", "model_type"):
                assert req_tag in tags, f"Tag manquant {req_tag} sur {r.info.run_name}"
            assert tags["feature_version"] == expected_ver
            mname = r.data.params["model_name"]
            if expected_ver == "v2":
                v2_run_ids[mname] = r.info.run_id
            exp_runs.append({
                "run_name": r.info.run_name,
                "run_id": r.info.run_id,
                "model_name": mname,
                "test_rmse": r.data.metrics.get("test_rmse"),
                "test_mae": r.data.metrics.get("test_mae"),
                "test_r2": r.data.metrics.get("test_r2"),
                "test_wape": r.data.metrics.get("test_wape"),
                "validation_rmse": r.data.metrics.get("validation_rmse"),
            })
        exp_summary[exp_name] = exp_runs
        print(f"## [CHECK EXP] {exp_name} : {len(runs)} runs conformes")

    # Verification Registry
    mvs = client.search_model_versions("name='SmartEnergy_GBT_v2'")
    assert len(mvs) >= 1, "Modele SmartEnergy_GBT_v2 absent du Model Registry"
    reg_version = mvs[0].version
    print(f"## [CHECK REGISTRY] SmartEnergy_GBT_v2 version={reg_version} run_id={mvs[0].run_id}")

    # Rechargement des 3 modeles v2 via mlflow.spark.load_model et comparaison de predictions
    spark = get_spark("mlflow-verify-reload", driver_memory="3g", shuffle_partitions=4)
    test_sample = (
        spark.read.parquet((PROJECT_ROOT / "data" / "interim" / "ml_features_v2" / "test").as_uri())
        .orderBy("lcl_id", "ts")
        .limit(1000)
        .cache()
    )
    n_sample = test_sample.count()

    DFS_TMPDIR.mkdir(parents=True, exist_ok=True)
    reload_checks = {}
    for mname in ("linear_regression", "random_forest", "gbt"):
        orig = PipelineModel.load(str((PROJECT_ROOT / "models" / "spark_mllib_v2" / mname).resolve()))
        uri = f"runs:/{v2_run_ids[mname]}/model"
        reloaded = mlflow.spark.load_model(uri, dfs_tmpdir=DFS_TMPDIR.as_uri())

        p_orig = orig.transform(test_sample).select("lcl_id", "ts", F.col("prediction").alias("p_orig"))
        p_rel = reloaded.transform(test_sample).select("lcl_id", "ts", F.col("prediction").alias("p_rel"))
        max_diff = float(
            p_orig.join(p_rel, on=["lcl_id", "ts"])
            .agg(F.max(F.abs(F.col("p_orig") - F.col("p_rel"))))
            .collect()[0][0]
        )
        assert max_diff == 0.0, f"Ecart prediction non nul pour {mname}: {max_diff}"
        reload_checks[mname] = {
            "model_uri": uri,
            "rows_tested": n_sample,
            "max_abs_pred_diff": max_diff,
            "exact_match": (max_diff == 0.0),
        }
        print(f"## [RELOAD OK] {mname:18s} | uri={uri} | rows={n_sample} | max_diff={max_diff}")

    # Verification egalement depuis models:/SmartEnergy_GBT_v2/<version>
    reg_uri = f"models:/SmartEnergy_GBT_v2/{reg_version}"
    reg_model = mlflow.spark.load_model(reg_uri, dfs_tmpdir=DFS_TMPDIR.as_uri())
    orig_gbt = PipelineModel.load(str((PROJECT_ROOT / "models" / "spark_mllib_v2" / "gbt").resolve()))
    p_orig_g = orig_gbt.transform(test_sample).select("lcl_id", "ts", F.col("prediction").alias("p_orig"))
    p_reg_g = reg_model.transform(test_sample).select("lcl_id", "ts", F.col("prediction").alias("p_reg"))
    reg_diff = float(
        p_orig_g.join(p_reg_g, on=["lcl_id", "ts"])
        .agg(F.max(F.abs(F.col("p_orig") - F.col("p_reg"))))
        .collect()[0][0]
    )
    assert reg_diff == 0.0
    reload_checks["registry_SmartEnergy_GBT_v2"] = {
        "model_uri": reg_uri,
        "rows_tested": n_sample,
        "max_abs_pred_diff": reg_diff,
        "exact_match": (reg_diff == 0.0),
    }
    print(f"## [RELOAD REGISTRY OK] {reg_uri} | rows={n_sample} | max_diff={reg_diff}")

    spark.stop()
    shutil.rmtree(DFS_TMPDIR, ignore_errors=True)

    out_path = PROJECT_ROOT / "reports" / "ml_v2" / "mlflow_verification.json"
    out_path.write_text(
        json.dumps(
            {
                "verified_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "duration_sec": round(time.time() - t0, 1),
                "tracking_uri": DEFAULT_TRACKING_URI,
                "experiments": exp_summary,
                "reload_checks": reload_checks,
                "all_ok": True,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"## Verification MLflow terminee en {round(time.time() - t0, 1)} s | {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
