"""Verification MLflow sans reentrainement et sans Spark si la RAM est insuffisante."""
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from lib.readonly_checks import mlflow_tracking_summary
from lib.runner_client import health, run_verify_job


def _runner_health():
    snap = health()
    print(f"## runner bind={snap['bind']} ram={snap['available_ram_mb']} Mo")
    return snap["available_ram_mb"]


def _sqlite_tracking():
    summary = mlflow_tracking_summary(os.environ["MLFLOW_DB_PATH"])
    print(
        "## MLflow "
        f"v1={summary['experiments']['SmartEnergy_ML_v1']} runs, "
        f"v2={summary['experiments']['SmartEnergy_ML_v2']} runs, "
        f"modele {summary['model']} version {summary['model_version']}"
    )
    return summary


def _spark_reload():
    result = run_verify_job("verify_mlflow", requires_spark=True)
    print(f"## verify_mlflow {result['status']} en {result['duration_sec']} s")
    return result


with DAG(
    dag_id="smart_energy_mlflow_tracking",
    description="Verifie les experiences MLflow et le modele GBT v2 sans reentrainer.",
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["smart-energy", "verification", "mlflow"],
) as dag:
    runner_health = PythonOperator(task_id="runner_health", python_callable=_runner_health)
    tracking = PythonOperator(task_id="mlflow_sqlite_check", python_callable=_sqlite_tracking)
    spark = PythonOperator(
        task_id="spark_verify_mlflow",
        python_callable=_spark_reload,
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    done = PythonOperator(
        task_id="final_report",
        python_callable=lambda: print("## Rapport MLflow : controle SQLite termine. Le rechargement Spark reste soumis au seuil de 4000 Mo."),
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    runner_health >> tracking >> spark >> done
