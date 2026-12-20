"""Verification du lakehouse. Aucune reconstruction Bronze, Silver ou Gold."""
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from lib.readonly_checks import require_dirs, ro_root
from lib.runner_client import health, run_verify_job


def _runner_health():
    snap = health()
    print(
        f"## runner status={snap['status']} bind={snap['bind']} "
        f"ram={snap['available_ram_mb']} Mo seuil={snap['min_spark_ram_mb']} Mo"
    )
    return {"available_ram_mb": snap["available_ram_mb"], "bind": snap["bind"]}


def _light_env():
    result = run_verify_job("light_env_check", requires_spark=False)
    print(f"## light_env_check {result['status']} en {result['duration_sec']} s, RAM {result['available_ram_before_mb']} Mo")
    return result


def _presence(label: str, relative_paths: list[str]):
    root = ro_root()
    found = require_dirs([root / rel for rel in relative_paths])
    print(f"## presence {label} : {len(found)} dossiers")
    return {"label": label, "count": len(found)}


def _refuse_write_jobs():
    print("## Les jobs bronze_ingest, silver_build, gold_batch et gold_stream ne sont pas appeles.")
    raise AirflowSkipException("Verification seulement : aucune reconstruction de table.")


def _spark(job_id: str):
    result = run_verify_job(job_id, requires_spark=True)
    print(f"## {job_id} {result['status']} en {result['duration_sec']} s")
    return result


with DAG(
    dag_id="smart_energy_data_pipeline",
    description="Verifie Bronze, Silver, Gold, GX et la reconciliation. Ne reconstruit aucune table.",
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["smart-energy", "verification"],
) as dag:
    runner_health = PythonOperator(task_id="runner_health", python_callable=_runner_health)
    light_env = PythonOperator(task_id="light_env_check", python_callable=_light_env)
    bronze_files = PythonOperator(
        task_id="presence_bronze",
        python_callable=_presence,
        op_args=["bronze", ["bronze_batch", "bronze_stream"]],
    )
    silver_files = PythonOperator(
        task_id="presence_silver",
        python_callable=_presence,
        op_args=["silver", ["silver_batch", "silver_stream"]],
    )
    gold_batch_files = PythonOperator(
        task_id="presence_gold_batch",
        python_callable=_presence,
        op_args=["gold-batch", [
            "gold/batch/daily_consumption",
            "gold/batch/monthly_consumption",
            "gold/batch/household_consumption",
            "gold/batch/tariff_analysis",
            "gold/batch/hourly_peak_indicators",
        ]],
    )
    gold_stream_files = PythonOperator(
        task_id="presence_gold_stream",
        python_callable=_presence,
        op_args=["gold-stream", [
            "gold/stream/daily_consumption",
            "gold/stream/monthly_consumption",
            "gold/stream/household_consumption",
            "gold/stream/tariff_analysis",
            "gold/stream/hourly_peak_indicators",
        ]],
    )
    no_rebuild = PythonOperator(task_id="no_table_rebuild", python_callable=_refuse_write_jobs)
    spark_tasks = []
    for job_id in (
        "verify_bronze",
        "verify_silver",
        "gx_silver_batch",
        "gx_silver_stream",
        "verify_gold_stream",
        "gx_gold",
        "reconcile_gold",
    ):
        spark_tasks.append(PythonOperator(
            task_id=f"spark_{job_id}",
            python_callable=_spark,
            op_args=[job_id],
            trigger_rule=TriggerRule.NONE_FAILED,
        ))
    summary = PythonOperator(
        task_id="final_report",
        python_callable=lambda: print("## Rapport : verifications legeres terminees. Les jobs Spark partent seulement si la RAM depasse 4000 Mo."),
        trigger_rule=TriggerRule.NONE_FAILED,
    )
    runner_health >> light_env >> bronze_files >> silver_files >> gold_batch_files >> gold_stream_files >> no_rebuild
    no_rebuild >> spark_tasks[0]
    for left, right in zip(spark_tasks, spark_tasks[1:]):
        left >> right
    spark_tasks[-1] >> summary
