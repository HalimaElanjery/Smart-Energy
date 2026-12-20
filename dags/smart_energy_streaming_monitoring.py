"""Surveillance en lecture seule de Kafka, PostgreSQL, Debezium et des checkpoints."""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from lib.readonly_checks import http_json, kafka_topic_end_offsets, require_dirs, ro_root, tcp_open
from lib.runner_client import health


def _runner_health():
    snap = health()
    print(f"## runner bind={snap['bind']} ram={snap['available_ram_mb']} Mo")
    return snap["available_ram_mb"]


def _kafka_topics():
    offsets = kafka_topic_end_offsets(
        "kafka",
        9092,
        ["se.readings", "se.public.households"],
    )
    print(f"## offsets de fin se.readings={offsets['se.readings']} se.public.households={offsets['se.public.households']}")
    return offsets


def _debezium():
    # /status seulement : la configuration du connecteur contient le mot de passe.
    status = http_json("http://connect:8083/connectors/households-cdc/status")
    connector = status["connector"]["state"]
    task = status["tasks"][0]
    print(f"## debezium connector={connector} task{task['id']}={task['state']}")
    if connector != "RUNNING" or task["id"] != 0 or task["state"] != "RUNNING":
        raise RuntimeError("Le connecteur households-cdc n'est pas en RUNNING.")
    return {"connector": connector, "task": task["state"]}


def _postgres():
    tcp_open("postgres", 5432)
    print("## PostgreSQL d'ingestion accepte les connexions TCP sur postgres:5432")


def _checkpoints_and_outputs():
    root = ro_root()
    require_dirs([
        root / "checkpoints" / "bronze_readings_stream",
        root / "checkpoints" / "silver_readings_stream",
        root / "bronze_stream",
        root / "silver_stream",
        root / "gold" / "stream" / "daily_consumption",
        root / "gold" / "stream" / "monthly_consumption",
        root / "gold" / "stream" / "household_consumption",
        root / "gold" / "stream" / "tariff_analysis",
        root / "gold" / "stream" / "hourly_peak_indicators",
    ])
    for name in ("bronze_readings_stream", "silver_readings_stream"):
        offsets = root / "checkpoints" / name / "offsets"
        if not offsets.is_dir() or not any(offsets.iterdir()):
            raise RuntimeError(f"Checkpoint sans offsets : {name}")
    print("## checkpoints et sorties Gold Streaming presents, aucune modification")


with DAG(
    dag_id="smart_energy_streaming_monitoring",
    description="Surveille le rejeu Kafka, Debezium et les checkpoints sans rien modifier.",
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["smart-energy", "verification", "streaming"],
) as dag:
    tasks = [
        PythonOperator(task_id="runner_health", python_callable=_runner_health),
        PythonOperator(task_id="kafka_topic_offsets", python_callable=_kafka_topics),
        PythonOperator(task_id="debezium_status", python_callable=_debezium),
        PythonOperator(task_id="postgres_ingestion_tcp", python_callable=_postgres),
        PythonOperator(task_id="checkpoints_and_gold_stream", python_callable=_checkpoints_and_outputs),
    ]
    for left, right in zip(tasks, tasks[1:]):
        left >> right
