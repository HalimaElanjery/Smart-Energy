"""Configuration centralisee et liste blanche stricte du micro-runner Windows."""
from dataclasses import dataclass
import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VENV_PYTHON = PROJECT_ROOT / ".venv-delta" / "Scripts" / "python.exe"
RUNNER_LOGS_DIR = PROJECT_ROOT / "logs" / "airflow_runner"
DEFAULT_ENV_FILE = PROJECT_ROOT / ".env"

RUNNER_HOST = "127.0.0.1"
RUNNER_PORT = 8090
MIN_SPARK_RAM_FLOOR_MB = 4000
MAX_TIMEOUT_SEC = 1800

DEFAULT_JAVA_HOME = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
DEFAULT_HADOOP_HOME = r"D:\hadoop"


@dataclass(frozen=True)
class JobSpec:
    job_id: str
    script_rel_path: str
    fixed_args: tuple[str, ...]
    requires_spark: bool
    timeout_sec: int
    description: str


ALLOWED_JOBS: dict[str, JobSpec] = {
    "light_env_check": JobSpec(
        job_id="light_env_check",
        script_rel_path="src/orchestration/light_check.py",
        fixed_args=(),
        requires_spark=False,
        timeout_sec=30,
        description="Controle leger Python/Java/Hadoop/RAM/disque sans Spark.",
    ),
    "light_lock_test": JobSpec(
        job_id="light_lock_test",
        script_rel_path="src/orchestration/light_check.py",
        fixed_args=("--sleep", "3"),
        requires_spark=False,
        timeout_sec=30,
        description="Sonde legere de 3 s pour tester le verrouillage d'executions simultanees.",
    ),
    "verify_bronze": JobSpec(
        job_id="verify_bronze",
        script_rel_path="src/data_engineering/verify_bronze.py",
        fixed_args=("--n-files", "168"),
        requires_spark=True,
        timeout_sec=900,
        description="Verification integrite Bronze Batch vs 168 CSV.",
    ),
    "verify_silver": JobSpec(
        job_id="verify_silver",
        script_rel_path="src/data_engineering/verify_silver.py",
        fixed_args=("--check-duplicates",),
        requires_spark=True,
        timeout_sec=1200,
        description="Verification integrite et unicite Silver Batch.",
    ),
    "bronze_ingest": JobSpec(
        job_id="bronze_ingest",
        script_rel_path="src/data_engineering/bronze_ingest.py",
        fixed_args=("--n-files", "168"),
        requires_spark=True,
        timeout_sec=1800,
        description="Ingestion Bronze Batch (saute automatiquement les lots deja presents).",
    ),
    "silver_build": JobSpec(
        job_id="silver_build",
        script_rel_path="src/data_engineering/silver_build.py",
        fixed_args=(),
        requires_spark=True,
        timeout_sec=1800,
        description="Construction Silver Batch (saute automatiquement les tranches deja presentes).",
    ),
    "gx_silver_batch": JobSpec(
        job_id="gx_silver_batch",
        script_rel_path="src/data_quality/gx_validate_silver.py",
        fixed_args=("--month", "2013-06", "--out-json", "reports/quality/gx_silver_2013-06.json"),
        requires_spark=True,
        timeout_sec=600,
        description="Validation Great Expectations sur Silver Batch (juin 2013).",
    ),
    "gx_silver_stream": JobSpec(
        job_id="gx_silver_stream",
        script_rel_path="src/data_quality/gx_validate_silver.py",
        fixed_args=(
            "--silver-dir",
            r"data\lakehouse\silver\readings_stream",
            "--month",
            "ALL",
            "--out-json",
            r"reports\quality\gx_silver_stream_all.json",
        ),
        requires_spark=True,
        timeout_sec=600,
        description="Validation Great Expectations sur Silver Streaming complet.",
    ),
    "gold_batch": JobSpec(
        job_id="gold_batch",
        script_rel_path="src/data_engineering/gold_build.py",
        fixed_args=("--mode", "batch"),
        requires_spark=True,
        timeout_sec=1200,
        description="Agregation Gold Batch idempotente via Delta MERGE.",
    ),
    "gold_stream": JobSpec(
        job_id="gold_stream",
        script_rel_path="src/data_engineering/gold_build.py",
        fixed_args=("--mode", "stream"),
        requires_spark=True,
        timeout_sec=600,
        description="Agregation Gold Streaming idempotente via Delta MERGE.",
    ),
    "gx_gold": JobSpec(
        job_id="gx_gold",
        script_rel_path="src/data_quality/gx_validate_gold.py",
        fixed_args=(),
        requires_spark=True,
        timeout_sec=900,
        description="Validation Great Expectations sur les 10 tables Gold + test negatif isole.",
    ),
    "reconcile_gold": JobSpec(
        job_id="reconcile_gold",
        script_rel_path="src/data_engineering/reconcile_gold.py",
        fixed_args=(),
        requires_spark=True,
        timeout_sec=900,
        description="Reconciliation Gold Batch vs Streaming sur 2014-02-26 -> 2014-02-28.",
    ),
    "verify_gold_stream": JobSpec(
        job_id="verify_gold_stream",
        script_rel_path="src/data_engineering/verify_gold_stream.py",
        fixed_args=(),
        requires_spark=True,
        timeout_sec=600,
        description="Verification qualite et idempotence Gold Streaming.",
    ),
    "stream_bronze_check": JobSpec(
        job_id="stream_bronze_check",
        script_rel_path="src/ingestion/stream_to_bronze.py",
        fixed_args=("--check-only",),
        requires_spark=True,
        timeout_sec=300,
        description="Verification du connecteur Spark-Kafka sans consommation de messages.",
    ),
    "verify_mlflow": JobSpec(
        job_id="verify_mlflow",
        script_rel_path="src/machine_learning/verify_mlflow.py",
        fixed_args=(),
        requires_spark=True,
        timeout_sec=600,
        description="Verification des experiences MLflow, Registry et rechargement Spark MLlib v2.",
    ),
}


def load_env_secrets(env_path: Path = DEFAULT_ENV_FILE) -> dict[str, str]:
    """Lit les paires cle=valeur depuis .env sans jamais les logger."""
    values: dict[str, str] = {}
    if not env_path.exists():
        return values
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        values[k.strip()] = v.strip().strip('"').strip("'")
    return values


def get_runner_token() -> str:
    """Retourne le jeton d'authentification depuis l'environnement ou .env."""
    tok = os.environ.get("AIRFLOW_RUNNER_TOKEN", "").strip()
    if not tok:
        tok = load_env_secrets().get("AIRFLOW_RUNNER_TOKEN", "").strip()
    if not tok:
        raise RuntimeError("AIRFLOW_RUNNER_TOKEN absent dans l'environnement et dans .env")
    return tok


def get_sensitive_values() -> list[str]:
    """Liste des valeurs sensibles a masquer dans les logs et reponses HTTP."""
    secrets = []
    env_map = load_env_secrets()
    for key in ("POSTGRES_PASSWORD", "AIRFLOW_RUNNER_TOKEN"):
        val = os.environ.get(key) or env_map.get(key)
        if val and len(val) >= 4:
            secrets.append(val)
    return secrets


def redact_secrets(text: str) -> str:
    """Masque toute occurrence d'un secret connu dans une chaine."""
    cleaned = text
    for sec in get_sensitive_values():
        cleaned = cleaned.replace(sec, "***REDACTED***")
    return cleaned


def get_effective_min_ram_mb() -> int:
    """Retourne le seuil minimal de RAM pour Spark, jamais inferieur a 4000 Mo."""
    raw = os.environ.get("AIRFLOW_RUNNER_MIN_RAM_MB", str(MIN_SPARK_RAM_FLOOR_MB))
    try:
        parsed = int(raw)
    except ValueError:
        parsed = MIN_SPARK_RAM_FLOOR_MB
    return max(MIN_SPARK_RAM_FLOOR_MB, parsed)
