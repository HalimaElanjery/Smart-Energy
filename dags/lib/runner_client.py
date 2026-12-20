"""Appels vers le micro-runner Windows.

Le runner ecoute sur 127.0.0.1:8090. Depuis Airflow, l'adresse est
host.docker.internal:8090. Le jeton n'est jamais ecrit dans les logs.
"""
import json
import os
import urllib.error
import urllib.request

MIN_SPARK_RAM_MB = 4000
FORBIDDEN_JOBS = frozenset({"bronze_ingest", "silver_build", "gold_batch", "gold_stream"})
RUNNER_URL = os.environ.get("AIRFLOW_RUNNER_URL", "http://host.docker.internal:8090").rstrip("/")


def _token() -> str:
    token = os.environ.get("AIRFLOW_RUNNER_TOKEN", "").strip()
    if not token:
        raise RuntimeError("AIRFLOW_RUNNER_TOKEN est absent du conteneur Airflow.")
    return token


def _request(path: str, payload: dict | None = None, timeout: int = 20) -> tuple[int, dict]:
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
        headers["Authorization"] = f"Bearer {_token()}"
    req = urllib.request.Request(RUNNER_URL + path, data=data, headers=headers, method="POST" if payload is not None else "GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"error": "UNREADABLE_RESPONSE"}
        return err.code, body


def health() -> dict:
    code, body = _request("/health", timeout=10)
    if code != 200 or body.get("status") != "ok":
        raise RuntimeError(f"Runner indisponible (HTTP {code}).")
    return body


def run_verify_job(job_id: str, *, requires_spark: bool) -> dict:
    """Envoie un job de la liste blanche. Refuse les jobs qui ecrivent des tables."""
    if job_id in FORBIDDEN_JOBS:
        raise RuntimeError(f"Job interdit, il modifierait des donnees : {job_id}")
    snap = health()
    available = int(snap["available_ram_mb"])
    if requires_spark and available < MIN_SPARK_RAM_MB:
        from airflow.exceptions import AirflowSkipException

        raise AirflowSkipException(
            f"RAM disponible {available} Mo, seuil {MIN_SPARK_RAM_MB} Mo. "
            f"Le job Spark {job_id} n'a pas ete envoye au runner."
        )
    timeout = 1860 if requires_spark else 60
    code, body = _request("/run", {"job_id": job_id}, timeout=timeout)
    if code == 503 and body.get("error") == "INSUFFICIENT_RAM":
        from airflow.exceptions import AirflowSkipException

        raise AirflowSkipException(body.get("message") or f"RAM insuffisante pour {job_id}")
    if code != 200 or body.get("status") != "success":
        raise RuntimeError(f"Job {job_id} refuse ou en echec (HTTP {code}, statut {body.get('status')}, erreur {body.get('error')}).")
    return {
        "job_id": job_id,
        "status": body.get("status"),
        "returncode": body.get("returncode"),
        "duration_sec": body.get("duration_sec"),
        "available_ram_before_mb": body.get("available_ram_before_mb"),
        "available_ram_after_mb": body.get("available_ram_after_mb"),
    }
