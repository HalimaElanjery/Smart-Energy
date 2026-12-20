"""Micro-runner HTTP local pour orchestrer les scripts Windows (.venv-delta) depuis Airflow.

Securite et garde-fous :
  - Ecoute uniquement sur 127.0.0.1 (accessible depuis Docker Desktop via host.docker.internal, jamais Internet)
  - Authentification par jeton Bearer (compare_digest) sur /jobs et /run
  - Liste blanche stricte (job_id uniquement : refuse toute commande, chemin ou argument libre)
  - Verrou non bloquant : une seule execution a la fois (409 Conflict sinon)
  - Garde-fou RAM : refuse tout job Spark si RAM disponible < 4000 Mo (503 Service Unavailable)
  - Journalisation dediee dans logs/airflow_runner/ avec masquage des secrets
"""
import argparse
import ctypes
from datetime import datetime, timezone
import hmac
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
import uuid

from src.orchestration.runner_config import (
    ALLOWED_JOBS,
    DEFAULT_HADOOP_HOME,
    DEFAULT_JAVA_HOME,
    MAX_TIMEOUT_SEC,
    PROJECT_ROOT,
    RUNNER_HOST,
    RUNNER_LOGS_DIR,
    RUNNER_PORT,
    VENV_PYTHON,
    get_effective_min_ram_mb,
    get_runner_token,
    redact_secrets,
)


class _MEMORYSTATUSEX(ctypes.Structure):
    _fields_ = [
        ("dwLength", ctypes.c_ulong),
        ("dwMemoryLoad", ctypes.c_ulong),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    ]


def get_available_ram_mb() -> int:
    stat = _MEMORYSTATUSEX()
    stat.dwLength = ctypes.sizeof(_MEMORYSTATUSEX)
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat))
    return int(stat.ullAvailPhys // (1024 * 1024))


def evaluate_ram_guard(requires_spark: bool, available_mb: int, min_ram_mb: int) -> tuple[bool, str]:
    if not requires_spark:
        return True, "Job leger sans Spark : controle RAM 4000 Mo non bloquant."
    if available_mb < min_ram_mb:
        return False, f"RAM disponible insuffisante pour Spark : {available_mb} Mo < seuil {min_ram_mb} Mo."
    return True, f"RAM disponible conforme pour Spark : {available_mb} Mo >= {min_ram_mb} Mo."


def build_subprocess_env() -> dict[str, str]:
    env = os.environ.copy()
    for secret_key in ("AIRFLOW_RUNNER_TOKEN", "POSTGRES_PASSWORD", "POSTGRES_USER", "POSTGRES_DB"):
        env.pop(secret_key, None)

    java_home = env.get("JAVA_HOME") or DEFAULT_JAVA_HOME
    hadoop_home = env.get("HADOOP_HOME") or DEFAULT_HADOOP_HOME
    venv_py = str(VENV_PYTHON)

    env["JAVA_HOME"] = java_home
    env["HADOOP_HOME"] = hadoop_home
    env["PYSPARK_PYTHON"] = venv_py
    env["PYSPARK_DRIVER_PYTHON"] = venv_py
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    env["PYTHONUNBUFFERED"] = "1"
    env.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
    env.setdefault("GX_ANALYTICS_ENABLED", "False")
    env["PATH"] = f"{java_home}\\bin;{hadoop_home}\\bin;{VENV_PYTHON.parent};" + env.get("PATH", "")
    return env


class RunnerState:
    def __init__(self, token: str, min_ram_mb: int):
        self.token = token
        self.min_ram_mb = min_ram_mb
        self.lock = threading.Lock()
        self.state_lock = threading.Lock()
        self.current_run_id: str | None = None
        self.current_job_id: str | None = None
        RUNNER_LOGS_DIR.mkdir(parents=True, exist_ok=True)
        self.audit_log = RUNNER_LOGS_DIR / "runner_audit.jsonl"

    def append_audit(self, entry: dict) -> None:
        safe_line = redact_secrets(json.dumps(entry, ensure_ascii=False))
        with self.state_lock:
            with self.audit_log.open("a", encoding="utf-8") as fh:
                fh.write(safe_line + "\n")


class RunnerHandler(BaseHTTPRequestHandler):
    server_version = "SmartEnergyRunner/1.0"

    def log_message(self, fmt: str, *args) -> None:
        # Desactive le bruit stderr par defaut ; l'audit JSONL trace chaque requete validee/rejetee.
        return

    def _send_json(self, code: int, payload: dict) -> None:
        body = redact_secrets(json.dumps(payload, ensure_ascii=False)).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _check_auth(self) -> bool:
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return False
        provided = auth[len("Bearer "):].strip()
        expected = self.server.runner_state.token
        return bool(provided) and hmac.compare_digest(provided, expected)

    def do_GET(self) -> None:
        state: RunnerState = self.server.runner_state
        if self.path == "/health":
            avail_mb = get_available_ram_mb()
            with state.state_lock:
                busy = state.current_run_id is not None
                cur_id = state.current_run_id
                cur_job = state.current_job_id
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "bind": f"{self.server.server_address[0]}:{self.server.server_address[1]}",
                    "busy": busy,
                    "current_run_id": cur_id,
                    "current_job_id": cur_job,
                    "available_ram_mb": avail_mb,
                    "min_spark_ram_mb": state.min_ram_mb,
                },
            )
            return

        if self.path == "/jobs":
            if not self._check_auth():
                self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "UNAUTHORIZED", "message": "Jeton Bearer manquant ou invalide."})
                return
            jobs = {
                jid: {
                    "script_rel_path": spec.script_rel_path,
                    "fixed_args": list(spec.fixed_args),
                    "requires_spark": spec.requires_spark,
                    "timeout_sec": spec.timeout_sec,
                    "description": spec.description,
                }
                for jid, spec in ALLOWED_JOBS.items()
            }
            self._send_json(HTTPStatus.OK, {"allowed_jobs": jobs})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND"})

    def do_POST(self) -> None:
        state: RunnerState = self.server.runner_state
        if self.path != "/run":
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND"})
            return

        if not self._check_auth():
            state.append_audit({"ts": datetime.now(timezone.utc).isoformat(), "event": "auth_rejected", "client": self.client_address[0]})
            self._send_json(HTTPStatus.UNAUTHORIZED, {"error": "UNAUTHORIZED", "message": "Jeton Bearer manquant ou invalide."})
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_CONTENT_LENGTH"})
            return

        if length <= 0 or length > 8192:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_BODY_SIZE"})
            return

        raw = self.rfile.read(length)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_JSON"})
            return

        if not isinstance(payload, dict):
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "JSON_OBJECT_REQUIRED"})
            return

        unknown_keys = set(payload.keys()) - {"job_id", "timeout_sec"}
        if unknown_keys:
            state.append_audit({"ts": datetime.now(timezone.utc).isoformat(), "event": "forbidden_fields", "fields": sorted(unknown_keys)})
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {
                    "error": "FORBIDDEN_PARAMETERS",
                    "message": "Aucune commande arbitraire, chemin ou argument libre n'est autorise.",
                    "rejected_fields": sorted(unknown_keys),
                },
            )
            return

        job_id = payload.get("job_id")
        if not isinstance(job_id, str) or job_id not in ALLOWED_JOBS:
            state.append_audit({"ts": datetime.now(timezone.utc).isoformat(), "event": "job_not_whitelisted", "job_id": str(job_id)})
            self._send_json(
                HTTPStatus.FORBIDDEN,
                {
                    "error": "JOB_NOT_ALLOWED",
                    "message": f"Job '{job_id}' absent de la liste blanche stricte.",
                },
            )
            return

        spec = ALLOWED_JOBS[job_id]
        req_timeout = payload.get("timeout_sec", spec.timeout_sec)
        if not isinstance(req_timeout, (int, float)) or req_timeout <= 0:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_TIMEOUT"})
            return
        timeout_sec = min(int(req_timeout), spec.timeout_sec, MAX_TIMEOUT_SEC)

        if not state.lock.acquire(blocking=False):
            with state.state_lock:
                cur_id = state.current_run_id
                cur_job = state.current_job_id
            state.append_audit({"ts": datetime.now(timezone.utc).isoformat(), "event": "lock_conflict", "requested_job": job_id, "running_job": cur_job})
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": "RUNNER_BUSY",
                    "message": "Un autre traitement est deja en cours. Une seule execution simultanee est autorisee.",
                    "current_run_id": cur_id,
                    "current_job_id": cur_job,
                },
            )
            return

        run_id = uuid.uuid4().hex[:12]
        try:
            with state.state_lock:
                state.current_run_id = run_id
                state.current_job_id = job_id

            avail_before = get_available_ram_mb()
            ram_ok, ram_msg = evaluate_ram_guard(spec.requires_spark, avail_before, state.min_ram_mb)
            if not ram_ok:
                state.append_audit({
                    "ts": datetime.now(timezone.utc).isoformat(),
                    "event": "rejected_low_ram",
                    "run_id": run_id,
                    "job_id": job_id,
                    "available_ram_mb": avail_before,
                    "min_ram_mb": state.min_ram_mb,
                })
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {
                        "run_id": run_id,
                        "job_id": job_id,
                        "status": "rejected_low_ram",
                        "error": "INSUFFICIENT_RAM",
                        "message": ram_msg,
                        "available_ram_mb": avail_before,
                        "required_ram_mb": state.min_ram_mb,
                    },
                )
                return

            script_path = (PROJECT_ROOT / spec.script_rel_path).resolve()
            src_root = (PROJECT_ROOT / "src").resolve()
            if not script_path.is_file() or src_root not in script_path.parents:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "INVALID_WHITELIST_TARGET"})
                return

            if not VENV_PYTHON.is_file():
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "VENV_PYTHON_MISSING"})
                return

            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            log_file = RUNNER_LOGS_DIR / f"{stamp}_{run_id}_{job_id}.log"
            cmd = [str(VENV_PYTHON), "-u", str(script_path), *spec.fixed_args]

            t0 = time.time()
            try:
                proc = subprocess.run(
                    cmd,
                    cwd=str(PROJECT_ROOT),
                    env=build_subprocess_env(),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=timeout_sec,
                    shell=False,
                )
                duration = round(time.time() - t0, 2)
                raw_out = redact_secrets(proc.stdout or "")
                log_file.write_text(raw_out, encoding="utf-8")
                summary = [ln.strip() for ln in raw_out.splitlines() if ln.strip().startswith("##")][-20:]
                avail_after = get_available_ram_mb()
                status = "success" if proc.returncode == 0 else "failed"
                result = {
                    "run_id": run_id,
                    "job_id": job_id,
                    "status": status,
                    "returncode": proc.returncode,
                    "duration_sec": duration,
                    "requires_spark": spec.requires_spark,
                    "available_ram_before_mb": avail_before,
                    "available_ram_after_mb": avail_after,
                    "log_file": str(log_file.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                    "summary_lines": summary,
                }
                state.append_audit({"ts": datetime.now(timezone.utc).isoformat(), "event": "job_finished", **result})
                http_code = HTTPStatus.OK if status == "success" else HTTPStatus.INTERNAL_SERVER_ERROR
                self._send_json(http_code, result)
            except subprocess.TimeoutExpired as exc:
                duration = round(time.time() - t0, 2)
                partial = redact_secrets((exc.stdout.decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")))
                log_file.write_text(partial + f"\n[TIMEOUT after {timeout_sec}s]\n", encoding="utf-8")
                result = {
                    "run_id": run_id,
                    "job_id": job_id,
                    "status": "timeout",
                    "returncode": None,
                    "duration_sec": duration,
                    "timeout_sec": timeout_sec,
                    "available_ram_before_mb": avail_before,
                    "available_ram_after_mb": get_available_ram_mb(),
                    "log_file": str(log_file.relative_to(PROJECT_ROOT)).replace("\\", "/"),
                    "summary_lines": [],
                }
                state.append_audit({"ts": datetime.now(timezone.utc).isoformat(), "event": "job_timeout", **result})
                self._send_json(HTTPStatus.GATEWAY_TIMEOUT, result)
        finally:
            with state.state_lock:
                state.current_run_id = None
                state.current_job_id = None
            state.lock.release()


def create_server(host: str = RUNNER_HOST, port: int = RUNNER_PORT, min_ram_mb: int | None = None) -> ThreadingHTTPServer:
    if host not in ("127.0.0.1", "localhost"):
        raise ValueError(f"Bind non autorise ({host}) : seule l'interface locale 127.0.0.1 est permise.")
    token = get_runner_token()
    eff_min = max(4000, min_ram_mb) if min_ram_mb is not None else get_effective_min_ram_mb()
    srv = ThreadingHTTPServer((host, port), RunnerHandler)
    srv.runner_state = RunnerState(token=token, min_ram_mb=eff_min)
    return srv


def parse_args():
    p = argparse.ArgumentParser(description="Micro-runner HTTP local Smart Energy (.venv-delta)")
    p.add_argument("--host", default=RUNNER_HOST)
    p.add_argument("--port", type=int, default=RUNNER_PORT)
    return p.parse_args()


def main() -> int:
    args = parse_args()
    srv = create_server(host=args.host, port=args.port)
    print(
        f"## Smart Energy Windows Runner actif sur http://{args.host}:{args.port} "
        f"| jobs={len(ALLOWED_JOBS)} | min_spark_ram_mb={srv.runner_state.min_ram_mb}",
        flush=True,
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        print("## Smart Energy Windows Runner arrete.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
