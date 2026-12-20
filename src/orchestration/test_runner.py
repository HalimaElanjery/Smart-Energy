"""Tests legers (sans Spark) de securite, verrouillage et controle RAM du micro-runner."""
import json
from pathlib import Path
import threading
import time
import urllib.error
import urllib.request

from src.orchestration.runner_config import PROJECT_ROOT, RUNNER_HOST, get_runner_token
from src.orchestration.windows_runner import create_server, evaluate_ram_guard


def http_json(url: str, method: str = "GET", payload: dict | None = None, token: str | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def run_all_tests() -> dict:
    token = get_runner_token()
    test_port = 8090
    srv = create_server(host=RUNNER_HOST, port=test_port, min_ram_mb=4000)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()

    results = {}
    base = f"http://{RUNNER_HOST}:{test_port}"
    try:
        # 1. Disponibilite HTTP (/health) + operation legere whitelisted
        c_health, b_health = http_json(f"{base}/health")
        assert c_health == 200 and b_health["status"] == "ok", f"Health KO: {c_health} {b_health}"
        assert b_health["bind"] == f"127.0.0.1:{test_port}"

        c_light, b_light = http_json(f"{base}/run", method="POST", payload={"job_id": "light_env_check"}, token=token)
        assert c_light == 200 and b_light["status"] == "success", f"Light job KO: {c_light} {b_light}"
        assert token not in json.dumps(b_light), "Secret detecte dans la reponse!"
        results["http_health_and_light_job"] = {
            "health_code": c_health,
            "light_job_code": c_light,
            "light_job_duration_sec": b_light["duration_sec"],
            "log_file": b_light["log_file"],
            "passed": True,
        }

        # 2. Authentification (sans jeton et mauvais jeton)
        c_noauth, _ = http_json(f"{base}/jobs")
        c_badauth, _ = http_json(f"{base}/run", method="POST", payload={"job_id": "light_env_check"}, token="invalid-token")
        assert c_noauth == 401 and c_badauth == 401
        results["authentication"] = {
            "no_token_code": c_noauth,
            "bad_token_code": c_badauth,
            "passed": True,
        }

        # 3. Refus requetes non autorisees (job inconnu / commande arbitraire / chemin)
        c_unknown, b_unknown = http_json(f"{base}/run", method="POST", payload={"job_id": "rm_rf_all"}, token=token)
        c_cmd, b_cmd = http_json(
            f"{base}/run",
            method="POST",
            payload={"job_id": "light_env_check", "command": "whoami"},
            token=token,
        )
        c_path, b_path = http_json(
            f"{base}/run",
            method="POST",
            payload={"job_id": "light_env_check", "script_path": "C:/Windows/System32/cmd.exe"},
            token=token,
        )
        assert c_unknown == 403 and c_cmd == 400 and c_path == 400
        results["whitelist_and_rejection"] = {
            "unknown_job_code": c_unknown,
            "arbitrary_command_code": c_cmd,
            "arbitrary_path_code": c_path,
            "passed": True,
        }

        # 4. Verrouillage des executions simultanees (light_lock_test = 3s vs 2e requete concurrente)
        first_res: dict = {}

        def _run_first():
            first_res["code"], first_res["body"] = http_json(
                f"{base}/run", method="POST", payload={"job_id": "light_lock_test"}, token=token
            )

        bg = threading.Thread(target=_run_first)
        bg.start()
        time.sleep(0.6)
        c_conf, b_conf = http_json(f"{base}/run", method="POST", payload={"job_id": "light_env_check"}, token=token)
        bg.join(timeout=15)
        assert first_res["code"] == 200, f"Premier job attendu 200, recu {first_res}"
        assert c_conf == 409 and b_conf["error"] == "RUNNER_BUSY", f"Conflit attendu 409, recu {c_conf} {b_conf}"
        results["concurrency_lock"] = {
            "first_job_code": first_res["code"],
            "concurrent_job_code": c_conf,
            "concurrent_error": b_conf["error"],
            "passed": True,
        }

        # 5. Controle RAM (< 4000 Mo refuse sans lancer Spark) : test unitaire + test HTTP reel avec seuil eleve
        ok_low, msg_low = evaluate_ram_guard(requires_spark=True, available_mb=3500, min_ram_mb=4000)
        ok_high, msg_high = evaluate_ram_guard(requires_spark=True, available_mb=4500, min_ram_mb=4000)
        assert (not ok_low) and ok_high

        ram_srv = create_server(host=RUNNER_HOST, port=8091, min_ram_mb=999999)
        t_ram = threading.Thread(target=ram_srv.serve_forever, daemon=True)
        t_ram.start()
        try:
            c_ram, b_ram = http_json(
                f"http://{RUNNER_HOST}:8091/run",
                method="POST",
                payload={"job_id": "verify_bronze"},
                token=token,
            )
            assert c_ram == 503 and b_ram["error"] == "INSUFFICIENT_RAM", f"RAM guard KO: {c_ram} {b_ram}"
        finally:
            ram_srv.shutdown()
            ram_srv.server_close()

        results["ram_guard"] = {
            "unit_3500_vs_4000_allowed": ok_low,
            "unit_4500_vs_4000_allowed": ok_high,
            "http_insufficient_ram_code": c_ram,
            "http_error": b_ram["error"],
            "observed_available_ram_mb": b_ram["available_ram_mb"],
            "passed": True,
        }
    finally:
        srv.shutdown()
        srv.server_close()

    return results


def main() -> int:
    res = run_all_tests()
    out_dir = PROJECT_ROOT / "reports" / "orchestration"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "runner_security_test.json"
    out_path.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
    print("## [RUNNER_TESTS_OK] " + json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
