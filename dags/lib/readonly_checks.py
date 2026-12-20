"""Controles en lecture seule : reseau, fichiers, base MLflow. Aucune ecriture."""
import os
from pathlib import Path
import socket
import sqlite3
import struct
import urllib.request


def tcp_open(host: str, port: int, timeout: float = 5) -> None:
    with socket.create_connection((host, port), timeout=timeout):
        return


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = []
    remaining = size
    while remaining:
        part = sock.recv(remaining)
        if not part:
            raise RuntimeError("Reponse Kafka interrompue.")
        chunks.append(part)
        remaining -= len(part)
    return b"".join(chunks)


def _encode_string(value: str) -> bytes:
    raw = value.encode("utf-8")
    return struct.pack(">h", len(raw)) + raw


def _kafka_request(sock: socket.socket, api_key: int, api_version: int, body: bytes) -> bytes:
    header = struct.pack(">hhi", api_key, api_version, 1) + _encode_string("se-airflow-ro")
    packet = header + body
    sock.sendall(struct.pack(">i", len(packet)) + packet)
    raw_len = _recv_exact(sock, 4)
    return _recv_exact(sock, struct.unpack(">i", raw_len)[0])


class _Reader:
    def __init__(self, raw: bytes):
        self.raw = raw
        self.pos = 0

    def i16(self) -> int:
        value = struct.unpack_from(">h", self.raw, self.pos)[0]
        self.pos += 2
        return value

    def i32(self) -> int:
        value = struct.unpack_from(">i", self.raw, self.pos)[0]
        self.pos += 4
        return value

    def i64(self) -> int:
        value = struct.unpack_from(">q", self.raw, self.pos)[0]
        self.pos += 8
        return value

    def text(self) -> str:
        length = self.i16()
        if length < 0:
            raise RuntimeError("Chaine Kafka attendue.")
        raw = self.raw[self.pos:self.pos + length]
        self.pos += length
        return raw.decode("utf-8")

    def array_len(self) -> int:
        count = self.i32()
        if count < 0:
            raise RuntimeError("Tableau Kafka attendu.")
        return count


def kafka_topic_end_offsets(host: str, port: int, topics: list[str]) -> dict[str, int]:
    """Lit les offsets de fin. Aucun groupe de consommateurs, aucun changement d'offset."""
    return _list_latest_offsets(host, port, topics)


def _list_latest_offsets(host: str, port: int, topics: list[str]) -> dict[str, int]:
    with socket.create_connection((host, port), timeout=8) as sock:
        body = struct.pack(">i", -1)  # replica_id
        body += struct.pack(">i", len(topics))
        for topic in topics:
            body += _encode_string(topic)
            body += struct.pack(">i", 1)  # une partition
            body += struct.pack(">i", 0)  # partition 0
            body += struct.pack(">q", -1)  # timestamp -1 = dernier offset
        raw = _kafka_request(sock, api_key=2, api_version=1, body=body)
    # Kafka 4.4 renvoie un throttle_time_ms (int32) avant les topics.
    reader = _Reader(raw)
    reader.i32()
    offsets = {}
    for _ in range(reader.array_len()):
        name = reader.text()
        if reader.array_len() != 1:
            raise RuntimeError(f"Nombre de partitions inattendu pour {name}.")
        partition = reader.i32()
        error_code = reader.i16()
        reader.i64()  # timestamp
        offset = reader.i64()
        if partition != 0 or error_code != 0:
            raise RuntimeError(f"Lecture d'offset refusee pour {name} (partition {partition}, code {error_code}).")
        offsets[name] = offset
    missing = [topic for topic in topics if topic not in offsets]
    if missing:
        raise RuntimeError("Topics absents de la reponse Kafka : " + ", ".join(missing))
    return offsets


def http_json(url: str, timeout: int = 8) -> dict:
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        import json
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} pour {url}")
        return json.loads(resp.read().decode("utf-8"))


def require_dirs(paths: list[Path]) -> list[str]:
    found = []
    for path in paths:
        if not path.is_dir():
            raise RuntimeError(f"Dossier absent ou illisible : {path}")
        found.append(str(path))
    return found


def mlflow_tracking_summary(db_path: str) -> dict:
    """Lit la base MLflow en lecture seule. N'ouvre pas la table des secrets."""
    uri = f"file:{db_path}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    try:
        expected = ("SmartEnergy_ML_v1", "SmartEnergy_ML_v2")
        experiments = {}
        for name, count in conn.execute(
            """
            SELECT e.name, COUNT(r.run_uuid)
            FROM experiments e
            LEFT JOIN runs r ON r.experiment_id = e.experiment_id
            WHERE e.name IN ('SmartEnergy_ML_v1', 'SmartEnergy_ML_v2')
            GROUP BY e.name
            ORDER BY e.name
            """
        ):
            experiments[name] = count
        missing = [name for name in expected if name not in experiments]
        if missing:
            raise RuntimeError("Experiences absentes : " + ", ".join(missing))
        if any(experiments[name] != 3 for name in expected):
            raise RuntimeError(f"Nombre de runs inattendu : {experiments}")
        metric_rows = list(conn.execute(
            """
            SELECT e.name, r.run_uuid, m.key
            FROM experiments e
            JOIN runs r ON r.experiment_id = e.experiment_id
            JOIN latest_metrics m ON m.run_uuid = r.run_uuid
            WHERE e.name IN ('SmartEnergy_ML_v1', 'SmartEnergy_ML_v2')
              AND m.key IN ('test_rmse', 'test_mae', 'test_r2', 'test_wape')
            """
        ))
        by_run = {}
        for _exp, run_uuid, key in metric_rows:
            by_run.setdefault(run_uuid, set()).add(key)
        if len(by_run) != 6 or any(len(keys) != 4 for keys in by_run.values()):
            raise RuntimeError("Metriques Test incompletes sur les 6 runs.")
        versions = [row[0] for row in conn.execute(
            "SELECT version FROM model_versions WHERE name = 'SmartEnergy_GBT_v2' ORDER BY version"
        )]
        if versions != ["1"] and versions != [1]:
            raise RuntimeError(f"Version du modele inattendue : {versions}")
        return {
            "experiments": experiments,
            "runs_with_test_metrics": len(by_run),
            "model": "SmartEnergy_GBT_v2",
            "model_version": str(versions[0]),
        }
    finally:
        conn.close()


def ro_root() -> Path:
    return Path(os.environ.get("SE_RO_ROOT", "/opt/airflow/ro"))
