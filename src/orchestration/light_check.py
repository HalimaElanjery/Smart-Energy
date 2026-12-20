"""Sonde legere (sans Spark) pour verifier l'environnement Windows et le verrouillage."""
import argparse
import ctypes
import json
import os
from pathlib import Path
import shutil
import sys
import time

PROJECT_ROOT = Path(__file__).resolve().parents[2]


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


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sleep", type=float, default=0.0)
    args = parser.parse_args()

    sleep_sec = max(0.0, min(args.sleep, 10.0))
    if sleep_sec > 0:
        time.sleep(sleep_sec)

    disk_d = shutil.disk_usage("D:\\")
    payload = {
        "python_executable": sys.executable,
        "python_version": sys.version.split()[0],
        "project_root_exists": PROJECT_ROOT.exists(),
        "venv_delta_active": ".venv-delta" in sys.executable.lower(),
        "java_home_exists": Path(os.environ.get("JAVA_HOME", "")).exists(),
        "hadoop_winutils_exists": Path(os.environ.get("HADOOP_HOME", ""), "bin", "winutils.exe").exists(),
        "available_ram_mb": get_available_ram_mb(),
        "disk_d_free_gb": round(disk_d.free / (1024**3), 2),
        "slept_sec": sleep_sec,
    }
    print("## [LIGHT_CHECK] " + json.dumps(payload, ensure_ascii=False))
    return 0 if (payload["project_root_exists"] and payload["venv_delta_active"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
