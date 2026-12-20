"""Genere le fichier de rejeu (SIMULATION de flux) depuis Bronze : releves bruts des 26 et 27 fevrier 2014.

Lit uniquement les fichiers declares dans le journal Delta (les fichiers orphelins, par exemple vides
apres une ecriture interrompue, sont ignores). Aucun nettoyage ici : le Silver du flux le fera.
"""
import argparse
import json
import time
from pathlib import Path
from urllib.parse import unquote

import pyarrow.dataset as ds

PROJECT_ROOT = Path(__file__).resolve().parents[2]
parser = argparse.ArgumentParser()
parser.add_argument("--start", default="2014-02-26")
parser.add_argument("--end", default="2014-02-28 00:00:00.0000000")
parser.add_argument("--out", default=r"data\interim\replay_stream.ndjson")
args = parser.parse_args()

t0 = time.time()
bronze = PROJECT_ROOT / "data" / "lakehouse" / "bronze" / "readings"

live, rows_from_log, missing_stats = {}, 0, 0
for commit in sorted((bronze / "_delta_log").glob("*.json")):
    for line in commit.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        action = json.loads(line)
        if "add" in action:
            live[unquote(action["add"]["path"])] = action["add"].get("stats")
        elif "remove" in action:
            live.pop(unquote(action["remove"]["path"]), None)
for stats in live.values():
    if stats:
        rows_from_log += json.loads(stats).get("numRecords", 0)
    else:
        missing_stats += 1
files = [str(bronze / p) for p in live]
empty = [p for p in files if Path(p).stat().st_size == 0]
print("## fichiers declares dans le journal Delta :", len(files), "| vides :", len(empty))
print("## lignes Bronze d'apres le journal       :", rows_from_log, "(attendu 167932474)",
      f"| fichiers sans statistiques : {missing_stats}")
if empty:
    raise SystemExit("## ECHEC : un fichier declare est vide")

dataset = ds.dataset(files, format="parquet")
flt = (ds.field("datetime_raw") >= args.start) & (ds.field("datetime_raw") <= args.end)
table = dataset.scanner(
    columns=["lcl_id", "tariff_type", "datetime_raw", "kwh_raw"], filter=flt, batch_size=200_000
).to_table()
table = table.sort_by([("datetime_raw", "ascending"), ("lcl_id", "ascending")])

out = PROJECT_ROOT / args.out
out.parent.mkdir(parents=True, exist_ok=True)
n, n_null, keys = 0, 0, set()
with open(out, "w", encoding="utf-8", newline="\n") as f:
    for row in table.to_pylist():
        row["source_system"] = "REPLAY_SIMULATION"
        f.write(json.dumps(row, separators=(",", ":")) + "\n")
        n += 1
        keys.add((row["lcl_id"], row["datetime_raw"]))
        if (row["kwh_raw"] or "").strip() == "Null":
            n_null += 1

dts = table.column("datetime_raw").to_pylist()
print("## messages ecrits         :", n)
print("## foyers distincts        :", len({k[0] for k in keys}))
print("## periode                 :", dts[0], "->", dts[-1])
print("## doublons (foyer, heure) :", n - len(keys))
print("## valeurs 'Null'          :", n_null)
print("## fichier                 :", out, f"({out.stat().st_size / 1e6:.0f} Mo)")
print("## duree (s)               :", round(time.time() - t0))
