"""Read-only validation of the ten local Gold Delta snapshots.

Run with .venv-dashboard\\Scripts\\python.exe -B scripts\\validate_gold_deltars.py
The report is printed to stdout. No data files are written.
"""

import hashlib
import json
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable


GOLD = Path(__file__).resolve().parents[1] / "data" / "lakehouse" / "gold"
COUNTS = {
    "daily_consumption": (829, 3),
    "monthly_consumption": (28, 1),
    "household_consumption": (5561, 4994),
    "tariff_analysis": (2, 2),
    "hourly_peak_indicators": (336, 98),
}
SCHEMAS = {
    "daily_consumption": (
        "reading_date:date n_households:long n_measures:long total_kwh:double "
        "n_distinct_slots:integer avg_kwh_per_measure:double "
        "avg_kwh_per_household:double is_partial_period:boolean "
        "data_source:string gold_processed_at:timestamp"
    ),
    "monthly_consumption": (
        "month:string n_households:long n_measures:long total_kwh:double "
        "n_days_present:integer n_distinct_slots:integer "
        "expected_days_in_month:integer expected_slots_in_month:integer "
        "is_partial_period:boolean avg_kwh_per_measure:double "
        "avg_kwh_per_household:double prev_month_total_kwh:double "
        "mom_pct_change:double data_source:string gold_processed_at:timestamp"
    ),
    "household_consumption": (
        "lcl_id:string tariff:string n_measures:long total_kwh:double "
        "max_kwh:double first_ts:timestamp last_ts:timestamp "
        "avg_kwh_per_measure:double expected_slots:long completeness_pct:double "
        "is_partial_period:boolean data_source:string gold_processed_at:timestamp"
    ),
    "tariff_analysis": (
        "tariff:string n_households:long n_measures:long total_kwh:double "
        "max_kwh:double avg_kwh_per_measure:double avg_kwh_per_household:double "
        "data_source:string gold_processed_at:timestamp"
    ),
    "hourly_peak_indicators": (
        "hour_london:integer day_of_week_london:integer tariff:string "
        "n_households:long n_measures:long total_kwh:double max_kwh:double "
        "avg_kwh_per_measure:double is_weekend:boolean is_peak_window:boolean "
        "share_of_tariff_kwh_pct:double peak_kwh_share_in_tariff_pct:double "
        "data_source:string gold_processed_at:timestamp"
    ),
}


def fingerprint(root: Path) -> dict:
    """Record names, sizes, modification times and content hashes."""
    result = {}
    for path in sorted(root.rglob("*")):
        if path.is_file():
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            stat = path.stat()
            result[str(path.relative_to(root))] = (
                stat.st_size, stat.st_mtime_ns, digest.hexdigest()
            )
    return result


def logical_type(dtype: pa.DataType) -> str:
    # Compare Delta logical types, allowing Arrow timestamp units/time zones.
    if pa.types.is_timestamp(dtype):
        return "timestamp"
    if pa.types.is_date(dtype):
        return "date"
    if pa.types.is_int64(dtype):
        return "long"
    if pa.types.is_int32(dtype):
        return "integer"
    if pa.types.is_float64(dtype):
        return "double"
    if (pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
            or pa.types.is_string_view(dtype)):
        return "string"
    if pa.types.is_boolean(dtype):
        return "boolean"
    return str(dtype)


def main() -> int:
    if not GOLD.is_dir():
        print(f"Gold directory missing: {GOLD}")
        return 1
    before = fingerprint(GOLD)
    results = []
    for index, source in enumerate(("batch", "stream")):
        for name, expected in COUNTS.items():
            row = {"source": source, "table": name, "expected_rows": expected[index]}
            try:
                table = DeltaTable(str(GOLD / source / name))
                row["delta_version"] = table.version()
                data = table.to_pyarrow_table(engine="datafusion")
                row["read_rows"] = data.num_rows
                expected_schema = dict(item.split(":") for item in SCHEMAS[name].split())
                actual_schema = {field.name: logical_type(field.type) for field in data.schema}
                row["schema_compatible"] = actual_schema == expected_schema
                if not row["schema_compatible"]:
                    row["actual_schema"] = actual_schema
                row["result"] = (
                    "PASS" if data.num_rows == expected[index]
                    and row["schema_compatible"] and table.version() == 1
                    else "FAIL"
                )
            except Exception as exc:
                row["result"] = "FAIL"
                row["error"] = f"{type(exc).__name__}: {exc}"
            results.append(row)
    unchanged = before == fingerprint(GOLD)
    print(json.dumps({"tables": results, "gold_files_unchanged": unchanged}, indent=2))
    return 0 if unchanged and all(r["result"] == "PASS" for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
