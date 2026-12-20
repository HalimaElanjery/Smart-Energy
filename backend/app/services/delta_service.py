"""Read-only access to a single Delta snapshot per request."""

from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
from deltalake import DeltaTable, QueryBuilder

from app.config import TABLES, Source, TableName


class DeltaReadError(RuntimeError):
    """A required Gold snapshot could not be read."""


def literal(value: str | int | bool | date) -> str:
    """Format a validated filter value as a DataFusion SQL literal."""
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    return "'" + value.replace("'", "''") + "'"


class Snapshot:
    def __init__(self, table: DeltaTable):
        self.version = table.version()
        self._query = QueryBuilder().register("gold", table)

    def query(self, sql: str) -> pa.Table:
        try:
            return pa.table(self._query.execute(sql).read_all())
        except Exception as exc:
            raise DeltaReadError("Gold snapshot query failed") from exc

    def page(
        self, conditions: list[tuple[str, str, str | int | bool | date]],
        order: tuple[str, ...], limit: int, offset: int,
    ) -> tuple[int, list[dict[str, Any]]]:
        # Column names and operators come exclusively from service code.
        where = ""
        if conditions:
            where = " WHERE " + " AND ".join(
                f"{column} {operator} {literal(value)}"
                for column, operator, value in conditions
            )
        count = self.query(f"SELECT COUNT(*) AS n FROM gold{where}").to_pylist()[0]["n"]
        ordering = ", ".join(f"{column} ASC NULLS LAST" for column in order)
        data = self.query(
            f"SELECT * FROM gold{where} ORDER BY {ordering} LIMIT {limit} OFFSET {offset}"
        )
        return count, data.to_pylist()


class DeltaService:
    def __init__(self, gold_root: Path):
        self.gold_root = gold_root

    def open(self, source: Source, name: TableName) -> Snapshot:
        if source not in ("batch", "stream") or name not in TABLES:
            raise DeltaReadError("Unknown Gold table")
        try:
            return Snapshot(DeltaTable(str(self.gold_root / source / name)))
        except Exception as exc:
            raise DeltaReadError("Gold snapshot unavailable") from exc
