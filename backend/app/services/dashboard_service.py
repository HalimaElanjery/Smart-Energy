"""Dashboard queries, aligned with the Gold table granularities."""

from datetime import date
from typing import Any

from app.config import Source, TableName
from app.schemas.dashboard import Summary
from app.services.delta_service import DeltaService, literal


ORDER = {
    "daily_consumption": ("reading_date",),
    "monthly_consumption": ("month",),
    "household_consumption": ("lcl_id",),
    "tariff_analysis": ("tariff",),
    "hourly_peak_indicators": ("day_of_week_london", "hour_london", "tariff"),
}


class DashboardService:
    def __init__(self, delta: DeltaService):
        self.delta = delta

    def page(
        self, source: Source, table: TableName,
        conditions: list[tuple[str, str, str | int | bool | date]], limit: int, offset: int,
    ) -> dict[str, Any]:
        snapshot = self.delta.open(source, table)
        total, items = snapshot.page(conditions, ORDER[table], limit, offset)
        return {
            "source": source, "delta_version": snapshot.version,
            "total": total, "limit": limit, "offset": offset, "items": items,
        }

    def summary(
        self, source: Source, start_date: date | None, end_date: date | None,
    ) -> Summary:
        snapshot = self.delta.open(source, "daily_consumption")
        predicates = []
        if start_date:
            predicates.append(f"reading_date >= DATE {literal(start_date.isoformat())}")
        if end_date:
            predicates.append(f"reading_date <= DATE {literal(end_date.isoformat())}")
        where = " WHERE " + " AND ".join(predicates) if predicates else ""
        row = snapshot.query(
            "SELECT MIN(reading_date) AS start_date, MAX(reading_date) AS end_date, "
            "COUNT(*) AS days, SUM(total_kwh) AS total_kwh, "
            "SUM(n_measures) AS n_measures, BOOL_OR(is_partial_period) AS is_partial_period "
            f"FROM gold{where}"
        ).to_pylist()[0]
        return Summary(source=source, delta_version=snapshot.version, **row)
