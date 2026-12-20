"""Typed responses for the Gold dashboard."""

from datetime import date, datetime
from typing import Generic, TypeVar

from pydantic import BaseModel

from app.config import Source

T = TypeVar("T")


class GoldRow(BaseModel):
    data_source: str | None = None
    gold_processed_at: datetime | None = None


class DailyRow(GoldRow):
    reading_date: date | None = None
    n_households: int | None = None
    n_measures: int | None = None
    total_kwh: float | None = None
    n_distinct_slots: int | None = None
    avg_kwh_per_measure: float | None = None
    avg_kwh_per_household: float | None = None
    is_partial_period: bool | None = None


class MonthlyRow(GoldRow):
    month: str | None = None
    n_households: int | None = None
    n_measures: int | None = None
    total_kwh: float | None = None
    n_days_present: int | None = None
    n_distinct_slots: int | None = None
    expected_days_in_month: int | None = None
    expected_slots_in_month: int | None = None
    is_partial_period: bool | None = None
    avg_kwh_per_measure: float | None = None
    avg_kwh_per_household: float | None = None
    prev_month_total_kwh: float | None = None
    mom_pct_change: float | None = None


class HouseholdRow(GoldRow):
    lcl_id: str | None = None
    tariff: str | None = None
    n_measures: int | None = None
    total_kwh: float | None = None
    max_kwh: float | None = None
    first_ts: datetime | None = None
    last_ts: datetime | None = None
    avg_kwh_per_measure: float | None = None
    expected_slots: int | None = None
    completeness_pct: float | None = None
    is_partial_period: bool | None = None


class TariffRow(GoldRow):
    tariff: str | None = None
    n_households: int | None = None
    n_measures: int | None = None
    total_kwh: float | None = None
    max_kwh: float | None = None
    avg_kwh_per_measure: float | None = None
    avg_kwh_per_household: float | None = None


class PeakRow(GoldRow):
    hour_london: int | None = None
    day_of_week_london: int | None = None
    tariff: str | None = None
    n_households: int | None = None
    n_measures: int | None = None
    total_kwh: float | None = None
    max_kwh: float | None = None
    avg_kwh_per_measure: float | None = None
    is_weekend: bool | None = None
    is_peak_window: bool | None = None
    share_of_tariff_kwh_pct: float | None = None
    peak_kwh_share_in_tariff_pct: float | None = None


class Page(BaseModel, Generic[T]):
    source: Source
    delta_version: int
    total: int
    limit: int
    offset: int
    items: list[T]


class Summary(BaseModel):
    source: Source
    delta_version: int
    start_date: date | None
    end_date: date | None
    days: int
    total_kwh: float | None
    n_measures: int | None
    is_partial_period: bool | None


class Health(BaseModel):
    status: str = "ok"
    service: str = "smart-energy-dashboard"
