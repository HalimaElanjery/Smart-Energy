"""Dashboard HTTP endpoints."""

from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query

from app.config import DEFAULT_LIMIT, GOLD_ROOT, MAX_LIMIT, Source
from app.schemas.dashboard import (
    DailyRow, Health, HouseholdRow, MonthlyRow, Page, PeakRow, Summary, TariffRow,
)
from app.services.dashboard_service import DashboardService
from app.services.delta_service import DeltaService

router = APIRouter()
dashboard = APIRouter(prefix="/api/dashboard", tags=["Dashboard"])

Limit = Annotated[int, Query(ge=1, le=MAX_LIMIT)]
Offset = Annotated[int, Query(ge=0)]
Month = Annotated[str, Query(pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$")]
Hour = Annotated[int, Query(ge=0, le=23)]
Day = Annotated[int, Query(ge=1, le=7)]


def get_dashboard_service() -> DashboardService:
    return DashboardService(DeltaService(GOLD_ROOT))


Service = Annotated[DashboardService, Depends(get_dashboard_service)]


def check_range(start, end) -> None:
    if start is not None and end is not None and start > end:
        raise HTTPException(status_code=422, detail="Start must be before or equal to end")


@router.get("/health", response_model=Health, tags=["Health"])
def health() -> Health:
    """Indicate that the API process is responding."""
    return Health()


@dashboard.get("/summary", response_model=Summary)
def summary(
    service: Service, source: Source = "batch",
    start_date: date | None = None, end_date: date | None = None,
) -> Summary:
    """Aggregate daily rows over an inclusive date range."""
    check_range(start_date, end_date)
    return service.summary(source, start_date, end_date)


@dashboard.get("/daily", response_model=Page[DailyRow])
def daily(
    service: Service, source: Source = "batch",
    start_date: date | None = None, end_date: date | None = None,
    limit: Limit = DEFAULT_LIMIT, offset: Offset = 0,
):
    """Return daily consumption in ascending date order."""
    check_range(start_date, end_date)
    filters = []
    if start_date:
        filters.append(("reading_date", ">=", start_date))
    if end_date:
        filters.append(("reading_date", "<=", end_date))
    return service.page(source, "daily_consumption", filters, limit, offset)


@dashboard.get("/monthly", response_model=Page[MonthlyRow])
def monthly(
    service: Service, source: Source = "batch",
    start_month: Month | None = None, end_month: Month | None = None,
    limit: Limit = DEFAULT_LIMIT, offset: Offset = 0,
):
    """Return monthly consumption in ascending month order."""
    check_range(start_month, end_month)
    filters = []
    if start_month:
        filters.append(("month", ">=", start_month))
    if end_month:
        filters.append(("month", "<=", end_month))
    return service.page(source, "monthly_consumption", filters, limit, offset)


@dashboard.get("/tariffs", response_model=Page[TariffRow])
def tariffs(
    service: Service, source: Source = "batch", tariff: str | None = None,
    limit: Limit = DEFAULT_LIMIT, offset: Offset = 0,
):
    """Return tariff aggregates for the selected source."""
    filters = [("tariff", "=", tariff)] if tariff is not None else []
    return service.page(source, "tariff_analysis", filters, limit, offset)


@dashboard.get("/peaks", response_model=Page[PeakRow])
def peaks(
    service: Service, source: Source = "batch", tariff: str | None = None,
    hour: Hour | None = None, day_of_week: Day | None = None,
    is_peak_window: bool | None = None, is_weekend: bool | None = None,
    limit: Limit = DEFAULT_LIMIT, offset: Offset = 0,
):
    """Return London hour, weekday and tariff profiles."""
    filters = [
        (column, "=", value) for column, value in (
            ("tariff", tariff), ("hour_london", hour),
            ("day_of_week_london", day_of_week), ("is_peak_window", is_peak_window),
            ("is_weekend", is_weekend),
        ) if value is not None
    ]
    return service.page(source, "hourly_peak_indicators", filters, limit, offset)


@dashboard.get("/households", response_model=Page[HouseholdRow])
def households(
    service: Service, source: Source = "batch", tariff: str | None = None,
    lcl_id: str | None = None, limit: Limit = DEFAULT_LIMIT, offset: Offset = 0,
):
    """Return household aggregates ordered by meter identifier."""
    filters = [
        (column, "=", value) for column, value in
        (("tariff", tariff), ("lcl_id", lcl_id)) if value is not None
    ]
    return service.page(source, "household_consumption", filters, limit, offset)
