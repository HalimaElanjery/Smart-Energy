"""HTTP contract tests against the real, read-only Gold snapshots."""

import pytest

from app.config import GOLD_ROOT
from app.main import app
from app.routers.dashboard import get_dashboard_service
from app.services.dashboard_service import DashboardService
from app.services.delta_service import DeltaService

ROUTES = {
    "daily": (829, 3),
    "monthly": (28, 1),
    "households": (5561, 4994),
    "tariffs": (2, 2),
    "peaks": (336, 98),
}


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


@pytest.mark.parametrize("source,index", [("batch", 0), ("stream", 1)])
@pytest.mark.parametrize("route", ROUTES)
def test_route_counts(client, source, index, route):
    response = client.get(f"/api/dashboard/{route}", params={"source": source, "limit": 1})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["source"] == source
    assert body["delta_version"] == 1
    assert body["total"] == ROUTES[route][index]
    assert len(body["items"]) == 1
    assert body["items"][0]["data_source"] == ("BATCH" if index == 0 else "REPLAY_SIMULATION")


def test_pagination(client):
    url = "/api/dashboard/households"
    pages = [
        client.get(url, params={"source": "stream", "limit": 3, "offset": offset}).json()
        for offset in (0, 3)
    ]
    ids = [item["lcl_id"] for page in pages for item in page["items"]]
    assert len(ids) == len(set(ids)) == 6
    assert ids == sorted(ids)
    assert pages[0]["total"] == pages[1]["total"] == 4994
    assert client.get(url, params={"offset": 99999}).json()["items"] == []


def test_filters_and_serialization(client):
    daily = client.get("/api/dashboard/daily", params={
        "source": "stream", "start_date": "2014-02-27", "end_date": "2014-02-27"
    }).json()
    assert daily["total"] == 1
    assert daily["items"][0]["reading_date"] == "2014-02-27"
    monthly = client.get("/api/dashboard/monthly", params={
        "source": "stream", "start_month": "2014-02", "end_month": "2014-02"
    }).json()
    assert monthly["items"][0]["mom_pct_change"] is None
    assert monthly["items"][0]["prev_month_total_kwh"] is None
    tariffs = client.get("/api/dashboard/tariffs", params={"source": "stream", "tariff": "Std"}).json()
    assert tariffs["total"] == 1
    assert tariffs["items"][0]["tariff"] == "Std"
    peaks = client.get("/api/dashboard/peaks", params={
        "source": "stream", "hour": 0, "tariff": "Std", "is_peak_window": "false"
    }).json()
    assert peaks["total"] > 0
    assert all(r["hour_london"] == 0 and r["tariff"] == "Std" and not r["is_peak_window"]
               for r in peaks["items"])
    sample = client.get(
        "/api/dashboard/households", params={"source": "batch", "limit": 1}
    )
    assert sample.status_code == 200
    assert sample.json()["items"]
    household_id = sample.json()["items"][0]["lcl_id"]
    assert isinstance(household_id, str) and household_id

    response = client.get(
        "/api/dashboard/households",
        params={"source": "batch", "lcl_id": household_id},
    )
    assert response.status_code == 200
    household = response.json()
    assert household["total"] >= 1
    assert household["items"]
    assert all(row["lcl_id"] == household_id for row in household["items"])
    assert "T" in household["items"][0]["first_ts"]
    assert client.get("/api/dashboard/tariffs", params={"tariff": "absent"}).json()["total"] == 0


def test_summary(client):
    summary = client.get("/api/dashboard/summary", params={"source": "stream"}).json()
    daily = client.get("/api/dashboard/daily", params={"source": "stream"}).json()["items"]
    assert summary["days"] == 3
    assert summary["total_kwh"] == pytest.approx(sum(r["total_kwh"] for r in daily))
    assert summary["n_measures"] == sum(r["n_measures"] for r in daily)
    empty = client.get("/api/dashboard/summary", params={
        "source": "stream", "start_date": "2020-01-01"
    }).json()
    assert empty["days"] == 0
    assert empty["total_kwh"] is None


@pytest.mark.parametrize("route,params", [
    ("daily", {"source": "other"}), ("daily", {"limit": 1001}),
    ("daily", {"limit": 0}), ("daily", {"offset": -1}),
    ("daily", {"start_date": "not-a-date"}),
    ("daily", {"start_date": "2015-01-01", "end_date": "2014-01-01"}),
    ("monthly", {"start_month": "2014-13"}),
    ("monthly", {"start_month": "2014-02", "end_month": "2014-01"}),
    ("peaks", {"hour": 24}), ("peaks", {"day_of_week": 0}),
    ("summary", {"start_date": "2015-01-01", "end_date": "2014-01-01"}),
])
def test_invalid_parameters(client, route, params):
    assert client.get(f"/api/dashboard/{route}", params=params).status_code == 422


def test_unavailable_table_returns_503(client):
    app.dependency_overrides[get_dashboard_service] = lambda: DashboardService(
        DeltaService(GOLD_ROOT / "missing")
    )
    try:
        response = client.get("/api/dashboard/daily")
        assert response.status_code == 503
        assert response.json()["detail"] == "Gold data unavailable"
    finally:
        app.dependency_overrides.pop(get_dashboard_service, None)
