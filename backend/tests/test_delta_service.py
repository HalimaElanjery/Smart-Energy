"""Exercise the backend against all ten actual Gold snapshots."""

import pytest

from app.config import GOLD_ROOT
from app.schemas.dashboard import DailyRow, HouseholdRow, MonthlyRow, PeakRow, TariffRow
from app.services.delta_service import DeltaReadError, DeltaService

COUNTS = {
    "daily_consumption": (829, 3),
    "monthly_consumption": (28, 1),
    "household_consumption": (5561, 4994),
    "tariff_analysis": (2, 2),
    "hourly_peak_indicators": (336, 98),
}
MODELS = {
    "daily_consumption": DailyRow,
    "monthly_consumption": MonthlyRow,
    "household_consumption": HouseholdRow,
    "tariff_analysis": TariffRow,
    "hourly_peak_indicators": PeakRow,
}


@pytest.mark.parametrize("source,index", [("batch", 0), ("stream", 1)])
@pytest.mark.parametrize("name", COUNTS)
def test_snapshot_count_and_version(source, index, name):
    snapshot = DeltaService(GOLD_ROOT).open(source, name)
    assert snapshot.version == 1
    count = snapshot.query("SELECT COUNT(*) AS n FROM gold").to_pylist()[0]["n"]
    assert count == COUNTS[name][index]
    sample = snapshot.query("SELECT * FROM gold LIMIT 1")
    assert sample.num_rows == 1
    assert set(sample.column_names) == set(MODELS[name].model_fields)
    MODELS[name].model_validate(sample.to_pylist()[0])


def test_missing_snapshot():
    with pytest.raises(DeltaReadError):
        DeltaService(GOLD_ROOT / "missing").open("batch", "daily_consumption")
