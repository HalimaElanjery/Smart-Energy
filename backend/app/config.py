"""Local Gold table locations and API defaults."""

import os
from pathlib import Path
from typing import Literal

Source = Literal["batch", "stream"]
TableName = Literal[
    "daily_consumption", "monthly_consumption", "household_consumption",
    "tariff_analysis", "hourly_peak_indicators",
]
TABLES = frozenset((
    "daily_consumption", "monthly_consumption", "household_consumption",
    "tariff_analysis", "hourly_peak_indicators",
))
PROJECT_ROOT = Path(__file__).resolve().parents[2]
GOLD_ROOT = Path(os.environ.get(
    "SMART_ENERGY_GOLD_ROOT", str(PROJECT_ROOT / "data" / "lakehouse" / "gold")
)).resolve()
DEFAULT_LIMIT = 100
MAX_LIMIT = 1000
