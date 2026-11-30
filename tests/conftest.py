"""Shared fixtures: real HIFLD lines around Celilo, Oregon, and a small hand-built table."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest
import shapely
from shapely.geometry import LineString

from transmission_grid.data import load_lines, standardize_lines
from transmission_grid.service import TransmissionLinesService


@pytest.fixture
def data_file() -> Path:
    """Path of the small HIFLD file."""
    return Path(__file__).parent / "fixtures" / "transmission-lines-1.parquet"


@pytest.fixture
def real_lines(data_file) -> pd.DataFrame:
    """Loaded real lines."""
    return load_lines(data_file)


@pytest.fixture
def service() -> TransmissionLinesService:
    """Six hand-built lines: A-B twice, A-B at another place, and three others."""
    rows = [
        ("1", 765, "735 AND ABOVE", "AEP", "A", "B", [(-82, 40), (-81, 40)]),
        ("2", 765, "735 AND ABOVE", "AEP", "B", "A", [(-81, 40), (-82, 40)]),
        ("3", 500, "500", "PJM", "A", "B", [(-100, 35), (-99, 35)]),
        ("4", 345, "345", "Duke", "C", "TAP123", [(-80, 35), (-79, 35)]),
        ("5", 230, "220-287", "AEP", "C", "D", [(-83, 39), (-82, 39)]),
        ("6", -999999, "NOT AVAILABLE", "NOT AVAILABLE", "E", "F", [(-97, 30), (-96, 30)]),
    ]
    frame = pd.DataFrame(
        [
            {
                "source_ID": i,
                "TYPE": "AC; UNDERGROUND" if i == "5" else "AC; OVERHEAD",
                "STATUS": "NOT AVAILABLE" if i == "6" else "IN SERVICE",
                "OWNER": owner,
                "VOLTAGE": float(kv),
                "VOLT_CLASS": volt_class,
                "INFERRED": "Y",
                "SUB_1": first,
                "SUB_2": second,
                "Shape__Length": 1.0,
                "geometry": shapely.to_wkb(LineString(points)),
            }
            for i, kv, volt_class, owner, first, second, points in rows
        ]
    )
    return TransmissionLinesService(standardize_lines(frame))
