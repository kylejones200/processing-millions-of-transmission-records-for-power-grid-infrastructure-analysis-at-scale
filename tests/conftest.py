"""Shared fixtures: a small hand-built transmission line table with known answers."""

import pandas as pd
import pytest

from transmission_grid.data import standardize_lines
from transmission_grid.service import TransmissionLinesService


@pytest.fixture
def lines() -> pd.DataFrame:
    """Six lines: two parallel 765 kV lines A-B, one 500 kV, one 345 kV, one 230 kV,
    one with the HIFLD -999999 voltage code and a placeholder owner."""
    raw = pd.DataFrame(
        {
            "ID": [1, 2, 3, 4, 5, 6],
            "VOLTAGE": [765, 765, 500, 345, 230, -999999],
            "VOLT_CLASS": ["345-765", "345-765", "345-765", "345-765", "220-287", "-999999"],
            "OWNER": ["AEP", "AEP", "PJM", "Duke Energy", "AEP", "NOT AVAILABLE"],
            "STATE": ["OH", "OH", "PA", "NC", "OH", "TX"],
            "STATUS": ["IN SERVICE"] * 5 + ["PROPOSED"],
            "TYPE": ["OVERHEAD"] * 4 + ["UNDERGROUND", "OVERHEAD"],
            "START_LAT": [40.0, 40.0, 41.0, 35.0, 39.0, None],
            "START_LON": [-82.0, -82.0, -77.0, -80.0, -83.0, None],
            "END_LAT": [41.0, 41.0, 42.0, 36.0, 39.5, 30.0],
            "END_LON": [-81.0, -81.0, -76.0, -79.0, -82.5, -97.0],
            # Feet: 5,280 ft = 1 mile, so miles are easy to check by hand.
            "SHAPE__Length": [52800.0, 52800.0, 26400.0, 10560.0, 5280.0, 5280.0],
            "SUB_1": ["A", "A", "C", "E", "A", "G"],
            "SUB_2": ["B", "B", "D", "F", "H", "I"],
        }
    )
    return standardize_lines(raw)


@pytest.fixture
def service(lines: pd.DataFrame) -> TransmissionLinesService:
    """Service over the hand-built table with the article's settings."""
    return TransmissionLinesService(lines)
