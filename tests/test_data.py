"""Tests for loading and generating transmission line records."""

import numpy as np
import pandas as pd
import pytest

from transmission_grid.config import SyntheticGridConfig
from transmission_grid.data import generate_synthetic_lines, load_lines, standardize_lines


def test_standardize_marks_missing_voltage_and_adds_aliases():
    raw = pd.DataFrame(
        {"VOLTAGE": [345, -999999], "START_LAT": [1.0, 2.0], "START_LON": [3.0, 4.0]}
    )
    out = standardize_lines(raw)
    assert out["VOLTAGE"].iloc[0] == 345
    assert np.isnan(out["VOLTAGE"].iloc[1])
    assert out["latitude"].tolist() == [1.0, 2.0]
    assert out["longitude"].tolist() == [3.0, 4.0]


def test_synthetic_grid_is_seeded_and_has_article_columns():
    cfg = SyntheticGridConfig(n_lines=500)
    first, second = generate_synthetic_lines(cfg), generate_synthetic_lines(cfg)
    pd.testing.assert_frame_equal(first, second)
    for column in ("ID", "VOLTAGE", "VOLT_CLASS", "OWNER", "STATUS", "TYPE", "SUB_1", "SUB_2"):
        assert column in first.columns
    assert set(first["VOLTAGE"]) <= set(cfg.voltages_kv)
    assert set(first.loc[first["VOLTAGE"] >= 345, "VOLT_CLASS"]) == {"345-765"}
    other = generate_synthetic_lines(SyntheticGridConfig(n_lines=500, seed=7))
    assert not first["SUB_1"].equals(other["SUB_1"])


@pytest.mark.parametrize("suffix", [".csv", ".parquet"])
def test_load_lines_reads_csv_and_parquet(tmp_path, lines, suffix):
    path = tmp_path / f"lines{suffix}"
    raw = lines.drop(columns=["latitude", "longitude"])
    raw.to_csv(path, index=False) if suffix == ".csv" else raw.to_parquet(path)
    loaded = load_lines(path)
    assert len(loaded) == len(lines)
    assert loaded["VOLTAGE"].isna().sum() == 1


def test_load_lines_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_lines(tmp_path / "absent.parquet")
