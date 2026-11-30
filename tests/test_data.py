"""Lengths, ends and voltage codes."""

from __future__ import annotations

import numpy as np
import pytest
import shapely
from shapely.geometry import LineString, MultiLineString

from transmission_grid.analysis import check_shape_length
from transmission_grid.config import COL_MILES, COL_VOLTAGE, resolve_data_file
from transmission_grid.data import find_ends, measure_lengths


def test_geodesic_length_known_values():
    geometry = np.array(
        [
            LineString([(0, 0), (1, 0)]),
            LineString([(0, 60), (1, 60)]),
            MultiLineString([[(0, 0), (1, 0)], [(5, 0), (6, 0)]]),
        ]
    )
    geodesic, mercator = measure_lengths(geometry)
    # One degree of longitude: 111,319.49 m on the WGS84 equator, 55,800 m at 60 degrees.
    assert geodesic[0] == pytest.approx(111_319.49, abs=0.01)
    assert geodesic[1] == pytest.approx(55_800, abs=5)
    assert geodesic[2] == pytest.approx(2 * geodesic[0])
    # Web Mercator keeps the equatorial length at every latitude.
    assert mercator == pytest.approx([mercator[0], mercator[0], 2 * mercator[0]])


def test_ends_of_multipart_lines():
    geometry = np.array([MultiLineString([[(0, 0), (1, 0)], [(5, 0), (6, 1)]])])
    assert find_ends(geometry).tolist() == [[0, 0, 6, 1]]


def test_shape_length_column_is_web_mercator_not_ground_length(real_lines):
    low, middle, high = check_shape_length(real_lines)
    assert middle == pytest.approx(1.0, abs=1e-3)
    ground_m = real_lines[COL_MILES] * 1609.344
    assert (real_lines["Shape__Length"] / ground_m).median() > 1.3  # 45 degrees north


def test_missing_voltage_is_nan(service):
    voltages = service.lines_data[COL_VOLTAGE]
    assert voltages.isna().sum() == 1
    assert voltages.min() == 230


def test_geometry_is_decoded(real_lines):
    assert shapely.is_geometry(real_lines["geometry"].to_numpy()).all()


def test_missing_file_names_the_download_command(tmp_path):
    with pytest.raises(FileNotFoundError, match="transmission_grid.download"):
        resolve_data_file(tmp_path / "none.parquet")
