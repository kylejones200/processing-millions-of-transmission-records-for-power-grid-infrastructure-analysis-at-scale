"""Tests for the corridor, hierarchy, territory, map and capacity analyses."""

import json

import numpy as np
import pandas as pd
import pytest

from transmission_grid.analysis import (
    analyze_corridor_capacity,
    analyze_voltage_hierarchy,
    assign_line_capacity,
    create_interactive_grid_map,
    identify_critical_corridors,
    map_utility_territories,
)


def test_critical_corridor_score_matches_article_formula(service):
    corridors = identify_critical_corridors(service)
    top = corridors.iloc[0]
    assert (top["substation_1"], top["substation_2"]) == ("A", "B")
    assert top["parallel_lines"] == 2
    assert top["owners"] == "AEP"
    # A-B: 765/765*0.4 + 2/2*0.4 + 105600/105600*0.2 = 1.0 -> 100.
    assert top["criticality_score"] == pytest.approx(100.0)
    c_d = corridors.set_index(["substation_1", "substation_2"]).loc[("C", "D")]
    expected = (500 / 765 * 0.4 + 1 / 2 * 0.4 + 26400 / 105600 * 0.2) * 100
    assert c_d["criticality_score"] == pytest.approx(expected)
    assert len(corridors) == 3  # 230 kV and unknown-voltage lines fall below 345 kV


def test_voltage_hierarchy_bands(service):
    hierarchy = analyze_voltage_hierarchy(service)
    ultra = hierarchy["Ultra-High Voltage (>=500 kV)"]
    assert ultra["line_count"] == 3
    assert ultra["percentage"] == 50.0
    assert ultra["total_miles"] == 25.0
    assert hierarchy["Extra-High Voltage (345-499 kV)"]["line_count"] == 1
    assert hierarchy["High Voltage (220-344 kV)"]["overhead_percentage"] == 0.0
    assert "Sub-Transmission (100-219 kV)" not in hierarchy  # empty band omitted


def test_utility_territories(service):
    territories = map_utility_territories(service)
    assert territories["owner"].iloc[0] == "AEP"
    assert "NOT AVAILABLE" not in set(territories["owner"])
    aep = territories.iloc[0]
    assert (aep["max_voltage"], aep["min_voltage"]) == (765, 230)
    assert aep["in_service_pct"] == 100.0
    assert aep["total_miles"] == pytest.approx(21.0)


def test_assign_line_capacity_uses_nearest_voltage():
    capacity_map = {765: 2400, 500: 1200, 345: 600, 230: 300, 138: 150}
    voltages = pd.Series([765.0, 115.0, 400.0, 287.5])
    # 287.5 kV is equidistant from 345 and 230; the earlier key (345) wins, as min() does.
    np.testing.assert_array_equal(
        assign_line_capacity(voltages, capacity_map), [2400, 150, 600, 600]
    )


def test_corridor_capacity(service):
    result = analyze_corridor_capacity(service, 4000, ["A", "G", "missing"])
    # A: two 765 kV (2 x 2400) + one 230 kV (300); G has only an unknown-voltage line.
    assert [c["id"] for c in result["corridors"]] == ["A"]
    assert result["total_capacity_mw"] == 5100
    assert result["utilization_pct"] == pytest.approx(78.43)
    assert result["capacity_adequate"] is True
    assert analyze_corridor_capacity(service, 4500, ["A"])["capacity_adequate"] is False


def test_corridor_capacity_without_matches_is_not_adequate(service):
    result = analyze_corridor_capacity(service, 100, ["nowhere"])
    assert result["total_capacity_mw"] == 0
    assert result["capacity_adequate"] is False


def test_grid_map_file(service, tmp_path):
    path = tmp_path / "maps" / "grid_map.geojson"
    geojson = create_interactive_grid_map(service, path)
    written = json.loads(path.read_text(encoding="utf-8"))
    assert written == geojson
    assert len(written["features"]) == 4
    assert written["metadata"]["map_config"]["center"] == [-98.5795, 39.8283]
