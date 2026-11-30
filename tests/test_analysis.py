"""Voltage bands and corridors."""

from __future__ import annotations

import json

import pytest

from transmission_grid.analysis import analyze_voltage_hierarchy, list_corridors, write_grid_map


def test_bands_cover_known_voltages_once(service):
    bands = analyze_voltage_hierarchy(service)
    assert sum(band["lines"] for band in bands.values()) == 5
    assert sum(band["share_pct"] for band in bands.values()) == pytest.approx(100.0)
    assert bands["220-344 kV"]["overhead_pct"] == 0.0


def test_corridors_need_the_same_places_not_only_the_same_names(service):
    table = list_corridors(service)
    # The tap end, the 230 kV line and the line of unknown voltage are left out.
    assert len(table) == 1
    row = table.iloc[0]
    assert (row["substation_1"], row["substation_2"]) == ("A", "B")
    assert row["records"] == 3
    assert row["parallel_lines"] == 2  # either direction counts, the third A-B is elsewhere
    assert row["owners"] == "AEP, PJM"


def test_grid_map_file(service, tmp_path):
    path = tmp_path / "maps" / "grid.geojson"
    geojson = write_grid_map(service, path)
    assert json.loads(path.read_text(encoding="utf-8")) == geojson
