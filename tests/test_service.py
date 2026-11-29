"""Tests for TransmissionLinesService against the hand-built fixture."""

import json

import pandas as pd
import pytest

from transmission_grid.service import TransmissionLinesService


def test_statistics(service):
    stats = service.get_statistics()
    assert stats["total_lines"] == 6
    assert stats["in_service"] == 5
    assert stats["total_length_miles"] == pytest.approx(29.0)  # 10+10+5+2+1+1 miles
    assert stats["avg_voltage"] == pytest.approx((765 * 2 + 500 + 345 + 230) / 5)  # code skipped
    assert stats["unique_owners"] == 4
    assert stats["overhead_lines"] == 5
    assert stats["underground_lines"] == 1
    assert stats["states_covered"] == 4


def test_statistics_empty_frame_returns_empty():
    assert TransmissionLinesService(pd.DataFrame()).get_statistics() == {}


def test_voltage_distribution_skips_missing_code(service):
    dist = service.get_voltage_class_distribution()
    assert dist[0] == {"voltage_class": "345-765", "count": 4, "percentage": 80.0}
    assert {row["voltage_class"] for row in dist} == {"345-765", "220-287"}


def test_major_utilities_exclude_placeholder_owners(service):
    utilities = service.get_major_utilities()
    assert [u["name"] for u in utilities][0] == "AEP"
    assert "NOT AVAILABLE" not in {u["name"] for u in utilities}
    aep = utilities[0]
    assert aep["line_count"] == 3
    assert aep["total_miles"] == 21.0
    assert aep["voltage_classes"] == 2


def test_grid_connectivity(service):
    result = service.analyze_grid_connectivity()
    assert result["backbone_lines"] == 4
    assert result["backbone_percentage"] == pytest.approx(66.67)
    assert result["unique_substations"] == 9
    assert result["max_parallel_lines"] == 2
    assert service.analyze_grid_connectivity(region="oh")["total_lines"] == 3


def test_filters_and_search(service):
    assert len(service.get_lines_by_voltage_class("345-765")) == 4
    assert len(service.get_lines_by_voltage_class("345-765", limit=2)) == 2
    assert len(service.get_lines_by_owner("duke")) == 1
    assert {r["ID"] for r in service.search_lines("pjm")} == {3}
    assert {r["ID"] for r in service.search_lines("220-287")} == {5}


def test_export_for_visualization_is_valid_geojson(service):
    geojson = service.export_for_visualization(voltage_filter="345-765")
    json.dumps(geojson)  # serializable without custom encoders
    assert geojson["metadata"] == {
        "total_available": 6,
        "displayed": 4,
        "voltage_filter": "345-765",
    }
    first = geojson["features"][0]
    assert first["geometry"]["coordinates"] == [[-82.0, 40.0], [-81.0, 41.0]]
    assert first["properties"]["length_miles"] == 10.0


def test_export_samples_with_seed_and_skips_missing_points(service):
    sample = service.export_for_visualization(limit=3)
    again = service.export_for_visualization(limit=3)
    assert sample["metadata"]["displayed"] == 3
    assert sample == again
    full = service.export_for_visualization()
    last = next(f for f in full["features"] if f["properties"]["id"] == 6)
    assert last["geometry"]["coordinates"] == [[-97.0, 30.0]]
    assert last["properties"]["voltage"] is None
