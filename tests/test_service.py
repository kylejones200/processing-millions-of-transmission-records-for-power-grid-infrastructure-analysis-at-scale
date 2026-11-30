"""Service queries and summaries."""

from __future__ import annotations

import json

import pytest


def test_statistics(service):
    stats = service.get_statistics()
    assert stats["total_lines"] == 6
    assert stats["in_service"] == 5
    assert stats["named_owners"] == 3
    assert stats["owner_missing"] == 1
    assert stats["voltage_known"] == 5
    assert stats["median_voltage"] == 500
    assert (stats["overhead_lines"], stats["underground_lines"]) == (5, 1)


def test_voltage_class_distribution_skips_missing(service):
    counts = service.get_voltage_class_distribution()
    assert counts["735 AND ABOVE"] == 2
    assert "NOT AVAILABLE" not in counts.index


def test_filters_and_search(service):
    assert len(service.get_lines_by_voltage_class("735 AND ABOVE")) == 2
    assert len(service.get_lines_by_voltage_class("735 AND ABOVE", limit=1)) == 1
    assert len(service.get_lines_by_owner("duke")) == 1
    assert set(service.search_lines("pjm")["source_ID"]) == {"3"}
    assert len(service.get_backbone()) == 4


def test_owner_profile_excludes_placeholders(service):
    table = service.profile_owners()
    assert table.index[0] == "AEP"
    assert "NOT AVAILABLE" not in table.index
    assert table.loc["AEP", "lines"] == 3
    assert table.loc["AEP", "in_service_pct"] == pytest.approx(100.0)


def test_geojson_keeps_mapped_vertices(service):
    geojson = service.export_for_visualization()
    json.dumps(geojson)
    assert geojson["metadata"] == {"total_available": 4, "displayed": 4}
    assert geojson["features"][0]["geometry"]["coordinates"] == [[[-82.0, 40.0], [-81.0, 40.0]]]
