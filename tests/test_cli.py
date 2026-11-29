"""Tests for the command line entry point (small synthetic grid, temporary outputs)."""

import json
import logging

from transmission_grid.cli import main


def run_cli(tmp_path, *extra):
    """Run the CLI with every output redirected into ``tmp_path``."""
    log = tmp_path / "output.log"
    code = main(
        [
            "--n-lines",
            "2000",
            "--output-log",
            str(log),
            "--figures-dir",
            str(tmp_path / "figures"),
            "--grid-map",
            str(tmp_path / "grid_map.geojson"),
            *extra,
        ]
    )
    assert code == 0
    return log.read_text(encoding="utf-8")


def test_cli_reports_every_article_section(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    text = run_cli(tmp_path)
    for heading in (
        "Total Transmission Lines: 2,000",
        "Top 10 Utilities by Line Count:",
        "Grid Connectivity Analysis:",
        "Top 10 Critical Transmission Corridors:",
        "Transmission Grid Voltage Hierarchy:",
        "Major Transmission Owners:",
        "Generated interactive grid map: grid_map.geojson",
        "Transmission Capacity Analysis",
        "Forecast Peak Load: 28,500 MW",
    ):
        assert heading in text
    assert "Forecast Peak Load: 28,500 MW" in caplog.text  # the same lines reach the console
    assert (tmp_path / "figures" / "voltage_hierarchy.png").stat().st_size > 0
    geojson = json.loads((tmp_path / "grid_map.geojson").read_text(encoding="utf-8"))
    assert geojson["metadata"]["voltage_filter"] == "345-765"


def test_cli_output_log_is_reproducible(tmp_path):
    first = run_cli(tmp_path / "a", "--no-figures")
    second = run_cli(tmp_path / "b", "--no-figures")
    assert "Transmission Capacity Analysis" in first
    assert first == second


def test_cli_reads_a_data_file(tmp_path, lines):
    path = tmp_path / "lines.csv"
    lines.drop(columns=["latitude", "longitude"]).to_csv(path, index=False)
    text = run_cli(tmp_path, "--data", str(path), "--no-figures")
    assert "Total Transmission Lines: 6" in text
    assert "Data: lines.csv" in text
