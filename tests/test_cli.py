"""End-to-end run on real lines."""

from __future__ import annotations

from transmission_grid import cli


def run(data_file, folder):
    args = ["--data", str(data_file), "--figures-dir", str(folder)]
    args += ["--grid-map", str(folder / "map.geojson"), "--output-log", str(folder / "o.log")]
    assert cli.main(args) == 0
    names = ("o.log", "map.geojson", "voltage_hierarchy.png", "utility_territories.png")
    return [(folder / name).read_bytes() for name in names]


def test_cli_reports_and_reruns_identically(data_file, tmp_path):
    first = run(data_file, tmp_path)
    assert run(data_file, tmp_path) == first
    text = first[0].decode()
    for line in ("geodesic", "Voltage bands", "Substation pairs", "Owners with the most lines"):
        assert line in text
    assert str(data_file.parent) not in text
