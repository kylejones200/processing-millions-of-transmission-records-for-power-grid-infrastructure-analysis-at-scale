"""Voltage hierarchy, substation corridors and the length check."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from transmission_grid.config import (
    COL_MERCATOR,
    COL_MILES,
    COL_OWNER,
    COL_SHAPE_LENGTH,
    COL_SUB_1,
    COL_SUB_2,
    COL_VOLTAGE,
    END_LAT,
    END_LON,
    PERCENT,
    PLACEHOLDERS,
    START_LAT,
    START_LON,
    TYPE_OVERHEAD,
    UNNAMED_PREFIXES,
    VOLTAGE_HIERARCHY,
)
from transmission_grid.data import WGS84
from transmission_grid.service import TransmissionLinesService, count_type

CHECK_QUANTILES = (0.001, 0.5, 0.999)


def check_shape_length(lines: pd.DataFrame) -> np.ndarray:
    """Compare ``Shape__Length`` with the Web Mercator length of the geometry.

    Args:
        lines: Line records.

    Returns:
        0.1%, 50% and 99.9% quantiles of the ratio (1 = the column is Web Mercator metres).
    """
    known = lines[lines[COL_MERCATOR] > 0]
    return np.quantile(known[COL_SHAPE_LENGTH] / known[COL_MERCATOR], CHECK_QUANTILES)


def analyze_voltage_hierarchy(service: TransmissionLinesService) -> dict[str, dict[str, Any]]:
    """Summarize the lines in each voltage band.

    Args:
        service: Service over the line records.

    Returns:
        Per band: lines, share of lines with a known voltage, miles, owners, overhead share.
    """
    df = service.lines_data
    known = df[COL_VOLTAGE].notna().sum()
    bands: dict[str, dict[str, Any]] = {}
    for label, low, high in VOLTAGE_HIERARCHY:
        lines = df[(df[COL_VOLTAGE] >= low) & (df[COL_VOLTAGE] < high)]
        if lines.empty:
            continue
        bands[label] = {
            "lines": len(lines),
            "share_pct": len(lines) / known * PERCENT,
            "miles": float(lines[COL_MILES].sum()),
            "owners": int(lines.loc[~lines[COL_OWNER].isin(PLACEHOLDERS), COL_OWNER].nunique()),
            "overhead_pct": count_type(lines, TYPE_OVERHEAD) / len(lines) * PERCENT,
        }
    return bands


def select_named_ends(lines: pd.DataFrame) -> pd.DataFrame:
    """Keep lines whose two ends are named substations.

    Args:
        lines: Line records.

    Returns:
        Rows without placeholder, unnamed or tap-point ends and with two different ends.
    """
    keep = lines[COL_SUB_1] != lines[COL_SUB_2]
    for column in (COL_SUB_1, COL_SUB_2):
        names = lines[column].fillna("")
        keep &= ~names.isin(PLACEHOLDERS) & ~names.str.startswith(UNNAMED_PREFIXES)
    return lines[keep]


def count_same_route(group: pd.DataFrame, tolerance_m: float) -> int:
    """Count the largest set of lines in a substation pair that end at the same two places.

    Substation names repeat across the country, so a shared pair of names is not enough.

    Args:
        group: Lines with the same pair of substation names.
        tolerance_m: Largest distance between matching ends, metres.

    Returns:
        Lines with both ends within the tolerance of one of them, in either direction.
    """
    size = len(group)

    def distance(first: dict[str, float], ends: dict[str, str]) -> np.ndarray:
        """Return the larger of the two end distances to ``first`` for every line."""
        gaps = [
            WGS84.inv(
                group[lon].to_numpy(),
                group[lat].to_numpy(),
                np.full(size, first[ends[lon]]),
                np.full(size, first[ends[lat]]),
            )[2]
            for lon, lat in ((START_LON, START_LAT), (END_LON, END_LAT))
        ]
        return np.maximum(*gaps)

    forward = {name: name for name in (START_LON, START_LAT, END_LON, END_LAT)}
    backward = {START_LON: END_LON, START_LAT: END_LAT, END_LON: START_LON, END_LAT: START_LAT}
    counts = [
        (np.minimum(distance(first, forward), distance(first, backward)) <= tolerance_m).sum()
        for first in group[list(forward)].to_dict("records")
    ]
    return int(max(counts))


def list_corridors(service: TransmissionLinesService) -> pd.DataFrame:
    """List backbone substation pairs by voltage, then parallel lines, then miles.

    Args:
        service: Service over the line records.

    Returns:
        One row per unordered pair of substation names.
    """
    cfg = service.config
    lines = select_named_ends(service.get_backbone())
    ends = np.sort(lines[[COL_SUB_1, COL_SUB_2]].to_numpy(dtype=str), axis=1)
    lines = lines.assign(substation_1=ends[:, 0], substation_2=ends[:, 1])
    rows = []
    for (first, second), group in lines.groupby(["substation_1", "substation_2"]):
        owners = [o for o in group[COL_OWNER].unique() if o not in PLACEHOLDERS]
        rows.append(
            {
                "substation_1": first,
                "substation_2": second,
                "max_kv": group[COL_VOLTAGE].max(),
                "records": len(group),
                "parallel_lines": count_same_route(group, cfg.endpoint_tolerance_m),
                "longest_miles": group[COL_MILES].max(),
                "owners": ", ".join(owners[: cfg.owners_listed]),
            }
        )
    table = pd.DataFrame(rows)
    return table.sort_values(
        ["max_kv", "parallel_lines", "longest_miles"], ascending=False, kind="stable"
    ).reset_index(drop=True)


def write_grid_map(service: TransmissionLinesService, path: Path) -> dict[str, Any]:
    """Write the backbone as GeoJSON.

    Args:
        service: Service over the line records.
        path: Destination file.

    Returns:
        The GeoJSON dict that was written.
    """
    geojson = service.export_for_visualization()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(geojson), encoding="utf-8")
    return geojson
