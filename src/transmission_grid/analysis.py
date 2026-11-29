"""Corridor, voltage-hierarchy, ownership, map and capacity analyses from the article."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from transmission_grid.config import (
    COL_ID,
    COL_LENGTH,
    COL_OWNER,
    COL_STATUS,
    COL_SUB_1,
    COL_SUB_2,
    COL_VOLT_CLASS,
    COL_VOLTAGE,
    FEET_PER_MILE,
    INVALID_OWNERS,
    PERCENT,
    STATUS_IN_SERVICE,
    TYPE_OVERHEAD,
    VOLTAGE_HIERARCHY,
    MapConfig,
)
from transmission_grid.service import ROUND_DIGITS, TransmissionLinesService, count_type


def join_first_owners(owners: pd.Series, n_owners: int) -> str:
    """Join the first ``n_owners`` distinct owner names of a corridor.

    Args:
        owners: Owner names of the corridor's lines.
        n_owners: Number of names to keep.

    Returns:
        Comma-separated names.
    """
    return ", ".join(str(name) for name in owners.unique()[:n_owners])


def identify_critical_corridors(
    service: TransmissionLinesService, min_voltage: float | None = None
) -> pd.DataFrame:
    """Score substation pairs by voltage, parallel lines and length.

    ``criticality_score = (max_kV / 765 * 0.4 + lines / max_lines * 0.4
    + length / max_length * 0.2) * 100`` with the article's weights.

    Args:
        service: Service holding the line records.
        min_voltage: Minimum voltage (kV); defaults to ``config.backbone_min_kv``.

    Returns:
        One row per corridor, most critical first.
    """
    cfg = service.config
    min_voltage = cfg.backbone_min_kv if min_voltage is None else min_voltage
    df = service.lines_data
    critical = df[df[COL_VOLTAGE] >= min_voltage]
    corridors = (
        critical.groupby([COL_SUB_1, COL_SUB_2])
        .agg(
            parallel_lines=(COL_ID, "count"),
            avg_voltage=(COL_VOLTAGE, "mean"),
            max_voltage=(COL_VOLTAGE, "max"),
            owners=(COL_OWNER, lambda x: join_first_owners(x, cfg.owners_listed)),
            total_length=(COL_LENGTH, "sum"),
        )
        .reset_index()
        .rename(columns={COL_SUB_1: "substation_1", COL_SUB_2: "substation_2"})
    )
    corridors["criticality_score"] = (
        corridors["max_voltage"] / cfg.reference_voltage_kv * cfg.voltage_weight
        + corridors["parallel_lines"] / corridors["parallel_lines"].max() * cfg.redundancy_weight
        + corridors["total_length"] / corridors["total_length"].max() * cfg.length_weight
    ) * cfg.score_scale
    # Stable sort keeps groupby order among ties, so reruns rank identically.
    return corridors.sort_values("criticality_score", ascending=False, kind="stable")


def analyze_voltage_hierarchy(service: TransmissionLinesService) -> dict[str, dict[str, Any]]:
    """Summarize lines in each voltage band of the article's hierarchy.

    Args:
        service: Service holding the line records.

    Returns:
        Per band: line count, share, miles, mean kV, owners and overhead share.
    """
    df = service.lines_data
    analysis: dict[str, dict[str, Any]] = {}
    for label, lower_kv, upper_kv in VOLTAGE_HIERARCHY:
        lines = df[(df[COL_VOLTAGE] >= lower_kv) & (df[COL_VOLTAGE] < upper_kv)]
        if lines.empty:
            continue
        analysis[label] = {
            "line_count": len(lines),
            "percentage": round(len(lines) / len(df) * PERCENT, ROUND_DIGITS),
            "total_miles": round(float(lines[COL_LENGTH].sum() / FEET_PER_MILE), ROUND_DIGITS),
            "avg_voltage": round(float(lines[COL_VOLTAGE].mean()), ROUND_DIGITS),
            "unique_owners": int(lines[COL_OWNER].nunique()),
            "overhead_percentage": round(
                count_type(lines, TYPE_OVERHEAD) / len(lines) * PERCENT, ROUND_DIGITS
            ),
        }
    return analysis


def map_utility_territories(
    service: TransmissionLinesService, top_n: int | None = None
) -> pd.DataFrame:
    """Profile the largest transmission owners.

    Args:
        service: Service holding the line records.
        top_n: Number of owners; defaults to ``config.top_territories``.

    Returns:
        Owners ranked by line count with voltage range, miles and in-service share.
    """
    top_n = service.config.top_territories if top_n is None else top_n
    df = service.lines_data
    profile = (
        df.groupby(COL_OWNER)
        .agg(
            total_lines=(COL_ID, "count"),
            avg_voltage=(COL_VOLTAGE, "mean"),
            max_voltage=(COL_VOLTAGE, "max"),
            min_voltage=(COL_VOLTAGE, "min"),
            total_length=(COL_LENGTH, "sum"),
            voltage_classes=(COL_VOLT_CLASS, "nunique"),
            in_service=(COL_STATUS, lambda x: int((x == STATUS_IN_SERVICE).sum())),
        )
        .reset_index()
        .rename(columns={COL_OWNER: "owner"})
    )
    profile["total_miles"] = profile["total_length"] / FEET_PER_MILE
    profile["in_service_pct"] = (profile["in_service"] / profile["total_lines"] * PERCENT).round(
        ROUND_DIGITS
    )
    profile = profile[~profile["owner"].isin(INVALID_OWNERS)]
    return profile.nlargest(top_n, "total_lines")


def create_interactive_grid_map(
    service: TransmissionLinesService, output_file: Path, map_config: MapConfig | None = None
) -> dict[str, Any]:
    """Write the high-voltage backbone as GeoJSON with web-map display settings.

    Args:
        service: Service holding the line records.
        output_file: Destination ``.geojson`` path.
        map_config: Center, zoom and styles; defaults to :class:`MapConfig`.

    Returns:
        The GeoJSON dict that was written.
    """
    cfg = service.config
    map_cfg = map_config or MapConfig()
    geojson = service.export_for_visualization(
        voltage_filter=cfg.map_voltage_class, limit=cfg.map_line_limit
    )
    geojson["metadata"]["map_config"] = {
        "center": list(map_cfg.center_lon_lat),
        "zoom": map_cfg.zoom,
        "style": map_cfg.style,
    }
    output_file.parent.mkdir(parents=True, exist_ok=True)
    output_file.write_text(json.dumps(geojson, indent=2), encoding="utf-8")
    return geojson


def assign_line_capacity(voltage_kv: pd.Series, voltage_capacity_mw: dict[int, int]) -> np.ndarray:
    """Map each line to the capacity (MW) of the nearest nominal voltage.

    Ties go to the first voltage in ``voltage_capacity_mw``, as ``min`` does in the article.

    Args:
        voltage_kv: Line voltages in kV (no NaN).
        voltage_capacity_mw: Capacity of one line (MW) by nominal voltage (kV).

    Returns:
        Capacity of each line in MW.
    """
    levels = np.array(list(voltage_capacity_mw.keys()), dtype=float)
    capacities = np.array(list(voltage_capacity_mw.values()), dtype=float)
    nearest = np.abs(voltage_kv.to_numpy(dtype=float)[:, None] - levels[None, :]).argmin(axis=1)
    return capacities[nearest]


def analyze_corridor_capacity(
    service: TransmissionLinesService,
    forecast_load_mw: float,
    region_corridors: Sequence[str],
) -> dict[str, Any]:
    """Compare forecast peak load with the capacity of lines at the given substations.

    A corridor's lines are those whose ``SUB_1`` or ``SUB_2`` equals the corridor id;
    lines with unknown voltage add no capacity.

    Args:
        service: Service holding the line records.
        forecast_load_mw: Forecast peak load in MW.
        region_corridors: Substation names that identify the corridors.

    Returns:
        Total capacity (MW), utilization (%), adequacy flag and per-corridor breakdown.
    """
    cfg = service.config
    df = service.lines_data
    analysis: dict[str, Any] = {
        "forecast_load_mw": forecast_load_mw,
        "corridors": [],
        "total_capacity_mw": 0.0,
        "utilization_pct": 0.0,
        "capacity_adequate": False,
    }
    for corridor_id in region_corridors:
        lines = df[(df[COL_SUB_1] == corridor_id) | (df[COL_SUB_2] == corridor_id)]
        lines = lines[lines[COL_VOLTAGE].notna()]
        if lines.empty:
            continue
        capacity = float(assign_line_capacity(lines[COL_VOLTAGE], cfg.voltage_capacity_mw).sum())
        analysis["corridors"].append(
            {
                "id": corridor_id,
                "line_count": len(lines),
                "capacity_mw": capacity,
                "avg_voltage": float(lines[COL_VOLTAGE].mean()),
            }
        )
        analysis["total_capacity_mw"] += capacity
    if analysis["total_capacity_mw"] > 0:
        analysis["utilization_pct"] = round(
            forecast_load_mw / analysis["total_capacity_mw"] * PERCENT, ROUND_DIGITS
        )
        analysis["capacity_adequate"] = analysis["utilization_pct"] < cfg.utilization_threshold_pct
    return analysis
