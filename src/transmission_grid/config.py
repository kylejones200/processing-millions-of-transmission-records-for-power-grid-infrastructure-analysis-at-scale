"""Run settings and fixed facts for the transmission-grid analysis.

Every default is the value used in the article's code, so ``python -m transmission_grid``
reproduces the article's workflow. Units: voltages in kV, line lengths in feet (the
``SHAPE__Length`` column, as the article divides it by 5,280), loads and capacities in MW.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

# Repository layout: this file is src/transmission_grid/config.py, so the root is two up.
REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_LOG = REPO_ROOT / "output.log"  # copy of every reported line, rewritten each run
FIGURES_DIR = REPO_ROOT / "figures"
GRID_MAP_PATH = REPO_ROOT / "outputs" / "grid_map.geojson"  # large; ignored by git
DEFAULT_DATA_FILE = "HIFLD_Transmission_Lines.parquet"  # file name used in the article

# HIFLD column names used throughout the article.
COL_ID = "ID"
COL_TYPE = "TYPE"
COL_STATUS = "STATUS"
COL_OWNER = "OWNER"
COL_VOLTAGE = "VOLTAGE"
COL_VOLT_CLASS = "VOLT_CLASS"
COL_SUB_1 = "SUB_1"
COL_SUB_2 = "SUB_2"
COL_STATE = "STATE"
COL_LENGTH = "SHAPE__Length"
COL_LENGTH_ALT = "SHAPE_Length"  # alternative spelling the article falls back to
COL_START_LAT = "START_LAT"
COL_START_LON = "START_LON"
COL_END_LAT = "END_LAT"
COL_END_LON = "END_LON"

FEET_PER_MILE = 5280  # length unit conversion
MISSING_CODE = -999999  # HIFLD sentinel for "not available" in numeric and text fields
MISSING_CODE_TEXT = str(MISSING_CODE)
STATUS_IN_SERVICE = "IN SERVICE"
TYPE_OVERHEAD = "OVERHEAD"
TYPE_UNDERGROUND = "UNDERGROUND"
INVALID_OWNERS = ("NOT AVAILABLE", "UNKNOWN", MISSING_CODE_TEXT)  # placeholder owner names
PERCENT = 100  # fraction to percent

# Voltage hierarchy from the article: (label, lower bound kV inclusive, upper bound kV exclusive).
VOLTAGE_HIERARCHY: tuple[tuple[str, float, float], ...] = (
    ("Ultra-High Voltage (>=500 kV)", 500, float("inf")),
    ("Extra-High Voltage (345-499 kV)", 345, 500),
    ("High Voltage (220-344 kV)", 220, 345),
    ("Sub-Transmission (100-219 kV)", 100, 220),
)


def default_voltage_capacity() -> dict[int, int]:
    """Return the article's simplified line capacity per voltage level.

    Returns:
        Mapping of nominal voltage (kV) to typical capacity of one line (MW).
    """
    return {765: 2400, 500: 1200, 345: 600, 230: 300, 138: 150}


@dataclass(frozen=True)
class SyntheticGridConfig:
    """Settings for the seeded stand-in for the HIFLD transmission lines file.

    Attributes:
        seed: Seed for ``numpy.random.default_rng``.
        n_lines: Number of line segments to generate.
        n_substations: Number of distinct substation names (``SUB_1``..``SUB_n``).
        voltages_kv: Nominal voltages to draw from, in kV.
        voltage_probs: Probability of each entry in ``voltages_kv``.
        mean_length_ft: Mean of the exponential line-length draw, in feet.
        in_service_share: Share of lines with status IN SERVICE.
        proposed_share: Share of lines with status PROPOSED (the rest are DECOMMISSIONED).
        overhead_share: Share of lines of type OVERHEAD (the rest are UNDERGROUND).
        lat_range_deg: Latitude bounds of line endpoints, in degrees.
        lon_range_deg: Longitude bounds of line endpoints, in degrees.
    """

    seed: int = 42
    n_lines: int = 50_000
    n_substations: int = 1_000
    voltages_kv: tuple[int, ...] = (765, 500, 345, 230, 138)
    voltage_probs: tuple[float, ...] = (0.02, 0.08, 0.35, 0.40, 0.15)
    mean_length_ft: float = 50_000.0
    in_service_share: float = 0.90
    proposed_share: float = 0.08
    overhead_share: float = 0.95
    lat_range_deg: tuple[float, float] = (25.0, 49.0)
    lon_range_deg: tuple[float, float] = (-125.0, -67.0)


@dataclass(frozen=True)
class AnalysisConfig:
    """Thresholds and limits used by the article's analyses.

    Attributes:
        backbone_min_kv: Lines at or above this voltage (kV) form the backbone.
        voltage_class_top_n: Number of voltage classes in the distribution table.
        top_corridors: Number of substation pairs reported as critical corridors.
        top_utilities: Number of utilities in the major-utilities ranking.
        top_territories: Number of owners in the utility territory table.
        reference_voltage_kv: Voltage (kV) that scores 1.0 on the criticality voltage factor.
        voltage_weight: Weight of the voltage factor in the criticality score.
        redundancy_weight: Weight of the parallel-line factor in the criticality score.
        length_weight: Weight of the length factor in the criticality score.
        score_scale: Multiplier that puts the criticality score on a 0-100 scale.
        owners_listed: Number of owners named per corridor.
        map_voltage_class: ``VOLT_CLASS`` exported to the GeoJSON map.
        map_line_limit: Maximum number of lines in the GeoJSON map.
        map_seed: Seed for sampling lines when more than ``map_line_limit`` match.
        forecast_load_mw: Forecast peak load for the capacity check, in MW.
        capacity_corridor_count: Number of top-corridor substations checked for capacity.
        utilization_threshold_pct: Utilization (%) below which capacity is adequate.
        voltage_capacity_mw: Typical capacity of one line (MW) by nominal voltage (kV).
    """

    backbone_min_kv: float = 345
    voltage_class_top_n: int = 10
    top_corridors: int = 10
    top_utilities: int = 10
    top_territories: int = 15
    reference_voltage_kv: float = 765
    voltage_weight: float = 0.4
    redundancy_weight: float = 0.4
    length_weight: float = 0.2
    score_scale: float = 100
    owners_listed: int = 3
    map_voltage_class: str = "345-765"
    map_line_limit: int = 10_000
    map_seed: int = 42
    forecast_load_mw: float = 28_500
    capacity_corridor_count: int = 3
    utilization_threshold_pct: float = 80
    voltage_capacity_mw: dict[int, int] = field(default_factory=default_voltage_capacity)


@dataclass(frozen=True)
class MapConfig:
    """Display settings stored in the GeoJSON metadata for web maps.

    Attributes:
        center_lon_lat: Map center (longitude, latitude) in degrees; geographic center of the US.
        zoom: Initial web-map zoom level.
        style: Line color and weight (pixels) per voltage label.
    """

    center_lon_lat: tuple[float, float] = (-98.5795, 39.8283)
    zoom: int = 4
    style: dict[str, dict[str, object]] = field(
        default_factory=lambda: {
            "765 kV": {"color": "#C73E1D", "weight": 4},
            "500 kV": {"color": "#F18F01", "weight": 3},
            "345 kV": {"color": "#2E86AB", "weight": 2},
        }
    )
