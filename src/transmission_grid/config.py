"""Run settings and fixed facts. Voltages are in kV, lengths in miles."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_LOG = REPO_ROOT / "output.log"
FIGURES_DIR = REPO_ROOT / "figures"
GRID_MAP_PATH = REPO_ROOT / "outputs" / "grid_map.geojson"  # large; ignored by git

DATA_DIR_VARIABLE = "MEDIUM_DATA_DIR"
DEFAULT_DATA_DIR = REPO_ROOT / "data"
DATA_FILE = "transmission-lines-1.parquet"
# HIFLD Next (PEDP) copy of the HIFLD electric power transmission lines, version 1.0.0.
DATA_URL = (
    "https://hifld.publicenvirodata.org/storage/hifld/transmission-lines-1/"
    "transmission-lines-1/v1.0.0/geoparquet/transmission-lines-1.parquet"
)
DATA_SHA256 = "6424d928d7fa4eeceb501ec23b3c2c5149824530690d1df392b1bbfde17c0bdd"

COL_ID = "source_ID"
COL_TYPE = "TYPE"
COL_STATUS = "STATUS"
COL_OWNER = "OWNER"
COL_VOLTAGE = "VOLTAGE"
COL_VOLT_CLASS = "VOLT_CLASS"
COL_INFERRED = "INFERRED"
COL_SUB_1 = "SUB_1"
COL_SUB_2 = "SUB_2"
COL_GEOMETRY = "geometry"
COL_SHAPE_LENGTH = "Shape__Length"  # length of the line in Web Mercator metres
READ_COLUMNS = (
    COL_ID,
    COL_TYPE,
    COL_STATUS,
    COL_OWNER,
    COL_VOLTAGE,
    COL_VOLT_CLASS,
    COL_INFERRED,
    COL_SUB_1,
    COL_SUB_2,
    COL_SHAPE_LENGTH,
    COL_GEOMETRY,
)
# Added on load.
COL_MILES = "length_miles"  # geodesic length on the WGS84 ellipsoid
COL_MERCATOR = "mercator_m"  # length after projecting to Web Mercator, metres
START_LON, START_LAT, END_LON, END_LAT = "start_lon", "start_lat", "end_lon", "end_lat"

METERS_PER_MILE = 1609.344
MISSING_CODE = -999999  # HIFLD code for "not available"
PLACEHOLDERS = ("NOT AVAILABLE", "UNKNOWN", str(MISSING_CODE), "")
UNNAMED_PREFIXES = ("UNKNOWN", "TAP")  # HIFLD ids for unnamed ends and tap points
STATUS_IN_SERVICE = "IN SERVICE"
TYPE_OVERHEAD = "OVERHEAD"
TYPE_UNDERGROUND = "UNDERGROUND"
PERCENT = 100.0

# (label, lower bound kV inclusive, upper bound kV exclusive); the bands of the article plus
# the HIFLD lines below 100 kV.
VOLTAGE_HIERARCHY: tuple[tuple[str, float, float], ...] = (
    ("500 kV and above", 500, float("inf")),
    ("345-499 kV", 345, 500),
    ("220-344 kV", 220, 345),
    ("100-219 kV", 100, 220),
    ("Below 100 kV", 0, 100),
)


@dataclass(frozen=True)
class AnalysisConfig:
    """Thresholds and limits."""

    backbone_min_kv: float = 345
    """Lines at or above this voltage form the backbone (article)."""
    top_corridors: int = 10
    """Substation pairs listed."""
    top_utilities: int = 10
    """Owners in the ranking."""
    top_territories: int = 15
    """Owners in the owner table and figure."""
    owners_listed: int = 3
    """Owners named per corridor."""
    endpoint_tolerance_m: float = 5000.0
    """Lines of a substation pair count as parallel when both ends lie this close."""
    map_line_limit: int = 10_000
    """Most lines written to the GeoJSON map."""
    map_decimals: int = 5
    """Decimals of GeoJSON coordinates, about 1 m."""


def resolve_data_file(flag: Path | None = None) -> Path:
    """Return the path of the HIFLD file.

    Args:
        flag: Path given on the command line, if any.

    Returns:
        ``flag``, or the file inside ``MEDIUM_DATA_DIR`` or ``data/``.

    Raises:
        FileNotFoundError: If the file is missing; the message names the download command.
    """
    path = flag or Path(os.environ.get(DATA_DIR_VARIABLE, DEFAULT_DATA_DIR)) / DATA_FILE
    if not path.is_file():
        raise FileNotFoundError(
            f"{DATA_FILE} not found; run: uv run python -m transmission_grid.download"
        )
    return path
