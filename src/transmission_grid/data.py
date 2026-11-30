"""Load the HIFLD transmission lines and measure their length from the geometry."""

from __future__ import annotations

import hashlib
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import shapely
from pyproj import Geod, Transformer

from transmission_grid.config import (
    COL_GEOMETRY,
    COL_MERCATOR,
    COL_MILES,
    COL_VOLTAGE,
    END_LAT,
    END_LON,
    METERS_PER_MILE,
    MISSING_CODE,
    READ_COLUMNS,
    START_LAT,
    START_LON,
)

WGS84 = Geod(ellps="WGS84")
TO_MERCATOR = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)


def hash_file(path: Path) -> str:
    """Return the SHA-256 of a file.

    Args:
        path: File to hash.

    Returns:
        Hexadecimal digest.
    """
    return hashlib.sha256(path.read_bytes()).hexdigest()


def measure_lengths(geometry: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Measure every line on the WGS84 ellipsoid and in Web Mercator.

    Args:
        geometry: LineStrings or MultiLineStrings, degrees.

    Returns:
        ``(geodesic metres, Web Mercator metres)`` per geometry.
    """
    parts, line_of_part = shapely.get_parts(geometry, return_index=True)
    points, part = shapely.get_coordinates(parts, return_index=True)
    same = part[1:] == part[:-1]
    lon, lat = points[:, 0], points[:, 1]
    _, _, geodesic = WGS84.inv(lon[:-1][same], lat[:-1][same], lon[1:][same], lat[1:][same])
    x, y = TO_MERCATOR.transform(lon, lat)
    planar = np.hypot(np.diff(x), np.diff(y))[same]
    line = line_of_part[part[1:][same]]
    count = len(geometry)
    return (
        np.bincount(line, weights=geodesic, minlength=count),
        np.bincount(line, weights=planar, minlength=count),
    )


def find_ends(geometry: np.ndarray) -> np.ndarray:
    """Return the first and last vertex of every line.

    Args:
        geometry: LineStrings or MultiLineStrings, degrees.

    Returns:
        Columns start longitude, start latitude, end longitude, end latitude.
    """
    points, line = shapely.get_coordinates(geometry, return_index=True)
    first = np.searchsorted(line, np.arange(len(geometry)), side="left")
    last = np.searchsorted(line, np.arange(len(geometry)), side="right") - 1
    return np.column_stack([points[first], points[last]])


def standardize_lines(frame: pd.DataFrame) -> pd.DataFrame:
    """Decode geometry, add lengths and ends, and mark missing voltages.

    Args:
        frame: Rows of the HIFLD file with WKB geometry.

    Returns:
        Copy with geometry objects, ``length_miles``, ``mercator_m``, line ends, and NaN where
        HIFLD codes a voltage as not available.
    """
    out = frame.reset_index(drop=True)
    geometry = shapely.from_wkb(out[COL_GEOMETRY].to_numpy())
    geodesic, mercator = measure_lengths(geometry)
    out[COL_GEOMETRY] = geometry
    out[COL_MILES] = geodesic / METERS_PER_MILE
    out[COL_MERCATOR] = mercator
    out[[START_LON, START_LAT, END_LON, END_LAT]] = find_ends(geometry)
    voltage = out[COL_VOLTAGE].astype(float)
    out[COL_VOLTAGE] = voltage.where(voltage > 0)
    if (voltage == MISSING_CODE).sum() != (voltage <= 0).sum():
        raise ValueError("unexpected non-positive voltage codes")
    return out


def load_lines(path: Path) -> pd.DataFrame:
    """Read the HIFLD file.

    Args:
        path: GeoParquet file.

    Returns:
        Output of :func:`standardize_lines`.
    """
    return standardize_lines(pq.read_table(path, columns=list(READ_COLUMNS)).to_pandas())
