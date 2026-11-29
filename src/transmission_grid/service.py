"""TransmissionLinesService: the query layer from "Building the Transmission Lines Service"."""

from __future__ import annotations

import math
from typing import Any

import pandas as pd

from transmission_grid.config import (
    COL_END_LAT,
    COL_END_LON,
    COL_ID,
    COL_LENGTH,
    COL_LENGTH_ALT,
    COL_OWNER,
    COL_START_LAT,
    COL_START_LON,
    COL_STATE,
    COL_STATUS,
    COL_SUB_1,
    COL_SUB_2,
    COL_TYPE,
    COL_VOLT_CLASS,
    COL_VOLTAGE,
    FEET_PER_MILE,
    INVALID_OWNERS,
    MISSING_CODE_TEXT,
    PERCENT,
    STATUS_IN_SERVICE,
    TYPE_OVERHEAD,
    TYPE_UNDERGROUND,
    AnalysisConfig,
)

ROUND_DIGITS = 2  # decimals kept in reported percentages, miles and voltages


def get_length_feet(frame: pd.DataFrame) -> pd.Series:
    """Return the line length column (feet), accepting either HIFLD spelling.

    Args:
        frame: Transmission line records.

    Returns:
        Lengths in feet, or zeros when neither column exists.
    """
    for column in (COL_LENGTH_ALT, COL_LENGTH):
        if column in frame.columns:
            return frame[column]
    return pd.Series(0.0, index=frame.index)


def count_type(frame: pd.DataFrame, line_type: str) -> int:
    """Count lines whose ``TYPE`` contains ``line_type``.

    Args:
        frame: Transmission line records.
        line_type: Substring such as ``OVERHEAD``.

    Returns:
        Number of matching lines.
    """
    return int(frame[COL_TYPE].str.contains(line_type, na=False).sum())


def to_plain(value: Any) -> Any:
    """Convert NaN to ``None`` so records serialize to valid JSON.

    Args:
        value: Scalar from a record.

    Returns:
        ``None`` for NaN floats, otherwise ``value``.
    """
    return None if isinstance(value, float) and math.isnan(value) else value


class TransmissionLinesService:
    """Query, filter and summarize HIFLD transmission line records.

    Args:
        lines: Transmission line records (see :mod:`transmission_grid.data`).
        config: Thresholds and limits; defaults to :class:`AnalysisConfig`.
    """

    def __init__(self, lines: pd.DataFrame, config: AnalysisConfig | None = None) -> None:
        self.lines_data = lines
        self.config = config or AnalysisConfig()

    def get_statistics(self) -> dict[str, Any]:
        """Summarize the network: counts, length, voltage, owners and line types.

        Returns:
            Statistics keyed as in the article; empty when there is no data.
        """
        df = self.lines_data
        if df.empty:
            return {}
        stats: dict[str, Any] = {
            "total_lines": len(df),
            "in_service": int((df[COL_STATUS] == STATUS_IN_SERVICE).sum()),
            "voltage_classes": int(df[COL_VOLT_CLASS].dropna().nunique()),
            "unique_owners": int(df[COL_OWNER].dropna().nunique()),
            "total_length_miles": float(get_length_feet(df).sum() / FEET_PER_MILE),
            "avg_voltage": float(df[COL_VOLTAGE].mean()),
            "overhead_lines": count_type(df, TYPE_OVERHEAD),
            "underground_lines": count_type(df, TYPE_UNDERGROUND),
            "voltage_distribution": self.get_voltage_class_distribution(),
        }
        if COL_STATE in df.columns:
            stats["states_covered"] = int(df[COL_STATE].nunique())
        return stats

    def get_voltage_class_distribution(self) -> list[dict[str, Any]]:
        """Count lines per ``VOLT_CLASS``, ignoring missing codes.

        Returns:
            Top classes with count and percentage of lines with a valid class.
        """
        df = self.lines_data
        valid = df[df[COL_VOLT_CLASS].notna() & (df[COL_VOLT_CLASS] != MISSING_CODE_TEXT)]
        if valid.empty:
            return []
        counts = valid[COL_VOLT_CLASS].value_counts().head(self.config.voltage_class_top_n)
        return [
            {
                "voltage_class": str(volt_class),
                "count": int(count),
                "percentage": round(count / len(valid) * PERCENT, ROUND_DIGITS),
            }
            for volt_class, count in counts.items()
        ]

    def get_lines_by_voltage_class(
        self, voltage_class: str = "345-765", limit: int = 1000
    ) -> list[dict[str, Any]]:
        """Return lines with the given ``VOLT_CLASS``.

        Args:
            voltage_class: Class code such as ``345-765`` or ``220-287``.
            limit: Maximum number of records.

        Returns:
            Matching records.
        """
        df = self.lines_data
        return df[df[COL_VOLT_CLASS] == voltage_class].head(limit).to_dict("records")

    def get_lines_by_owner(self, owner: str, limit: int = 500) -> list[dict[str, Any]]:
        """Return lines whose owner name contains ``owner`` (case-insensitive).

        Args:
            owner: Owner or utility name fragment.
            limit: Maximum number of records.

        Returns:
            Matching records.
        """
        df = self.lines_data
        mask = df[COL_OWNER].str.contains(owner, case=False, na=False, regex=False)
        return df[mask].head(limit).to_dict("records")

    def get_major_utilities(self, limit: int | None = None) -> list[dict[str, Any]]:
        """Rank named utilities by number of lines.

        Placeholder owners (``NOT AVAILABLE``, ``UNKNOWN``, ``-999999``) are excluded
        before ranking, so the list holds ``limit`` real utilities when that many exist.

        Args:
            limit: Number of utilities; defaults to ``config.top_utilities``.

        Returns:
            One dict per utility with line count, miles, mean voltage and class count.
        """
        limit = self.config.top_utilities if limit is None else limit
        df = self.lines_data
        named = df[~df[COL_OWNER].isin(INVALID_OWNERS)]
        utilities = []
        for owner, count in named[COL_OWNER].value_counts().head(limit).items():
            owned = named[named[COL_OWNER] == owner]
            utilities.append(
                {
                    "name": owner,
                    "line_count": int(count),
                    "total_miles": round(
                        float(get_length_feet(owned).sum() / FEET_PER_MILE), ROUND_DIGITS
                    ),
                    "avg_voltage": round(float(owned[COL_VOLTAGE].mean()), ROUND_DIGITS),
                    "voltage_classes": int(owned[COL_VOLT_CLASS].nunique()),
                }
            )
        return utilities

    def analyze_grid_connectivity(self, region: str | None = None) -> dict[str, Any]:
        """Measure the high-voltage backbone and the busiest substation pairs.

        Args:
            region: Optional ``STATE`` fragment to restrict the analysis.

        Returns:
            Backbone counts, substation count, top corridors and parallel-line stats.
        """
        df = self.lines_data
        if region and COL_STATE in df.columns:
            df = df[df[COL_STATE].str.contains(region, case=False, na=False, regex=False)]
        if df.empty:
            return {}
        backbone = df[df[COL_VOLTAGE] >= self.config.backbone_min_kv]
        connections = df.groupby([COL_SUB_1, COL_SUB_2]).size().reset_index(name="line_count")
        corridors = connections.nlargest(self.config.top_corridors, "line_count")
        substations = set(df[COL_SUB_1].dropna()) | set(df[COL_SUB_2].dropna())
        analysis: dict[str, Any] = {
            "total_lines": len(df),
            "backbone_lines": len(backbone),
            "backbone_percentage": round(len(backbone) / len(df) * PERCENT, ROUND_DIGITS),
            "avg_backbone_voltage": round(float(backbone[COL_VOLTAGE].mean()), ROUND_DIGITS),
            "unique_substations": len(substations),
            "critical_corridors": corridors.to_dict("records"),
        }
        if not corridors.empty:
            analysis["max_parallel_lines"] = int(corridors["line_count"].max())
            analysis["avg_parallel_lines"] = round(
                float(corridors["line_count"].mean()), ROUND_DIGITS
            )
        return analysis

    def search_lines(self, query: str, limit: int = 100) -> list[dict[str, Any]]:
        """Find lines whose owner, substations or voltage class contain ``query``.

        Args:
            query: Case-insensitive text to look for.
            limit: Maximum number of records.

        Returns:
            Matching records.
        """
        df = self.lines_data
        mask = pd.Series(False, index=df.index)
        for column in (COL_OWNER, COL_SUB_1, COL_SUB_2, COL_VOLT_CLASS):
            mask |= df[column].str.contains(query, case=False, na=False, regex=False)
        return df[mask].head(limit).to_dict("records")

    def export_for_visualization(
        self, voltage_filter: str | None = None, limit: int = 5000
    ) -> dict[str, Any]:
        """Build a GeoJSON FeatureCollection of straight start-to-end line strings.

        Args:
            voltage_filter: Optional ``VOLT_CLASS`` to keep.
            limit: Maximum number of features; a seeded sample is drawn above it.

        Returns:
            GeoJSON-compatible dict with a ``metadata`` block.
        """
        df = self.lines_data
        if voltage_filter:
            df = df[df[COL_VOLT_CLASS] == voltage_filter]
        if len(df) > limit:
            df = df.sample(n=limit, random_state=self.config.map_seed)
        lengths = get_length_feet(df) / FEET_PER_MILE
        features = []
        for record, length_miles in zip(df.to_dict("records"), lengths, strict=True):
            properties = {
                key: to_plain(record.get(column, ""))
                for key, column in (
                    ("id", COL_ID),
                    ("type", COL_TYPE),
                    ("status", COL_STATUS),
                    ("owner", COL_OWNER),
                    ("voltage", COL_VOLTAGE),
                    ("volt_class", COL_VOLT_CLASS),
                    ("sub_1", COL_SUB_1),
                    ("sub_2", COL_SUB_2),
                )
            }
            properties["length_miles"] = round(float(length_miles), ROUND_DIGITS)
            features.append(
                {
                    "type": "Feature",
                    "properties": properties,
                    "geometry": {"type": "LineString", "coordinates": extract_coordinates(record)},
                }
            )
        return {
            "type": "FeatureCollection",
            "features": features,
            "metadata": {
                "total_available": len(self.lines_data),
                "displayed": len(features),
                "voltage_filter": voltage_filter,
            },
        }


def extract_coordinates(record: dict[str, Any]) -> list[list[float]]:
    """Return the start and end points of a line as ``[lon, lat]`` pairs.

    Args:
        record: One transmission line record.

    Returns:
        Up to two coordinate pairs; points with missing values are skipped.
    """
    coords = []
    for lon_col, lat_col in ((COL_START_LON, COL_START_LAT), (COL_END_LON, COL_END_LAT)):
        lon, lat = record.get(lon_col), record.get(lat_col)
        if lon is not None and lat is not None and pd.notna(lon) and pd.notna(lat):
            coords.append([float(lon), float(lat)])
    return coords
