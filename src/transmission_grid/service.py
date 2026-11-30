"""Queries and summaries over the transmission line records."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import shapely

from transmission_grid.config import (
    COL_GEOMETRY,
    COL_ID,
    COL_INFERRED,
    COL_MILES,
    COL_OWNER,
    COL_STATUS,
    COL_SUB_1,
    COL_SUB_2,
    COL_TYPE,
    COL_VOLT_CLASS,
    COL_VOLTAGE,
    PERCENT,
    PLACEHOLDERS,
    STATUS_IN_SERVICE,
    TYPE_OVERHEAD,
    TYPE_UNDERGROUND,
    AnalysisConfig,
)


def count_type(frame: pd.DataFrame, line_type: str) -> int:
    """Count lines whose ``TYPE`` contains ``line_type``.

    Args:
        frame: Line records.
        line_type: Substring such as ``OVERHEAD``.

    Returns:
        Number of matching lines.
    """
    return int(frame[COL_TYPE].str.contains(line_type, na=False).sum())


class TransmissionLinesService:
    """Query, filter and summarize HIFLD transmission lines.

    Args:
        lines: Output of :func:`transmission_grid.data.load_lines`.
        config: Thresholds and limits.
    """

    def __init__(self, lines: pd.DataFrame, config: AnalysisConfig | None = None) -> None:
        self.lines_data = lines
        self.config = config or AnalysisConfig()

    def get_statistics(self) -> dict[str, Any]:
        """Summarize counts, length, voltage, owners and line types.

        Returns:
            Statistics by name.
        """
        df = self.lines_data
        return {
            "total_lines": len(df),
            "in_service": int((df[COL_STATUS] == STATUS_IN_SERVICE).sum()),
            "named_owners": int(df.loc[~df[COL_OWNER].isin(PLACEHOLDERS), COL_OWNER].nunique()),
            "owner_missing": int(df[COL_OWNER].isin(PLACEHOLDERS).sum()),
            "total_miles": float(df[COL_MILES].sum()),
            "voltage_known": int(df[COL_VOLTAGE].notna().sum()),
            "median_voltage": float(df[COL_VOLTAGE].median()),
            "inferred": int((df[COL_INFERRED] == "Y").sum()),
            "overhead_lines": count_type(df, TYPE_OVERHEAD),
            "underground_lines": count_type(df, TYPE_UNDERGROUND),
        }

    def get_voltage_class_distribution(self) -> pd.Series:
        """Count lines per HIFLD ``VOLT_CLASS``, leaving out missing classes.

        Returns:
            Counts, largest first.
        """
        classes = self.lines_data[COL_VOLT_CLASS]
        return classes[~classes.isin(PLACEHOLDERS)].value_counts()

    def get_lines_by_voltage_class(self, voltage_class: str, limit: int = 1000) -> pd.DataFrame:
        """Return lines with the given ``VOLT_CLASS``.

        Args:
            voltage_class: Class such as ``345`` or ``220-287``.
            limit: Most rows.

        Returns:
            Matching rows.
        """
        df = self.lines_data
        return df[df[COL_VOLT_CLASS] == voltage_class].head(limit)

    def get_lines_by_owner(self, owner: str, limit: int = 500) -> pd.DataFrame:
        """Return lines whose owner name contains ``owner`` (case-insensitive).

        Args:
            owner: Owner name fragment.
            limit: Most rows.

        Returns:
            Matching rows.
        """
        df = self.lines_data
        return df[df[COL_OWNER].str.contains(owner, case=False, na=False, regex=False)].head(limit)

    def search_lines(self, query: str, limit: int = 100) -> pd.DataFrame:
        """Find lines whose owner, substations or voltage class contain ``query``.

        Args:
            query: Case-insensitive text.
            limit: Most rows.

        Returns:
            Matching rows.
        """
        df = self.lines_data
        mask = pd.Series(False, index=df.index)
        for column in (COL_OWNER, COL_SUB_1, COL_SUB_2, COL_VOLT_CLASS):
            mask |= df[column].str.contains(query, case=False, na=False, regex=False)
        return df[mask].head(limit)

    def get_backbone(self) -> pd.DataFrame:
        """Return lines at or above the backbone voltage.

        Returns:
            Matching rows.
        """
        return self.lines_data[self.lines_data[COL_VOLTAGE] >= self.config.backbone_min_kv]

    def profile_owners(self, limit: int | None = None) -> pd.DataFrame:
        """Rank named owners by number of lines.

        Args:
            limit: Owners returned; defaults to ``config.top_territories``.

        Returns:
            Lines, miles, median kV, highest kV and in-service share per owner.
        """
        limit = self.config.top_territories if limit is None else limit
        df = self.lines_data[~self.lines_data[COL_OWNER].isin(PLACEHOLDERS)]
        table = (
            df.assign(in_service=df[COL_STATUS] == STATUS_IN_SERVICE)
            .groupby(COL_OWNER)
            .agg(
                lines=(COL_ID, "count"),
                miles=(COL_MILES, "sum"),
                median_kv=(COL_VOLTAGE, "median"),
                max_kv=(COL_VOLTAGE, "max"),
                in_service_pct=("in_service", "mean"),
            )
        )
        table["in_service_pct"] *= PERCENT
        return table.sort_values("lines", ascending=False, kind="stable").head(limit)

    def export_for_visualization(self) -> dict[str, Any]:
        """Build a GeoJSON FeatureCollection of the backbone with the mapped geometry.

        Returns:
            GeoJSON-compatible dict; the highest voltages come first when the limit applies.
        """
        cfg = self.config
        df = self.get_backbone().sort_values(
            [COL_VOLTAGE, COL_ID], ascending=[False, True], kind="stable"
        )
        shown = df.head(cfg.map_line_limit)
        features = [
            {
                "type": "Feature",
                "properties": {
                    "id": str(row[COL_ID]),
                    "owner": row[COL_OWNER],
                    "status": row[COL_STATUS],
                    "voltage_kv": float(row[COL_VOLTAGE]),
                    "sub_1": row[COL_SUB_1],
                    "sub_2": row[COL_SUB_2],
                    "length_miles": round(float(row[COL_MILES]), 2),
                },
                "geometry": describe_geometry(row[COL_GEOMETRY], cfg.map_decimals),
            }
            for row in shown.to_dict("records")
        ]
        return {
            "type": "FeatureCollection",
            "features": features,
            "metadata": {"total_available": len(df), "displayed": len(features)},
        }


def describe_geometry(line: shapely.Geometry, decimals: int) -> dict[str, Any]:
    """Return a line as a GeoJSON MultiLineString.

    Args:
        line: LineString or MultiLineString.
        decimals: Coordinate decimals.

    Returns:
        GeoJSON geometry.
    """
    parts = [
        np.round(shapely.get_coordinates(part), decimals).tolist()
        for part in shapely.get_parts(line)
    ]
    return {"type": "MultiLineString", "coordinates": parts}
