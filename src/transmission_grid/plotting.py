"""Figures for the voltage hierarchy and the major transmission owners."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")  # headless: figures are written to files

import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.ticker import MaxNLocator, StrMethodFormatter  # noqa: E402

plt.style.use(Path(__file__).with_name("article.mplstyle"))

BAR_COLOR = "0.35"  # grey fill keeps the black-and-grey article style
HIERARCHY_FIGSIZE = (12, 4.5)  # inches
OWNERS_FIGSIZE = (12, 5.5)  # inches; taller for 15 owner names
MAX_X_TICKS = 5  # keeps comma-formatted tick labels from overlapping


def plot_voltage_hierarchy(hierarchy: dict[str, dict[str, Any]], path: Path) -> Path:
    """Draw line count and network miles per voltage band.

    Args:
        hierarchy: Output of :func:`transmission_grid.analysis.analyze_voltage_hierarchy`.
        path: Destination image path.

    Returns:
        ``path``.
    """
    labels = list(hierarchy)
    fig, (ax_lines, ax_miles) = plt.subplots(1, 2, figsize=HIERARCHY_FIGSIZE, sharey=True)
    ax_lines.barh(labels, [band["line_count"] for band in hierarchy.values()], color=BAR_COLOR)
    ax_lines.set_xlabel("Transmission lines")
    ax_lines.invert_yaxis()
    ax_miles.barh(labels, [band["total_miles"] for band in hierarchy.values()], color=BAR_COLOR)
    ax_miles.set_xlabel("Network length (miles)")
    fig.suptitle("Transmission grid by voltage class")
    return save_figure(fig, path)


def plot_utility_territories(territories: pd.DataFrame, path: Path) -> Path:
    """Draw line count and network miles for the largest owners.

    Args:
        territories: Output of :func:`transmission_grid.analysis.map_utility_territories`.
        path: Destination image path.

    Returns:
        ``path``.
    """
    fig, (ax_lines, ax_miles) = plt.subplots(1, 2, figsize=OWNERS_FIGSIZE, sharey=True)
    owners = territories["owner"].astype(str)
    ax_lines.barh(owners, territories["total_lines"], color=BAR_COLOR)
    ax_lines.set_xlabel("Transmission lines")
    ax_lines.invert_yaxis()
    ax_miles.barh(owners, territories["total_miles"], color=BAR_COLOR)
    ax_miles.set_xlabel("Network length (miles)")
    fig.suptitle("Major transmission owners")
    return save_figure(fig, path)


def save_figure(fig: plt.Figure, path: Path) -> Path:
    """Save and close a figure.

    Args:
        fig: Figure to save.
        path: Destination image path.

    Returns:
        ``path``.
    """
    for ax in fig.axes:
        ax.xaxis.set_major_locator(MaxNLocator(MAX_X_TICKS))
        ax.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
    path.parent.mkdir(parents=True, exist_ok=True)
    # Fixed metadata keeps the PNG bytes identical across runs.
    fig.savefig(path, metadata={"Software": None})
    plt.close(fig)
    return path
