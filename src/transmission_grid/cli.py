"""Command line entry point: run every analysis in the article and log the results."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path
from typing import Any

import pandas as pd

from transmission_grid.analysis import (
    analyze_corridor_capacity,
    analyze_voltage_hierarchy,
    create_interactive_grid_map,
    identify_critical_corridors,
    map_utility_territories,
)
from transmission_grid.config import (
    FIGURES_DIR,
    GRID_MAP_PATH,
    OUTPUT_LOG,
    REPO_ROOT,
    AnalysisConfig,
    SyntheticGridConfig,
)
from transmission_grid.data import generate_synthetic_lines, load_lines
from transmission_grid.plotting import plot_utility_territories, plot_voltage_hierarchy
from transmission_grid.service import TransmissionLinesService

LOG_FORMAT = "%(message)s"  # bare report lines, no timestamps, so output.log is reproducible
NAME_WIDTH = 28  # characters of a substation name shown in the corridor table
OWNER_WIDTH = 38  # characters of an owner name shown in the territory table
UTILITY_WIDTH = 40  # characters of a utility name in the top-utilities list
RULE_WIDTH = 90  # width of table separator lines

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser; defaults come from the config dataclasses.

    Returns:
        Configured parser.
    """
    synth, analysis = SyntheticGridConfig(), AnalysisConfig()
    parser = argparse.ArgumentParser(
        prog="transmission-grid",
        description="Statistics, corridors, voltage hierarchy, owners, GeoJSON map and "
        "capacity for HIFLD transmission lines (seeded synthetic lines by default).",
    )
    parser.add_argument(
        "--data",
        type=Path,
        default=None,
        help="HIFLD transmission lines Parquet/CSV; omit to use the seeded synthetic grid",
    )
    parser.add_argument("--seed", type=int, default=synth.seed, help="synthetic grid seed")
    parser.add_argument("--n-lines", type=int, default=synth.n_lines, help="synthetic lines")
    parser.add_argument(
        "--min-voltage-kv", type=float, default=analysis.backbone_min_kv, help="backbone kV"
    )
    parser.add_argument(
        "--forecast-load-mw", type=float, default=analysis.forecast_load_mw, help="peak load MW"
    )
    parser.add_argument("--figures-dir", type=Path, default=FIGURES_DIR, help="figure folder")
    parser.add_argument("--no-figures", action="store_true", help="skip writing figures")
    parser.add_argument("--grid-map", type=Path, default=GRID_MAP_PATH, help="GeoJSON output")
    parser.add_argument(
        "--output-log",
        type=Path,
        default=OUTPUT_LOG,
        help=f"file that receives a copy of every reported line (default: {OUTPUT_LOG.name})",
    )
    return parser


def configure_logging(output_log: Path) -> logging.FileHandler:
    """Send report lines to stdout and to ``output_log`` (rewritten each run).

    Args:
        output_log: File that receives a copy of every reported line.

    Returns:
        The file handler, for the caller to remove and close when the run ends.
    """
    output_log.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(output_log, mode="w", encoding="utf-8")
    file_handler.setFormatter(logging.Formatter(LOG_FORMAT))
    logging.basicConfig(
        level=logging.INFO,
        format=LOG_FORMAT,
        handlers=[logging.StreamHandler(sys.stdout), file_handler],
    )
    root = logging.getLogger()
    root.setLevel(logging.INFO)  # also when basicConfig was a no-op (handlers already set)
    if file_handler not in root.handlers:  # basicConfig is a no-op once root has handlers
        root.addHandler(file_handler)
    return file_handler


def display_path(path: Path) -> Path:
    """Show a path relative to the repository root when it lies inside it.

    Args:
        path: Path to report.

    Returns:
        ``path`` relative to ``REPO_ROOT``, or its name when outside it.
    """
    resolved = path.resolve()
    return (
        resolved.relative_to(REPO_ROOT) if resolved.is_relative_to(REPO_ROOT) else Path(path.name)
    )


def build_service(args: argparse.Namespace) -> TransmissionLinesService:
    """Load the lines named on the command line, or generate the synthetic grid.

    Args:
        args: Parsed arguments.

    Returns:
        Service over the selected records.
    """
    config = AnalysisConfig(
        backbone_min_kv=args.min_voltage_kv, forecast_load_mw=args.forecast_load_mw
    )
    if args.data is not None:
        logger.info("Data: %s", display_path(args.data))
        return TransmissionLinesService(load_lines(args.data), config)
    synth = SyntheticGridConfig(seed=args.seed, n_lines=args.n_lines)
    logger.info("Data: seeded synthetic grid (seed %d, %s lines)", synth.seed, f"{synth.n_lines:,}")
    return TransmissionLinesService(generate_synthetic_lines(synth), config)


def report_statistics(service: TransmissionLinesService) -> None:
    """Log the network statistics, top utilities and connectivity (first article block).

    Args:
        service: Service over the line records.
    """
    stats = service.get_statistics()
    logger.info("Total Transmission Lines: %s", f"{stats['total_lines']:,}")
    logger.info("In service: %s", f"{stats['in_service']:,}")
    logger.info("Total Network Length: %s miles", f"{stats['total_length_miles']:,.0f}")
    logger.info("Average Voltage: %.0f kV", stats["avg_voltage"])
    logger.info("Unique Owners: %s", f"{stats['unique_owners']:,}")
    logger.info("States covered: %d", stats.get("states_covered", 0))
    logger.info(
        "Overhead / underground lines: %s / %s",
        f"{stats['overhead_lines']:,}",
        f"{stats['underground_lines']:,}",
    )
    logger.info("\nVoltage class distribution:")
    for row in stats["voltage_distribution"]:
        logger.info(
            "  %-10s %8s (%.2f%%)", row["voltage_class"], f"{row['count']:,}", row["percentage"]
        )
    logger.info("\nTop %d Utilities by Line Count:", service.config.top_utilities)
    for utility in service.get_major_utilities():
        logger.info(
            "  %-40s | %6s lines | %8s miles",
            utility["name"][:UTILITY_WIDTH],
            f"{utility['line_count']:,}",
            f"{utility['total_miles']:,.0f}",
        )
    connectivity = service.analyze_grid_connectivity()
    logger.info("\nGrid Connectivity Analysis:")
    logger.info(
        "  Backbone lines (>=%.0f kV): %s (%.1f%%)",
        service.config.backbone_min_kv,
        f"{connectivity['backbone_lines']:,}",
        connectivity["backbone_percentage"],
    )
    logger.info("  Unique substations: %s", f"{connectivity['unique_substations']:,}")
    logger.info("  Maximum parallel lines: %s", connectivity.get("max_parallel_lines", "N/A"))


def report_corridors(service: TransmissionLinesService) -> list[str]:
    """Log the most critical corridors.

    Args:
        service: Service over the line records.

    Returns:
        ``substation_1`` of the top corridors, used for the capacity check.
    """
    top = identify_critical_corridors(service).head(service.config.top_corridors)
    logger.info("\nTop %d Critical Transmission Corridors:", service.config.top_corridors)
    logger.info(
        "%-30s %-30s %-6s %-8s %-6s", "Substation 1", "Substation 2", "Lines", "Max kV", "Score"
    )
    logger.info("-" * RULE_WIDTH)
    for row in top.itertuples(index=False):
        logger.info(
            "%-30s %-30s %-6d %-8.0f %-6.1f",
            str(row.substation_1)[:NAME_WIDTH],
            str(row.substation_2)[:NAME_WIDTH],
            row.parallel_lines,
            row.max_voltage,
            row.criticality_score,
        )
    return top["substation_1"].head(service.config.capacity_corridor_count).tolist()


def report_hierarchy(service: TransmissionLinesService) -> dict[str, dict[str, Any]]:
    """Log the voltage hierarchy table.

    Args:
        service: Service over the line records.

    Returns:
        The hierarchy, for plotting.
    """
    hierarchy = analyze_voltage_hierarchy(service)
    logger.info("\nTransmission Grid Voltage Hierarchy:")
    logger.info("=" * RULE_WIDTH)
    for category, stats in hierarchy.items():
        logger.info("\n%s", category)
        logger.info(
            "  Lines: %s (%.1f%% of total)", f"{stats['line_count']:,}", stats["percentage"]
        )
        logger.info("  Network length: %s miles", f"{stats['total_miles']:,.0f}")
        logger.info("  Average voltage: %.0f kV", stats["avg_voltage"])
        logger.info("  Unique owners: %d", stats["unique_owners"])
        logger.info("  Overhead: %.1f%%", stats["overhead_percentage"])
    return hierarchy


def report_territories(service: TransmissionLinesService) -> pd.DataFrame:
    """Log the utility territory table.

    Args:
        service: Service over the line records.

    Returns:
        The territory DataFrame, for plotting.
    """
    territories = map_utility_territories(service)
    logger.info("\nMajor Transmission Owners:")
    logger.info("%-40s %-8s %-10s %-8s %-10s", "Utility", "Lines", "Miles", "Avg kV", "In Service")
    logger.info("-" * RULE_WIDTH)
    for row in territories.itertuples(index=False):
        logger.info(
            "%-40s %-8s %-10s %-8.0f %.1f%%",
            str(row.owner)[:OWNER_WIDTH],
            f"{row.total_lines:,}",
            f"{row.total_miles:,.0f}",
            row.avg_voltage,
            row.in_service_pct,
        )
    return territories


def report_map(service: TransmissionLinesService, output_file: Path) -> None:
    """Write the GeoJSON map and log its size.

    Args:
        service: Service over the line records.
        output_file: GeoJSON destination.
    """
    geojson = create_interactive_grid_map(service, output_file)
    logger.info("\nGenerated interactive grid map: %s", display_path(output_file))
    logger.info("  Lines included: %s", f"{len(geojson['features']):,}")
    logger.info("  Total available: %s", f"{geojson['metadata']['total_available']:,}")


def report_capacity(service: TransmissionLinesService, corridor_ids: list[str]) -> None:
    """Log the capacity check for the given corridors.

    Args:
        service: Service over the line records.
        corridor_ids: Substation names that identify the corridors.
    """
    capacity = analyze_corridor_capacity(service, service.config.forecast_load_mw, corridor_ids)
    logger.info("\nTransmission Capacity Analysis")
    logger.info("Forecast Peak Load: %s MW", f"{capacity['forecast_load_mw']:,.0f}")
    logger.info("Total Corridor Capacity: %s MW", f"{capacity['total_capacity_mw']:,.0f}")
    logger.info("Utilization: %.1f%%", capacity["utilization_pct"])
    logger.info("Capacity Adequate: %s", "Yes" if capacity["capacity_adequate"] else "No")
    logger.info("\nCorridor Breakdown:")
    for corridor in capacity["corridors"]:
        logger.info(
            "  %s: %s MW (%d lines)",
            corridor["id"],
            f"{corridor['capacity_mw']:,.0f}",
            corridor["line_count"],
        )


def run(args: argparse.Namespace) -> int:
    """Run every analysis with parsed arguments.

    Args:
        args: Output of :func:`build_parser`'s ``parse_args``.

    Returns:
        Process exit code.
    """
    service = build_service(args)
    report_statistics(service)
    corridor_ids = report_corridors(service)
    hierarchy = report_hierarchy(service)
    territories = report_territories(service)
    report_map(service, args.grid_map)
    report_capacity(service, corridor_ids)
    if not args.no_figures:
        logger.info("")
        for path in (
            plot_voltage_hierarchy(hierarchy, args.figures_dir / "voltage_hierarchy.png"),
            plot_utility_territories(territories, args.figures_dir / "utility_territories.png"),
        ):
            logger.info("figure: %s", display_path(path))
    return 0


def main(argv: list[str] | None = None) -> int:
    """Parse arguments, configure logging and run.

    Args:
        argv: Arguments (defaults to ``sys.argv[1:]``).

    Returns:
        Process exit code.
    """
    args = build_parser().parse_args(argv)
    file_handler = configure_logging(args.output_log)
    try:
        return run(args)
    finally:
        logging.getLogger().removeHandler(file_handler)
        file_handler.close()


if __name__ == "__main__":
    raise SystemExit(main())
