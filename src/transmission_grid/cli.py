"""Command line entry point."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from transmission_grid.analysis import (
    analyze_voltage_hierarchy,
    check_shape_length,
    list_corridors,
    write_grid_map,
)
from transmission_grid.config import (
    DATA_SHA256,
    FIGURES_DIR,
    GRID_MAP_PATH,
    OUTPUT_LOG,
    PERCENT,
    AnalysisConfig,
    resolve_data_file,
)
from transmission_grid.data import hash_file, load_lines
from transmission_grid.plotting import plot_utility_territories, plot_voltage_hierarchy
from transmission_grid.service import TransmissionLinesService

LOG_FORMAT = "%(message)s"
logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI parser.

    Returns:
        Configured parser.
    """
    config = AnalysisConfig()
    parser = argparse.ArgumentParser(prog="transmission-grid")
    parser.add_argument("--data", type=Path, default=None, help="HIFLD GeoParquet file")
    parser.add_argument("--min-voltage-kv", type=float, default=config.backbone_min_kv)
    parser.add_argument("--figures-dir", type=Path, default=FIGURES_DIR)
    parser.add_argument("--grid-map", type=Path, default=GRID_MAP_PATH)
    parser.add_argument("--output-log", type=Path, default=OUTPUT_LOG)
    return parser


def configure_logging(output_log: Path) -> logging.FileHandler:
    """Send report lines to stdout and to ``output_log``.

    Args:
        output_log: File that receives a copy of every reported line.

    Returns:
        The file handler, for the caller to close.
    """
    output_log.parent.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(output_log, mode="w", encoding="utf-8")
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, stream=sys.stdout)
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(handler)
    return handler


def report_statistics(service: TransmissionLinesService) -> None:
    """Log the network statistics and the length check.

    Args:
        service: Service over the line records.
    """
    stats = service.get_statistics()
    total = stats["total_lines"]
    logger.info(
        "Lines: %s, status recorded as in service: %s", f"{total:,}", f"{stats['in_service']:,}"
    )
    logger.info(
        "Length: %s miles, geodesic on the WGS84 ellipsoid from the mapped geometry",
        f"{stats['total_miles']:,.0f}",
    )
    low, middle, high = check_shape_length(service.lines_data)
    logger.info(
        "Shape__Length / Web Mercator metres: median %.4f (0.1-99.9%% %.4f-%.4f); "
        "the column is not used for lengths",
        middle,
        low,
        high,
    )
    logger.info(
        "Voltage known for %s lines, median %.0f kV; INFERRED = Y on %s lines",
        f"{stats['voltage_known']:,}",
        stats["median_voltage"],
        f"{stats['inferred']:,}",
    )
    logger.info(
        "Named owners: %s; owner not available on %s lines (%.1f%%)",
        f"{stats['named_owners']:,}",
        f"{stats['owner_missing']:,}",
        PERCENT * stats["owner_missing"] / total,
    )
    logger.info(
        "Overhead: %s, underground: %s",
        f"{stats['overhead_lines']:,}",
        f"{stats['underground_lines']:,}",
    )
    logger.info("HIFLD voltage classes:")
    for name, count in service.get_voltage_class_distribution().items():
        logger.info("  %-14s %7s", name, f"{count:,}")


def report_hierarchy(hierarchy: dict[str, dict]) -> None:
    """Log the voltage bands.

    Args:
        hierarchy: Output of :func:`analyze_voltage_hierarchy`.
    """
    logger.info("Voltage bands (share of lines with a known voltage):")
    for label, band in hierarchy.items():
        logger.info(
            "  %-17s %7s lines %5.1f%%  %8s miles  %4d owners  %5.1f%% overhead",
            label,
            f"{band['lines']:,}",
            band["share_pct"],
            f"{band['miles']:,.0f}",
            band["owners"],
            band["overhead_pct"],
        )


def report_corridors(service: TransmissionLinesService) -> None:
    """Log the backbone substation pairs.

    Args:
        service: Service over the line records.
    """
    table = list_corridors(service)
    single = int((table["parallel_lines"] == 1).sum())
    split = int((table["parallel_lines"] < table["records"]).sum())
    logger.info(
        "Substation pairs at %.0f kV or more with both ends named: %d; %d with one mapped line",
        service.config.backbone_min_kv,
        len(table),
        single,
    )
    logger.info(
        "  %d pairs share names but not locations in at least one record; those records are not "
        "counted as parallel",
        split,
    )
    for row in table.head(service.config.top_corridors).itertuples():
        logger.info(
            "  %4.0f kV  %d line(s)  %6.1f miles  %s - %s (%s)",
            row.max_kv,
            row.parallel_lines,
            row.longest_miles,
            row.substation_1,
            row.substation_2,
            row.owners or "owner not available",
        )


def report_owners(service: TransmissionLinesService) -> None:
    """Log the owners with the most lines.

    Args:
        service: Service over the line records.
    """
    logger.info("Owners with the most lines:")
    for owner, row in service.profile_owners(service.config.top_utilities).iterrows():
        logger.info(
            "  %-40s %5d lines  %7s miles  median %3.0f kV  recorded in service %5.1f%%",
            owner,
            row["lines"],
            f"{row['miles']:,.0f}",
            row["median_kv"],
            row["in_service_pct"],
        )


def main(argv: list[str] | None = None) -> int:
    """Run every analysis.

    Args:
        argv: Arguments (defaults to ``sys.argv[1:]``).

    Returns:
        Process exit code.
    """
    args = build_parser().parse_args(argv)
    handler = configure_logging(args.output_log)
    try:
        path = resolve_data_file(args.data)
        digest = hash_file(path)
        logger.info(
            "HIFLD electric power transmission lines (HIFLD Next v1.0.0); SHA-256 %s (%s)",
            digest,
            "the recorded file" if digest == DATA_SHA256 else "differs from the recorded file",
        )
        config = AnalysisConfig(backbone_min_kv=args.min_voltage_kv)
        service = TransmissionLinesService(load_lines(path), config)
        hierarchy = analyze_voltage_hierarchy(service)
        report_statistics(service)
        report_hierarchy(hierarchy)
        report_corridors(service)
        report_owners(service)
        geojson = write_grid_map(service, args.grid_map)
        logger.info(
            "GeoJSON map of the backbone: %s of %s lines",
            f"{geojson['metadata']['displayed']:,}",
            f"{geojson['metadata']['total_available']:,}",
        )
        plot_voltage_hierarchy(hierarchy, args.figures_dir / "voltage_hierarchy.png")
        plot_utility_territories(
            service.profile_owners(), args.figures_dir / "utility_territories.png"
        )
        return 0
    finally:
        logging.getLogger().removeHandler(handler)
        handler.close()


if __name__ == "__main__":
    raise SystemExit(main())
