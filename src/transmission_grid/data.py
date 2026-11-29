"""Load the HIFLD transmission lines file or generate a seeded stand-in with the same columns."""

from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pandas as pd

from transmission_grid.config import (
    COL_END_LAT,
    COL_END_LON,
    COL_ID,
    COL_LENGTH,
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
    MISSING_CODE,
    STATUS_IN_SERVICE,
    TYPE_OVERHEAD,
    TYPE_UNDERGROUND,
    SyntheticGridConfig,
)

logger = logging.getLogger(__name__)

# HIFLD-style VOLT_CLASS code for each synthetic nominal voltage (kV).
SYNTHETIC_VOLT_CLASS = {
    765: "345-765",
    500: "345-765",
    345: "345-765",
    230: "220-287",
    138: "100-161",
}
SYNTHETIC_OWNERS = (
    "PJM",
    "MISO",
    "SPP",
    "ERCOT",
    "CAISO",
    "Duke Energy",
    "Southern Company",
    "Exelon",
    "NextEra Energy",
    "American Electric Power",
    "Dominion Energy",
    "Berkshire Hathaway Energy",
    "Entergy",
    "FirstEnergy",
    "Xcel Energy",
)
SYNTHETIC_STATES = ("TX", "CA", "PA", "IL", "OH", "NC", "GA", "FL", "NY", "MI")
STATUS_PROPOSED = "PROPOSED"
STATUS_DECOMMISSIONED = "DECOMMISSIONED"
SUBSTATION_PREFIX = "SUB_"


def generate_synthetic_lines(config: SyntheticGridConfig | None = None) -> pd.DataFrame:
    """Generate transmission line records with the HIFLD columns the article uses.

    Args:
        config: Generator settings; defaults to :class:`SyntheticGridConfig`.

    Returns:
        One row per line segment, lengths in feet, voltages in kV.
    """
    cfg = config or SyntheticGridConfig()
    rng = np.random.default_rng(cfg.seed)
    n = cfg.n_lines
    decommissioned_share = 1 - cfg.in_service_share - cfg.proposed_share
    voltage = rng.choice(np.array(cfg.voltages_kv), size=n, p=np.array(cfg.voltage_probs))
    frame = pd.DataFrame(
        {
            COL_ID: np.arange(1, n + 1),
            COL_VOLTAGE: voltage.astype(float),
            COL_VOLT_CLASS: [SYNTHETIC_VOLT_CLASS[int(v)] for v in voltage],
            COL_OWNER: rng.choice(np.array(SYNTHETIC_OWNERS), size=n),
            COL_STATE: rng.choice(np.array(SYNTHETIC_STATES), size=n),
            COL_STATUS: rng.choice(
                np.array([STATUS_IN_SERVICE, STATUS_PROPOSED, STATUS_DECOMMISSIONED]),
                size=n,
                p=[cfg.in_service_share, cfg.proposed_share, decommissioned_share],
            ),
            COL_TYPE: rng.choice(
                np.array([TYPE_OVERHEAD, TYPE_UNDERGROUND]),
                size=n,
                p=[cfg.overhead_share, 1 - cfg.overhead_share],
            ),
            COL_START_LAT: rng.uniform(*cfg.lat_range_deg, size=n),
            COL_START_LON: rng.uniform(*cfg.lon_range_deg, size=n),
            COL_END_LAT: rng.uniform(*cfg.lat_range_deg, size=n),
            COL_END_LON: rng.uniform(*cfg.lon_range_deg, size=n),
            COL_LENGTH: rng.exponential(cfg.mean_length_ft, size=n),
            COL_SUB_1: make_substation_names(rng, cfg.n_substations, n),
            COL_SUB_2: make_substation_names(rng, cfg.n_substations, n),
        }
    )
    return frame


def make_substation_names(rng: np.random.Generator, n_substations: int, size: int) -> list[str]:
    """Draw substation names ``SUB_1``..``SUB_<n_substations>``.

    Args:
        rng: Random generator.
        n_substations: Number of distinct names.
        size: Number of names to draw.

    Returns:
        Drawn names.
    """
    return [f"{SUBSTATION_PREFIX}{i}" for i in rng.integers(1, n_substations + 1, size=size)]


def load_lines(path: Path) -> pd.DataFrame:
    """Read transmission lines from Parquet or CSV, chosen by file extension.

    Args:
        path: HIFLD transmission lines file.

    Returns:
        Records with ``VOLTAGE`` sentinel values replaced by NaN.

    Raises:
        FileNotFoundError: If ``path`` does not exist.
    """
    if not path.is_file():
        raise FileNotFoundError(path)
    frame = pd.read_parquet(path) if path.suffix == ".parquet" else pd.read_csv(path)
    logger.debug("loaded %d transmission lines from %s", len(frame), path.name)
    return standardize_lines(frame)


def standardize_lines(frame: pd.DataFrame) -> pd.DataFrame:
    """Add the article's ``latitude``/``longitude`` aliases and mark missing voltages.

    HIFLD codes an unknown voltage as ``-999999``; it becomes NaN so averages ignore it.

    Args:
        frame: Raw transmission line records.

    Returns:
        A copy with a float ``VOLTAGE`` column where the sentinel is NaN.
    """
    out = frame.copy()
    if COL_START_LAT in out.columns and COL_START_LON in out.columns:
        out["latitude"] = out[COL_START_LAT]
        out["longitude"] = out[COL_START_LON]
    if COL_VOLTAGE in out.columns:
        voltage = pd.to_numeric(out[COL_VOLTAGE], errors="coerce").astype(float)
        out[COL_VOLTAGE] = voltage.where(voltage != MISSING_CODE)
    return out
