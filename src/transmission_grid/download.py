"""Download the HIFLD transmission lines file and check its SHA-256."""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
import urllib.request
from pathlib import Path

from transmission_grid.config import DATA_FILE, DATA_SHA256, DATA_URL, DEFAULT_DATA_DIR
from transmission_grid.data import hash_file

logger = logging.getLogger(__name__)


def fetch_file(folder: Path) -> Path:
    """Download the file into ``folder``.

    Args:
        folder: Destination folder.

    Returns:
        Path of the file.

    Raises:
        ValueError: If the download does not match the recorded checksum.
    """
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / DATA_FILE
    partial = path.with_suffix(".part")
    with urllib.request.urlopen(DATA_URL) as response, partial.open("wb") as target:
        shutil.copyfileobj(response, target)
    if hash_file(partial) != DATA_SHA256:
        partial.unlink()
        raise ValueError(f"checksum mismatch for {DATA_URL}")
    return partial.replace(path)


def main(argv: list[str] | None = None) -> int:
    """Run the download.

    Args:
        argv: Arguments (defaults to ``sys.argv[1:]``).

    Returns:
        Process exit code.
    """
    parser = argparse.ArgumentParser(prog="python -m transmission_grid.download")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    logger.info("saved %s (SHA-256 verified)", fetch_file(args.data_dir).name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
