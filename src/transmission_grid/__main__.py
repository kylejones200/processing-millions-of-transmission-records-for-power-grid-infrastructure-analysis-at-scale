"""Allow ``python -m transmission_grid``."""

from transmission_grid.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
