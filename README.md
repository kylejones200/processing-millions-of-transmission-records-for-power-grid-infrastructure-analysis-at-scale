# Processing Millions of Transmission Records for Power Grid Infrastructure Analysis at Scale

Companion code for the Medium article
[Processing Millions of Transmission Records for Power Grid Infrastructure Analysis at Scale](https://medium.com/@kyle-t-jones/processing-millions-of-transmission-records-for-power-grid-infrastructure-analysis-at-scale-fa3808997787).
The post as published is in [`article.md`](article.md).

## What the code computes

A `TransmissionLinesService` over the HIFLD map of U.S. electric power transmission lines
(94,619 lines):

- counts, owners, voltage classes and line types;
- length of every line, measured on the WGS84 ellipsoid from its mapped geometry;
- lines and miles per voltage band;
- substation pairs at 345 kV or more, ranked by voltage, parallel lines and length, where lines count
  as parallel only when both ends lie within 5 km of each other;
- owners with the most lines;
- the 345 kV and above network as GeoJSON with its mapped vertices.

The file's `Shape__Length` column equals the length in Web Mercator metres, which grows with
latitude, so it is checked in the log and not used for lengths.

HIFLD holds no line ratings, loads or dates built, so the code computes no capacity or utilization.

## Quick start

Requires [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run python -m transmission_grid.download   # 44 MB into data/, checksum verified
uv run python -m transmission_grid            # output.log, figures/, outputs/grid_map.geojson
uv run pytest -q                              # offline, no download needed
```

`--data FILE` or `MEDIUM_DATA_DIR=FOLDER` reads the file from elsewhere.

## Results

From [`output.log`](output.log):

| Measure | Value |
| --- | ---: |
| Lines / status recorded as in service | 94,619 / 73,684 |
| Length | 591,711 miles |
| Voltage known | 80,371 lines, median 115 kV |
| Owner not available | 18,040 lines (19.1%) |
| 500 kV and above | 860 lines, 32,254 miles |
| 345-499 kV | 2,607 lines, 66,414 miles |
| 220-344 kV | 7,260 lines, 88,867 miles |
| 100-219 kV | 42,367 lines, 237,113 miles |
| Below 100 kV | 27,277 lines, 119,384 miles |
| Pairs of named substations at 345 kV or more | 1,326, of which 1,136 have one mapped line |

Voltages and line ends are as HIFLD lists them: 59,111 lines are marked as inferred, and one
line (Celilo to Sylmar East) is listed at 1,000 kV. Status is missing for many lines of
some owners, so the in-service share of an owner reflects the record and not the equipment.

![Lines and miles by voltage](figures/voltage_hierarchy.png)

![Owners with the most lines](figures/utility_territories.png)

## Data

[HIFLD Next](https://hifld.publicenvirodata.org) copy of the HIFLD electric power transmission
lines, version 1.0.0 (producer: Oak Ridge National Laboratory for the Department of Energy; source
dated 2025-02-19). `tests/fixtures/` holds the 130 lines around Celilo, Oregon.

## Rust port

`rust/` holds a port of the group-sum loop in `transmission_grid.kernel`. The benchmark runs on
generated numbers and checks that both agree.

```bash
uvx maturin develop --uv --release -m rust/py/Cargo.toml
uv run --no-sync python -m transmission_grid.benchmark
```

## Layout

```
src/transmission_grid/   config, download, data, service, analysis, plotting, cli, kernel, benchmark
tests/                   offline tests on a real fixture and a hand-built table
figures/                 figures written by the CLI
rust/                    Rust port of the group-sum loop
```

## License

MIT, see [LICENSE](LICENSE).
