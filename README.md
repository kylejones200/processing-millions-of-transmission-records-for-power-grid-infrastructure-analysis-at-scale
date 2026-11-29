# Processing Millions of Transmission Records for Power Grid Infrastructure Analysis at Scale

Companion code for the Medium article
[Processing Millions of Transmission Records for Power Grid Infrastructure Analysis at Scale](https://medium.com/@kyle-t-jones/processing-millions-of-transmission-records-for-power-grid-infrastructure-analysis-at-scale-fa3808997787).
The published text, with its code listings, is in [article.md](article.md).

## What the article shows

The article builds a `TransmissionLinesService` over the HIFLD (Homeland Infrastructure
Foundation-Level Data) U.S. electric power transmission lines table and uses it to:

- summarize the network (line counts, miles, average voltage, owners, overhead vs underground);
- score critical corridors between substation pairs by voltage, parallel lines and length;
- break the grid into the voltage hierarchy (>=500, 345-499, 220-344, 100-219 kV);
- profile the largest transmission owners;
- export the 345-765 kV backbone as GeoJSON for Leaflet, Mapbox or Kepler.gl;
- compare a forecast peak load with the capacity of lines at selected substations.

## Quick start

```bash
uv sync
uv run python -m transmission_grid          # all analyses, figures, GeoJSON, output.log
uv run python -m transmission_grid --help   # settings (seed, data file, kV threshold, load)
uv run pytest -q
```

## Data

By default the CLI runs on a seeded synthetic grid (`SyntheticGridConfig`: seed 42, 50,000
lines, HIFLD column names, voltages 138-765 kV, lengths in feet), so every number below is
reproducible offline. To run on the real table, download the HIFLD *Electric Power
Transmission Lines* layer as CSV or Parquet and pass it:

```bash
uv run python -m transmission_grid --data HIFLD_Transmission_Lines.parquet
```

The code expects the columns used in the article (`ID`, `TYPE`, `STATUS`, `OWNER`, `VOLTAGE`,
`VOLT_CLASS`, `SUB_1`, `SUB_2`, `SHAPE__Length`, and optionally `STATE`, `START_LAT`/`START_LON`,
`END_LAT`/`END_LON`). HIFLD's `-999999` voltage code is treated as missing. As in the article,
`SHAPE__Length` is divided by 5,280 to report miles. The HIFLD file is not committed.

## Article section to code

| Article section | Code |
|---|---|
| Building the Transmission Lines Service | `service.TransmissionLinesService` (`get_statistics`, `get_voltage_class_distribution`, `get_lines_by_voltage_class`, `get_lines_by_owner`, `get_major_utilities`, `analyze_grid_connectivity`, `search_lines`, `export_for_visualization`) |
| Spatial Analysis: Finding Critical Corridors | `analysis.identify_critical_corridors` |
| Voltage Class Analysis | `analysis.analyze_voltage_hierarchy` |
| Owner Analysis: Mapping Utility Territories | `analysis.map_utility_territories` |
| Visualization: Bringing the Grid to Life | `analysis.create_interactive_grid_map` (writes `outputs/grid_map.geojson`) |
| Integration with Load Forecasting | `analysis.analyze_corridor_capacity` |
| Example usage blocks | `cli.py` (`python -m transmission_grid`) |

Thresholds, weights and limits (345 kV backbone, 0.4/0.4/0.2 criticality weights against
765 kV, 80% utilization threshold, the 765/500/345/230/138 kV capacity table, 28,500 MW
forecast) live in `config.AnalysisConfig`; the capacity check uses the substations of the
top three critical corridors.

## Results

[output.log](output.log) holds everything the CLI reports for the default synthetic run. Key
numbers:

| Measure | Value |
|---|---|
| Lines / network length | 50,000 / 470,338 miles |
| Average voltage | 288 kV |
| Backbone lines (>=345 kV) | 22,372 (44.7%) |
| Maximum parallel lines in a corridor | 3 |
| Top corridor | SUB_987 - SUB_598, 765 kV, score 86.2 |
| Capacity check | 28,500 MW vs 149,400 MW, 19.1% utilization, adequate |

The article prints no results of its own, so these figures describe the synthetic grid, not
the real HIFLD network.

![Voltage hierarchy](figures/voltage_hierarchy.png)

![Major transmission owners](figures/utility_territories.png)

## Rust port of the group-sum kernel

`rust/` holds a Rust version of the group-by-sum loop in `transmission_grid.kernel`
(`rust/core` library, `rust/py` PyO3 bindings, `rust/bench` CLI benchmark).

```bash
(cd rust && cargo run --release -p processing_millions_of_transmission_records_for_power_grid_infrastructure_analysis_at_scale_bench)
uv pip install maturin
uv run maturin develop --uv --release -m rust/py/Cargo.toml   # optional extension
uv run python -m transmission_grid.benchmark   # Python vs Rust timing and parity
```

## Layout

```
article.md                  published article
src/transmission_grid/      config, data, service, analysis, plotting, kernel, benchmark, cli
tests/                      offline tests on a hand-built table and a small synthetic grid
figures/                    figures written by the CLI
output.log                  results of the last CLI run
rust/                       Rust port of the group-sum kernel
```

## Disclaimer

Educational/demo code only. Not financial, safety, or engineering advice. Verify results
independently before any operational use.

## License

MIT — see [LICENSE](LICENSE).
