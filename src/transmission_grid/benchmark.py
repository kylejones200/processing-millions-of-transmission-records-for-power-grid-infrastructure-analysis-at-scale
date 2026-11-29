"""Time the Python group-sum kernel against the optional PyO3 build of ``rust/py``.

Run with ``python -m transmission_grid.benchmark`` after
``maturin develop --release -m rust/py/Cargo.toml`` (without the build, only Python is timed).
"""

from __future__ import annotations

import importlib
import logging
import sys
import time
from dataclasses import dataclass

import numpy as np

from transmission_grid.kernel import group_sum_by_key

logger = logging.getLogger(__name__)

RUST_MODULE = (
    "processing_millions_of_transmission_records_for_power_grid_infrastructure_analysis_at_scale_rs"
)
MIN_SECONDS = 1e-9  # guards the speedup ratio against a zero timing
PARITY_RTOL = 1e-10  # relative tolerance for Python vs Rust sums


@dataclass(frozen=True)
class BenchmarkConfig:
    """Benchmark workload.

    Attributes:
        n_values: Number of values summed per call.
        n_groups: Number of group keys.
        python_iterations: Calls timed for the Python kernel.
        rust_iterations: Calls timed inside Rust.
        value_step: Step of the sine argument used to build the values.
    """

    n_values: int = 10_000
    n_groups: int = 50
    python_iterations: int = 200
    rust_iterations: int = 5_000
    value_step: float = 0.01


def make_workload(cfg: BenchmarkConfig) -> tuple[np.ndarray, np.ndarray]:
    """Build contiguous keys and values for the benchmark.

    Args:
        cfg: Workload settings.

    Returns:
        ``(keys, values)`` arrays.
    """
    idx = np.arange(cfg.n_values)
    keys = np.ascontiguousarray(idx % cfg.n_groups, dtype=np.int64)
    values = np.ascontiguousarray(np.sin(idx * cfg.value_step) + 1.0)
    return keys, values


def time_python(cfg: BenchmarkConfig, keys: np.ndarray, values: np.ndarray) -> float:
    """Return seconds per Python kernel call.

    Args:
        cfg: Workload settings.
        keys: Group keys.
        values: Values to sum.

    Returns:
        Mean seconds per call.
    """
    start = time.perf_counter()
    for _ in range(cfg.python_iterations):
        group_sum_by_key(keys, values, cfg.n_groups)
    return (time.perf_counter() - start) / cfg.python_iterations


def run_benchmark(cfg: BenchmarkConfig | None = None) -> int:
    """Log Python (and, when built, Rust) timings and check parity.

    Args:
        cfg: Workload settings; defaults to :class:`BenchmarkConfig`.

    Returns:
        Process exit code.
    """
    cfg = cfg or BenchmarkConfig()
    keys, values = make_workload(cfg)
    py_s = time_python(cfg, keys, values)
    logger.info("Python: %.3e s per call", py_s)
    try:
        rs = importlib.import_module(RUST_MODULE)
    except ImportError:
        logger.info("Rust extension not built: maturin develop --release -m rust/py/Cargo.toml")
        return 0
    rs_s = rs.bench_kernel_py(keys, values, cfg.n_groups, cfg.rust_iterations) / cfg.rust_iterations
    logger.info("Rust:   %.3e s per call (speedup %.1fx)", rs_s, py_s / max(rs_s, MIN_SECONDS))
    np.testing.assert_allclose(
        group_sum_by_key(keys, values, cfg.n_groups),
        np.asarray(rs.group_sum_by_key_py(keys, values, cfg.n_groups)),
        rtol=PARITY_RTOL,
    )
    logger.info("Correctness: OK")
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    raise SystemExit(run_benchmark())
