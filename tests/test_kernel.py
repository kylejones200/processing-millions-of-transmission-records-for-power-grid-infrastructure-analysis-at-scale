"""Tests for the group-sum kernel and the benchmark wiring (no Rust build needed)."""

import logging

import numpy as np
import pytest

from transmission_grid.benchmark import BenchmarkConfig, make_workload, run_benchmark
from transmission_grid.kernel import group_sum_by_key


def test_group_sum_matches_bincount_and_ignores_out_of_range_keys():
    keys = np.array([0, 1, 1, 3, -1, 7])
    values = np.array([1.0, 2.0, 3.0, 4.0, 100.0, 100.0])
    np.testing.assert_allclose(group_sum_by_key(keys, values, 4), [1.0, 5.0, 0.0, 4.0])
    rng = np.random.default_rng(0)
    k, v = rng.integers(0, 20, 1000), rng.normal(size=1000)
    np.testing.assert_allclose(group_sum_by_key(k, v, 20), np.bincount(k, v, minlength=20))


def test_group_sum_rejects_length_mismatch():
    with pytest.raises(ValueError):
        group_sum_by_key(np.array([0, 1]), np.array([1.0]), 2)


def test_benchmark_runs_without_rust_extension(caplog):
    caplog.set_level(logging.INFO)
    cfg = BenchmarkConfig(n_values=100, python_iterations=2)
    keys, values = make_workload(cfg)
    assert keys.max() == cfg.n_groups - 1 and len(values) == 100
    assert run_benchmark(cfg) == 0
    assert "Python:" in caplog.text
