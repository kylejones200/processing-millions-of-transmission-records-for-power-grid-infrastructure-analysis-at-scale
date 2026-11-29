"""Group-sum kernel: the Python reference for the Rust port in ``rust/``."""

from __future__ import annotations

import numpy as np


def group_sum_by_key(keys: np.ndarray, values: np.ndarray, n_groups: int) -> np.ndarray:
    """Sum ``values`` per integer key, as a groupby-sum over keys ``0..n_groups-1``.

    The explicit loop mirrors ``rust/core/src/lib.rs`` line for line; keys outside
    ``[0, n_groups)`` are ignored in both.

    Args:
        keys: Integer group key of each value.
        values: Values to sum.
        n_groups: Number of groups.

    Returns:
        Sum per group, length ``n_groups``.

    Raises:
        ValueError: If ``keys`` and ``values`` differ in length.
    """
    k = np.asarray(keys, dtype=np.int64)
    v = np.asarray(values, dtype=float)
    if k.shape != v.shape:
        raise ValueError("keys and values must have the same length")
    sums = np.zeros(n_groups, dtype=float)
    for key, val in zip(k, v, strict=True):
        idx = int(key)
        if 0 <= idx < n_groups:
            sums[idx] += val
    return sums
