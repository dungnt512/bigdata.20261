"""Deterministic bounded file selection; persist the returned list as a manifest."""
import hashlib
import math


def select_partitions(listing, seed, target_gb, sizes):
    if not math.isfinite(target_gb) or target_gb < 0:
        raise ValueError("target_gb must be finite and nonnegative")
    budget = int(target_gb * 1_000_000_000)
    keys = sorted(set(listing))
    for key in keys:
        if not isinstance(sizes[key], int) or sizes[key] <= 0:
            raise ValueError(f"Invalid source size: {key}")
    keys.sort(key=lambda key: (hashlib.sha256(f"{seed}:{key}".encode()).digest(), key))
    chosen, used = [], 0
    for key in keys:
        if used + sizes[key] <= budget:
            chosen.append(key)
            used += sizes[key]
    return chosen
