"""Deterministic bounded file selection; persist the returned list as a manifest.

Two strategies share the same seeded, budget-bounded ordering:

* ``random``: every snapshot file is a candidate (original pilot behaviour).
* ``dense``: only files whose compressed bytes per record reach a threshold are
  candidates. Upstream manifests publish ``content_length`` and ``record_count``
  per file, so the filter needs metadata only and no data download. Probing real
  files (see ``ingest.profile``) shows that bytes/record tracks relationship
  richness: authorships with institutions and referenced works add bytes.
"""
import hashlib
import math

STRATEGIES = ("random", "dense")
DEFAULT_MIN_RECORDS = 1000


def bytes_per_record(size, count):
    if not isinstance(size, int) or size <= 0 or not isinstance(count, int) or count <= 0:
        raise ValueError("size and record_count must be positive integers")
    return size / count


def dense_candidates(keys, sizes, counts, min_bytes_per_record, min_records=DEFAULT_MIN_RECORDS):
    """Keys whose compressed bytes/record >= threshold; order-independent.

    Files with fewer than ``min_records`` records are skipped: gzip framing then
    dominates their size, so bytes/record says nothing about relationship density
    (the 2026-10-14 snapshot has many 1-4 record files above any threshold).
    """
    if not math.isfinite(min_bytes_per_record) or min_bytes_per_record <= 0:
        raise ValueError("min_bytes_per_record must be positive and finite")
    if not isinstance(min_records, int) or isinstance(min_records, bool) or min_records < 1:
        raise ValueError("min_records must be a positive integer")
    return sorted(key for key in set(keys)
                  if bytes_per_record(sizes[key], counts[key]) >= min_bytes_per_record
                  and counts[key] >= min_records)


def select_dense_partitions(listing, seed, target_gb, sizes, counts, min_bytes_per_record,
                            min_records=DEFAULT_MIN_RECORDS):
    """Seeded budgeted selection restricted to relationship-dense files."""
    return select_partitions(dense_candidates(listing, sizes, counts, min_bytes_per_record, min_records),
                             seed, target_gb, sizes)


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
