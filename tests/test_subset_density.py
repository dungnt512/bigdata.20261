import gzip
import json
import unittest
from ingest.lock import build
from ingest.profile import choose_probes, file_rows, parse_prefix, relationship_stats, spearman, stratum, summarize
from ingest.subset import dense_candidates, select_dense_partitions


def manifest(entity, files):
    return {"date": "2026-10-14", "files": [
        {"url": f"s3://openalex/data/jsonl/{entity}/updated_date=2026-10-14/part_{i:04d}.gz",
         "meta": {"content_length": size, "record_count": count}} for i, (size, count) in enumerate(files)]}


class DenseSelectionTests(unittest.TestCase):
    def test_threshold_is_order_independent_and_budgeted(self):
        sizes = {"a": 2000, "b": 1000, "c": 4400, "d": 900}
        counts = {"a": 1, "b": 1, "c": 2, "d": 1}
        self.assertEqual(dense_candidates(["d", "c", "b", "a"], sizes, counts, 2000, min_records=1), ["a", "c"])
        first = select_dense_partitions(list(sizes), 7, 0.000005, sizes, counts, 2000, min_records=1)
        self.assertEqual(first, select_dense_partitions(list(reversed(sizes)), 7, 0.000005, sizes, counts, 2000,
                                                        min_records=1))
        self.assertTrue(set(first) <= {"a", "c"})
        self.assertLessEqual(sum(sizes[k] for k in first), 5000)
        for bad in (0, -1, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                dense_candidates(["a"], sizes, counts, bad, min_records=1)
        for bad in (0, -1, 1.5, True):
            with self.assertRaises(ValueError):
                dense_candidates(["a"], sizes, counts, 2000, min_records=bad)
        with self.assertRaises(ValueError):
            dense_candidates(["z"], {"z": 10}, {"z": 0}, 1)

    def test_tiny_files_are_not_dense(self):
        # A 1-record file is mostly gzip framing: high bytes/record but no signal.
        sizes = {"tiny": 3700, "big": 2_150_000_000, "thin": 870_000_000}
        counts = {"tiny": 1, "big": 1_000_000, "thin": 1_000_000}
        self.assertEqual(dense_candidates(list(sizes), sizes, counts, 2000), ["big"])
        self.assertEqual(dense_candidates(list(sizes), sizes, counts, 2000, min_records=1), ["big", "tiny"])

    def test_lock_dense_strategy_records_policy(self):
        docs = {"works": manifest("works", [(3000, 1), (500, 1), (4500, 2)]),
                "institutions": manifest("institutions", [(100, 2)]),
                "topics": manifest("topics", [(50, 1)])}
        locked = build(docs, 0.00001, 0.0001, 42, "dense", 2000, min_records=1)
        works = [o for o in locked["objects"] if o["entity"] == "works"]
        self.assertTrue(works and all(o["size"] / o["record_count"] >= 2000 for o in works))
        policy = locked["selection_policy"]
        self.assertEqual((policy["strategy"], policy["min_bytes_per_record"], policy["min_records"]),
                         ("dense", 2000, 1))
        self.assertEqual(policy["selected_works_bytes"], sum(o["size"] for o in works))
        self.assertEqual(build(docs, 0.00001, 0.0001, 42, "dense", 2000, min_records=1), locked)
        only_two = build(docs, 0.00001, 0.0001, 42, "dense", 2000, min_records=2)
        self.assertEqual([o["record_count"] for o in only_two["objects"] if o["entity"] == "works"], [2])
        self.assertEqual(build(docs, 0.00001, 0.0001, 42)["selection_policy"]["strategy"], "random")
        with self.assertRaises(ValueError):
            build(docs, 0.00001, 0.0001, 42, "dense", 2000)  # default min_records skips 1-2 record files
        with self.assertRaises(ValueError):
            build(docs, 0.00001, 0.0001, 42, "dense", 10**9, min_records=1)  # no file is dense enough
        with self.assertRaises(ValueError):
            build(docs, 0.00001, 0.0001, 42, "unknown")


class ProfileTests(unittest.TestCase):
    def test_strata_summary_and_seeded_probes(self):
        doc = manifest("works", [(900_000, 1000), (1_600_000, 1000), (2_500_000, 1000), (2_600_000, 1000)])
        rows = file_rows(doc)
        self.assertEqual(stratum(999.9), "0-1000")
        self.assertEqual(stratum(2000), ">=2000")
        groups = summarize(rows)
        self.assertEqual(groups[">=2000"]["files"], 2)
        self.assertEqual(sum(g["records"] for g in groups.values()), 4000)
        probes = choose_probes(rows, 1, 42, min_records=1)
        self.assertEqual(len(probes), 3)
        self.assertEqual(probes, choose_probes(list(reversed(rows)), 1, 42, min_records=1))

    def test_prefix_parser_drops_truncated_tail_and_counts_pairs(self):
        works = [{"type": "article", "referenced_works": ["W1", "W2"],
                  "authorships": [{"institutions": [{"id": "I1"}, {"id": "I2"}]}, {"institutions": [{"id": "I3"}]}]},
                 {"type": "dataset", "authorships": []}]
        blob = gzip.compress(("\n".join(json.dumps(w) for w in works) + '\n{"type": "trunc').encode())
        records, json_bytes = parse_prefix(blob)
        self.assertEqual(len(records), 2)
        self.assertGreater(json_bytes, 0)
        stats = relationship_stats(records)
        self.assertEqual(stats["with_institution"], 0.5)
        self.assertEqual(stats["institution_pairs_per_1k_works"], 1500)  # 3 institutions -> 3 pairs over 2 works
        self.assertEqual(stats["references_mean"], 1)
        self.assertAlmostEqual(spearman([1, 2, 3, 4], [10, 20, 30, 40]), 1.0)
        self.assertIsNone(spearman([1, 2], [1, 2]))
        with self.assertRaises(ValueError):
            relationship_stats([])


if __name__ == "__main__":
    unittest.main()
