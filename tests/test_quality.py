import copy
import unittest
from etl.quality import gate


class QualityTests(unittest.TestCase):
    def test_gate_boundaries_and_failures(self):
        report = {"entities": {"works": {"input": 100, "rejected": 1, "output": 99}},
                  "coverage": {"authors": {"total": 100, "matched": 99}},
                  "duplicate_keys": 0, "gold_mismatches": 0}
        self.assertEqual(gate(report), [])
        for section, key in (("duplicate_keys", None), ("gold_mismatches", None)):
            bad = copy.deepcopy(report)
            bad[section] = 1
            self.assertTrue(gate(bad))
        bad = copy.deepcopy(report)
        bad["coverage"]["authors"]["matched"] = 98
        self.assertTrue(gate(bad))
        bad["entities"]["works"]["output"] = 0
        self.assertGreaterEqual(len(gate(bad)), 2)
        for threshold in (-1, 2, float("nan")):
            with self.assertRaises(ValueError):
                gate(report, threshold)
