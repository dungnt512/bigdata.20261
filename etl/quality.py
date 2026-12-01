"""Pure policy checks shared by pipeline tests and the distributed pipeline."""
import math


def gate(report, max_reject_fraction=0.01, min_dimension_coverage=0.99):
    for value in (max_reject_fraction, min_dimension_coverage):
        if not math.isfinite(value) or not 0 <= value <= 1:
            raise ValueError("DQ thresholds must be finite fractions in [0,1]")
    failures = []
    for entity, counts in report["entities"].items():
        total = counts["input"]
        if not total or not counts.get("selected_output", counts["output"]):
            failures.append(f"{entity}: empty input/output")
        if total and counts["rejected"] / total > max_reject_fraction:
            failures.append(f"{entity}: reject fraction exceeds threshold")
    for name, counts in report["coverage"].items():
        if counts["total"] and counts["matched"] / counts["total"] < min_dimension_coverage:
            failures.append(f"{name}: dimension coverage below threshold")
    if report["duplicate_keys"]:
        failures.append("duplicate business keys")
    if report["gold_mismatches"]:
        failures.append("Gold violates independent Silver invariants")
    return failures
