"""Check the three archived summaries without importing the database client."""

import json
import math
from pathlib import Path


RESULTS = Path(__file__).resolve().parents[1] / "results"
METRICS = (
    ("covered_lines", "total_lines", "line_pct"),
    ("covered_branches", "total_branches", "branch_pct"),
    ("covered_functions", "total_functions", "func_pct"),
    ("distributed_lines_covered", "distributed_lines_total", "distributed_line_pct"),
    ("distributed_branches_covered", "distributed_branches_total", "distributed_branch_pct"),
)
MODES = ("baseline_sqlsmith", "ablation_random", "guided")


def read_summary(mode, directory=RESULTS):
    path = directory / f"{mode}_results.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    if data["mode"] != mode or {"faults", "sqlsmith_log_tail"} & data.keys():
        raise ValueError(f"{path.name}: unexpected mode or raw details")
    counts = [data[k] for k in ("total_queries", "total_success", "total_errors")]
    if any(type(v) is not int or v < 0 for v in counts):
        raise ValueError(f"{mode}: inconsistent query count")
    gap = counts[0] - counts[1] - counts[2]
    # These files describe a fixed experiment. Preserve the documented discrepancy.
    if gap != (8 if mode == "guided" else 0):
        raise ValueError(f"{mode}: unexpected query count gap {gap}")
    if (data["duration_s"], data["epoch_s"], data["seed"]) != (120, 30, 2026):
        raise ValueError(f"{mode}: unexpected experiment settings")
    cov = data["final_coverage"]
    for count, total, pct in METRICS:
        if not 0 <= cov[count] <= cov[total] or cov[total] <= 0:
            raise ValueError(f"{mode}: invalid {count}")
        if not math.isclose(100 * cov[count] / cov[total], cov[pct], abs_tol=0.000051):
            raise ValueError(f"{mode}: inconsistent {pct}")
    # Distributed files overlap directory-based subsystems and are not additive.
    for key in ("covered_lines", "total_lines", "covered_branches", "total_branches",
                "covered_functions", "total_functions"):
        if sum(s[key] for s in cov["subsystems"].values()) != cov[key]:
            raise ValueError(f"{mode}: subsystem sum differs for {key}")

    points = data["timeseries"]
    if [p["elapsed_s"] for p in points] != [30, 60, 90, 120]:
        raise ValueError(f"{mode}: unexpected checkpoint times")
    previous = 0
    for i, point in enumerate(points, 1):
        delta = point["covered_lines"] - previous
        if point["epoch"] != i or delta < 0 or point["new_lines_in_epoch"] != delta:
            raise ValueError(f"{mode}: inconsistent line increment at checkpoint {i}")
        previous = point["covered_lines"]
        for count, total, pct in METRICS[:2]:
            if point[total] != cov[total] or not math.isclose(
                100 * point[count] / cov[total], point[pct], abs_tol=0.000051
            ):
                raise ValueError(f"{mode}: inconsistent {pct} at checkpoint {i}")
    last = points[-1]
    for key in ("covered_lines", "covered_branches", "line_pct", "branch_pct",
                "func_pct", "distributed_line_pct", "distributed_branch_pct"):
        if last[key] != cov[key]:
            raise ValueError(f"{mode}: last checkpoint differs for {key}")
    for key in ("queries", "errors", "crashes", "success"):
        # SQLsmith reports successes only in the summary.
        if key == "success" and mode == "baseline_sqlsmith":
            continue
        if last[key] != data["total_" + key]:
            raise ValueError(f"{mode}: last checkpoint differs for {key}")
    return data


def main():
    rows = [read_summary(m) for m in MODES]
    totals = {tuple(d["final_coverage"][k] for _, k, _ in METRICS) for d in rows}
    if len(totals) != 1:
        raise ValueError("Coverage denominators differ")
    for d in rows:
        c = d["final_coverage"]
        print(f"{d['mode']:20} lines {c['line_pct']:6.2f}%  branches {c['branch_pct']:6.2f}%")
    base, random, guided = [d["final_coverage"]["covered_lines"] for d in rows]
    total = rows[0]["final_coverage"]["total_lines"]
    for label, ref in (("baseline", base), ("random", random)):
        print(f"Guided vs {label}: {guided-ref:+,} lines ({100*(guided-ref)/total:+.2f} pp)")
    print("NOTE: guided query count gap = 8 (documented in docs/RESULTS.md)")


if __name__ == "__main__":
    main()
