"""Offline checks for the archived experiment summaries."""

import json
import tempfile
import unittest
from pathlib import Path

from scripts.check_results import MODES, RESULTS, read_summary


class SummaryTests(unittest.TestCase):
    def test_archived_coverage(self):
        rows = [read_summary(mode)["final_coverage"] for mode in MODES]
        self.assertEqual([c["covered_lines"] for c in rows], [58863, 63611, 73704])
        self.assertEqual([c["distributed_lines_covered"] for c in rows], [850, 1448, 1461])
        for c in rows:
            self.assertEqual(c["total_lines"], 199529)
            self.assertEqual(c["distributed_lines_total"], 5677)

    def test_report_module_totals(self):
        random, guided = [
            read_summary(m)["final_coverage"]["subsystems"] for m in MODES[1:]
        ]
        self.assertEqual(random.keys(), guided.keys())
        changes = [
            guided[k]["covered_lines"] - random[k]["covered_lines"] for k in guided
        ]
        self.assertEqual(sum(changes), 10093)
        self.assertEqual(sum(sorted(changes)[-4:]), 8432)

    def test_scheduling_counts(self):
        for mode, expected in zip(MODES[1:], [(9, 1054, 99, 154), (17, 590, 23, 52)]):
            with self.subTest(mode=mode):
                pulls = [a["pulls"] for a in read_summary(mode)["arms"]]
                self.assertEqual((len(pulls), sum(pulls), min(pulls), max(pulls)), expected)

    def test_rejected_changes(self):
        changes = [
            (("faults",), [], "raw details"),
            (("sqlsmith_log_tail",), "log", "raw details"),
            (("seed",), 0, "settings"),
            (("total_errors",), 99, "gap"),
            (("timeseries", 1, "elapsed_s"), 90, "checkpoint times"),
            (("timeseries", 2, "new_lines_in_epoch"), 0, "line increment"),
            (("timeseries", 3, "queries"), 0, "last checkpoint"),
            (("final_coverage", "distributed_branch_pct"), 0, "distributed_branch_pct"),
            (("final_coverage", "subsystems", "gdk", "covered_lines"), 0, "subsystem"),
        ]
        name = "guided_results.json"
        original = (RESULTS / name).read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for keys, value, reason in changes:
                with self.subTest(keys=keys):
                    data = json.loads(original)
                    target = data
                    for key in keys[:-1]:
                        target = target[key]
                    target[keys[-1]] = value
                    (directory / name).write_text(json.dumps(data), encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, reason):
                        read_summary("guided", directory)


if __name__ == "__main__":
    unittest.main()
