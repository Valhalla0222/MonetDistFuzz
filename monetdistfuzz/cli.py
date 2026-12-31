"""Command-line entrypoint for MonetDistFuzz experiments, bug hunting, and visualization."""

from __future__ import annotations

import argparse
from pathlib import Path

from .baseline_sqlsmith import SQLsmithBaselineRunner
from .engine import MonetFuzzEngine


ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="monetdistfuzz",
        description="Coverage-Guided Distributed & Feature-Interaction Fuzzer for MonetDB",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    for name in ("baseline", "ablation", "guided", "all"):
        p = sub.add_parser(name, help=f"Run {name} experiment")
        p.add_argument("--duration", type=int, default=120, help="Total fuzzing duration in seconds (default: 120)")
        p.add_argument("--epoch", type=int, default=30, help="Coverage checkpoint epoch in seconds (default: 30)")
        p.add_argument("--seed", type=int, default=2026, help="Random seed (default: 2026)")

    args = parser.parse_args()

    install_dir = ROOT / "install_monetdb"
    build_dir = ROOT / "build_monetdb"
    src_dir = ROOT / "third_party" / "MonetDB"
    sqlsmith_bin = ROOT / "bin" / "sqlsmith.exe"
    results_dir = ROOT / "results"
    work_root = ROOT / "work"

    if args.cmd in ("baseline", "all"):
        runner = SQLsmithBaselineRunner(
            install_dir=install_dir,
            build_dir=build_dir,
            src_dir=src_dir,
            sqlsmith_bin=sqlsmith_bin,
            work_dir=work_root / "baseline",
            results_dir=results_dir,
            duration_s=args.duration,
            epoch_s=args.epoch,
            seed=args.seed,
            port=50150,
        )
        runner.run()

    if args.cmd in ("ablation", "all"):
        eng = MonetFuzzEngine(
            install_dir=install_dir,
            build_dir=build_dir,
            src_dir=src_dir,
            work_dir=work_root / "ablation",
            results_dir=results_dir,
            mode="ablation_random",
            duration_s=args.duration,
            epoch_s=args.epoch,
            seed=args.seed,
            base_port=50120,
        )
        eng.run()

    if args.cmd in ("guided", "all"):
        eng = MonetFuzzEngine(
            install_dir=install_dir,
            build_dir=build_dir,
            src_dir=src_dir,
            work_dir=work_root / "guided",
            results_dir=results_dir,
            mode="guided",
            duration_s=args.duration,
            epoch_s=args.epoch,
            seed=args.seed,
            base_port=50100,
        )
        eng.run()


if __name__ == "__main__":
    main()
