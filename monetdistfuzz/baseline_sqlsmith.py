"""Baseline Standard SQLsmith runner against single-node instrumented MonetDB."""

from __future__ import annotations

import json
import re
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Set

from .cluster import MonetCluster, win_to_msys
from .coverage import GcovCoverageCollector
from .oracles import FaultRecord, extract_crash_signature


class SQLsmithBaselineRunner:
    """Runs standard upstream SQLsmith (--monetdb=...) in controlled epochs with unified gcov measurement."""

    def __init__(
        self,
        install_dir: Path,
        build_dir: Path,
        src_dir: Path,
        sqlsmith_bin: Path,
        work_dir: Path,
        results_dir: Path,
        duration_s: int = 120,
        epoch_s: int = 30,
        seed: int = 2026,
        port: int = 50150,
        msys_bash: str = r"C:\msys64\usr\bin\bash.exe",
    ) -> None:
        self.install_dir = Path(install_dir).resolve()
        self.build_dir = Path(build_dir).resolve()
        self.src_dir = Path(src_dir).resolve()
        self.sqlsmith_bin = Path(sqlsmith_bin).resolve()
        self.work_dir = Path(work_dir).resolve()
        self.results_dir = Path(results_dir).resolve()
        self.duration_s = duration_s
        self.epoch_s = epoch_s
        self.seed = seed
        self.port = port
        self.msys_bash = msys_bash

        self.results_dir.mkdir(parents=True, exist_ok=True)
        self.collector = GcovCoverageCollector(build_dir=self.build_dir, src_dir=self.src_dir)
        self.cluster = MonetCluster(
            install_dir=self.install_dir,
            work_dir=self.work_dir,
            base_port=self.port,
            distributed=False,
            threads_per_node=2,
        )

    def run(self) -> Dict[str, Any]:
        print(f"[*] Starting Baseline Standard SQLsmith: duration={self.duration_s}s, epoch={self.epoch_s}s", flush=True)
        removed = self.collector.reset_gcda()
        print(f"[*] Reset {removed} old .gcda files.", flush=True)

        self.cluster.start(clean_db=True)
        self.cluster.init_benchmark_schema()

        sqlsmith_posix = win_to_msys(self.sqlsmith_bin)
        bin_posix = win_to_msys(self.install_dir / "bin")
        lib_posix = win_to_msys(self.install_dir / "lib")

        total_queries = 0
        total_errors = 0
        total_crashes = 0
        faults: List[FaultRecord] = []
        seen_sigs: Set[str] = set()
        timeseries: List[Dict[str, Any]] = []
        prev_cov_lines = 0
        elapsed_s = 0
        n_epochs = max(1, (self.duration_s + self.epoch_s - 1) // self.epoch_s)
        sqlsmith_log_tail = ""

        for ep in range(1, n_epochs + 1):
            ep_budget = min(self.epoch_s, self.duration_s - elapsed_s)
            if ep_budget <= 0:
                break

            ep_seed = self.seed + ep * 101
            log_file = self.work_dir / f"sqlsmith_ep{ep}.log"
            pid_file = self.work_dir / f"sqlsmith_ep{ep}.pid"
            log_posix = win_to_msys(log_file)
            pid_posix = win_to_msys(pid_file)
            uri = f"mapi:monetdb://127.0.0.1:{self.port}/coord"

            # Run sqlsmith in this epoch, interrupting via SIGINT at ep_budget so cerr_logger dumps final report!
            cmd = (
                f"export PATH={bin_posix}:{lib_posix}:/usr/bin:/bin; "
                f"echo $$ > '{pid_posix}'; "
                f"exec '{sqlsmith_posix}' --monetdb='{uri}' --seed={ep_seed} --verbose --exclude-catalog"
            )
            with open(log_file, "wb") as lf:
                proc = subprocess.Popen(
                    [self.msys_bash, "-c", cmd],
                    stdout=lf,
                    stderr=subprocess.STDOUT,
                    stdin=subprocess.DEVNULL,
                )
                ep_start = time.time()
                while (time.time() - ep_start) < ep_budget:
                    if proc.poll() is not None:
                        break
                    # Check if mserver5 crashed mid-epoch
                    crashed = self.cluster.check_health()
                    if crashed:
                        for node_name, rc, tail in crashed:
                            total_crashes += 1
                            sig, summary = extract_crash_signature(tail, fallback=f"sqlsmith_{node_name}_rc{rc}")
                            if sig not in seen_sigs:
                                seen_sigs.add(sig)
                                faults.append(
                                    FaultRecord(
                                        fault_id=f"B{len(faults) + 1:03d}",
                                        oracle="assertion" if sig.startswith("ASSERT:") else "crash",
                                        arm="sqlsmith",
                                        sql="(SQLsmith generated query — see sqlsmith log)",
                                        summary=f"[{node_name} rc={rc}] {summary}",
                                        signature=sig,
                                        details={"node": node_name, "returncode": rc, "stderr_tail": tail[-2000:]},
                                        timestamp=elapsed_s + (time.time() - ep_start),
                                    )
                                )
                            try:
                                self.cluster.restart_node(node_name, clean_db=False)
                            except Exception:
                                self.cluster.restart_node(node_name, clean_db=True)
                                self.cluster.init_benchmark_schema()
                    time.sleep(0.5)

                # Send SIGINT to sqlsmith so cerr_log_handler prints final query stats
                if proc.poll() is None and pid_file.exists():
                    spid = pid_file.read_text(encoding="utf-8").strip()
                    if spid.isdigit():
                        subprocess.run(
                            [self.msys_bash, "-c", f"/usr/bin/kill -INT {spid} 2>/dev/null || true"],
                            capture_output=True,
                            timeout=5,
                        )
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3.0)

            txt = log_file.read_text(encoding="utf-8", errors="replace") if log_file.exists() else ""
            sqlsmith_log_tail = txt[-1500:]
            # Parse last "queries: N" from SQLsmith cerr_logger
            q_matches = re.findall(r"queries:\s*(\d+)", txt)
            after_load = txt.split("Loading aggregates parameters... done.")[-1] if "Loading aggregates parameters... done." in txt else ""
            if q_matches:
                ep_q = int(q_matches[-1])
            else:
                ep_q = sum(after_load.count(ch) for ch in (".", "e", "S", "t", "C"))
            err_rate_m = re.findall(r"error rate:\s*([0-9.]+)", txt)
            ep_err = int(round(ep_q * float(err_rate_m[-1]))) if (err_rate_m and ep_q > 0) else (after_load.count("e") + after_load.count("S") + after_load.count("t") + after_load.count("C"))
            total_queries += ep_q
            total_errors += ep_err
            elapsed_s += ep_budget

            # Gracefully stop mserver5 to flush .gcda and collect coverage
            self.cluster.stop_gracefully()
            snap, _ = self.collector.collect()
            new_lines = max(0, snap.covered_lines - prev_cov_lines)
            prev_cov_lines = snap.covered_lines

            point = {
                "epoch": ep,
                "elapsed_s": elapsed_s,
                "queries": total_queries,
                "errors": total_errors,
                "crashes": total_crashes,
                "unique_faults": len(faults),
                "line_pct": round(snap.line_pct, 4),
                "covered_lines": snap.covered_lines,
                "total_lines": snap.total_lines,
                "branch_pct": round(snap.branch_pct, 4),
                "covered_branches": snap.covered_branches,
                "total_branches": snap.total_branches,
                "func_pct": round(snap.func_pct, 4),
                "distributed_line_pct": round(snap.distributed_line_pct, 4),
                "distributed_branch_pct": round(snap.distributed_branch_pct, 4),
                "new_lines_in_epoch": new_lines,
            }
            timeseries.append(point)
            print(
                f"  [Baseline SQLsmith Ep {ep}/{n_epochs} | t={elapsed_s}s] "
                f"queries={total_queries} | line={snap.line_pct:.2f}% (+{new_lines}) | "
                f"branch={snap.branch_pct:.2f}% | dist_line={snap.distributed_line_pct:.2f}% | faults={len(faults)}",
                flush=True,
            )

            if ep < n_epochs:
                self.cluster.start(clean_db=False)

        result = {
            "mode": "baseline_sqlsmith",
            "duration_s": self.duration_s,
            "epoch_s": self.epoch_s,
            "seed": self.seed,
            "total_queries": total_queries,
            "total_success": max(0, total_queries - total_errors),
            "total_errors": total_errors,
            "total_crashes": total_crashes,
            "unique_faults_count": len(faults),
            "final_coverage": snap.to_dict(),
            "timeseries": timeseries,
            "faults": [f.to_dict() for f in faults],
            "sqlsmith_log_tail": sqlsmith_log_tail,
        }
        out_path = self.results_dir / "baseline_sqlsmith_results.json"
        out_path.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"[+] Saved baseline SQLsmith results to {out_path}", flush=True)
        return result
