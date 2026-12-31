"""Main MonetDistFuzz execution engine: epoch-based coverage tracking, 3-oracle checking, UCB1 scheduling."""

from __future__ import annotations

import json
import random
import re
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import pymonetdb

from .cluster import MonetCluster
from .coverage import CoverageSnapshot, GcovCoverageCollector
from .generators import ABLATION_ARM_NAMES, ARM_NAMES, MonetSQLGenerator
from .oracles import (
    FaultRecord,
    extract_crash_signature,
    format_diff_preview,
    is_ignorable_nondeterministic_sql,
    rewrite_local_to_merge,
    rows_equal_multiset,
)
from .scheduler import SQLCorpus, UCB1Scheduler


def _safe_exec(
    conn,
    sql: str,
    fetch: bool = True,
    query_timeout_s: int = 3,
) -> Tuple[bool, Optional[List[Tuple]], str]:
    """Execute one SQL statement with client socket guard and structured error reporting."""
    cur = conn.cursor()
    try:
        cur.execute(sql)
        rows = cur.fetchall() if (fetch and cur.description is not None) else []
        return True, rows, ""
    except Exception as exc:
        return False, None, str(exc)
    finally:
        try:
            cur.close()
        except Exception:
            pass


def _is_internal_compiler_error(err_msg: str) -> bool:
    """Detect internal MonetDB MAL/GDK compiler errors (e.g. TypeException in generated MAL)."""
    return any(
        tok in err_msg
        for tok in (
            "TypeException:",
            "SyntaxException:",
            "MALException:remote.",
            "MALException:mergetable.",
            "GDKerror:",
            "INTERNAL ERROR",
        )
    )


def _is_connection_broken(err_msg: str) -> bool:
    low = err_msg.lower()
    return any(
        tok in low
        for tok in (
            "connection reset",
            "broken pipe",
            "connection aborted",
            "eof",
            "forcibly closed",
            "connection refused",
            "socket",
            "not connected",
            "protocol error",
            "unexpected end of",
        )
    )


class MonetFuzzEngine:
    """Runs controlled MonetDB fuzzing campaigns with periodic gcov checkpoints and multi-oracle verification."""

    def __init__(
        self,
        install_dir: Path,
        build_dir: Path,
        src_dir: Path,
        work_dir: Path,
        results_dir: Path,
        mode: str = "guided",  # "guided" | "ablation_random"
        duration_s: int = 120,
        epoch_s: int = 30,
        seed: int = 2026,
        base_port: int = 50100,
    ) -> None:
        self.install_dir = Path(install_dir).resolve()
        self.build_dir = Path(build_dir).resolve()
        self.src_dir = Path(src_dir).resolve()
        self.work_dir = Path(work_dir).resolve()
        self.results_dir = Path(results_dir).resolve()
        self.mode = mode
        self.duration_s = duration_s
        self.epoch_s = epoch_s
        self.seed = seed
        self.base_port = base_port

        self.results_dir.mkdir(parents=True, exist_ok=True)
        self.collector = GcovCoverageCollector(build_dir=self.build_dir, src_dir=self.src_dir)
        self.cluster = MonetCluster(
            install_dir=self.install_dir,
            work_dir=self.work_dir,
            base_port=self.base_port,
            distributed=True,
            threads_per_node=2,
        )

        # In ablation_random: same 3-node distributed cluster, uniform random selection over core SQL arms,
        # without UCB1 feedback, corpus mutation, optimizer/TLP oracles, or deep catalog/storage exploration.
        if mode == "ablation_random":
            self.active_arms = list(ABLATION_ARM_NAMES)
        else:
            self.active_arms = list(ARM_NAMES)

        self.scheduler = UCB1Scheduler(self.active_arms, exploration_c=1.45, seed=seed)
        self.corpus = SQLCorpus(seed=seed + 17)
        self.gen = MonetSQLGenerator(seed=seed + 99)
        self.rng = random.Random(seed + 7)

        self.faults: List[FaultRecord] = []
        self.seen_fault_sigs: Set[str] = set()
        self.timeseries: List[Dict[str, Any]] = []
        self.total_queries = 0
        self.total_success = 0
        self.total_errors = 0
        self.total_crashes = 0
        self.plan_signatures = 0

        self._conn = None
        self._last_sql = ""
        self._last_arm = ""

    def _ensure_conn(self):
        if self._conn is not None:
            return self._conn
        self._conn = self.cluster.connect("coord", autocommit=True, timeout=5.0)
        try:
            if hasattr(self._conn, "mapi") and hasattr(self._conn.mapi, "sock") and self._conn.mapi.sock:
                self._conn.mapi.sock.settimeout(6.0)
        except Exception:
            pass
        _safe_exec(self._conn, "CALL sys.setquerytimeout(3)", fetch=False)
        return self._conn

    def _close_conn(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def _record_fault(
        self,
        oracle: str,
        arm: str,
        sql: str,
        summary: str,
        signature: str,
        details: Dict[str, Any],
        t_rel: float,
    ) -> bool:
        if signature in self.seen_fault_sigs:
            return False
        self.seen_fault_sigs.add(signature)
        fid = f"F{len(self.faults) + 1:03d}"
        rec = FaultRecord(
            fault_id=fid,
            oracle=oracle,
            arm=arm,
            sql=sql,
            summary=summary,
            signature=signature,
            details=details,
            timestamp=t_rel,
        )
        self.faults.append(rec)
        print(f"  [!] NEW FAULT {fid} [{oracle}] ({arm}): {summary}", flush=True)
        return True

    def _check_and_recover_crashes(self, arm: str, sql: str, t_rel: float) -> int:
        crashed = self.cluster.check_health()
        if not crashed:
            return 0
        self._close_conn()
        new_faults = 0
        for node_name, rc, tail in crashed:
            self.total_crashes += 1
            sig, summary = extract_crash_signature(tail, fallback=f"{node_name}_rc{rc}")
            oracle = "assertion" if sig.startswith("ASSERT:") else "crash"
            if self._record_fault(
                oracle=oracle,
                arm=arm,
                sql=sql,
                summary=f"[{node_name} rc={rc}] {summary}",
                signature=sig,
                details={"node": node_name, "returncode": rc, "stderr_tail": tail[-2500:]},
                t_rel=t_rel,
            ):
                new_faults += 1
            # Restart crashed node & re-init distributed schema if needed
            try:
                self.cluster.restart_node(node_name, clean_db=False)
            except Exception:
                self.cluster.restart_node(node_name, clean_db=True)
        try:
            self.cluster.init_benchmark_schema()
        except Exception:
            pass
        return new_faults

    def _probe_plan_novelty(self, conn, sql: str, arm: str) -> Tuple[bool, int]:
        if self.mode != "guided":
            return False, 0
        up = sql.strip().upper()
        if not (up.startswith("SELECT") or up.startswith("WITH") or up.startswith("(")):
            return False, 0
        ok, rows, _ = _safe_exec(conn, f"EXPLAIN PHYSICAL {sql}", fetch=True, query_timeout_s=2)
        if not ok or not rows:
            return False, 0
        plan_lines = [str(r[0]) for r in rows if r]
        is_new, _ = self.corpus.register_plan(sql, arm, plan_lines)
        if is_new:
            self.plan_signatures += 1
            return True, 1
        return False, 0

    def _run_one_iteration(self, arm: str, t_rel: float) -> Tuple[float, int, int, bool]:
        """Run one fuzz iteration. Returns (reward, plan_novel, new_faults, succeeded)."""
        conn = self._ensure_conn()
        reward = 0.0
        plan_novel = 0
        new_faults = 0
        succeeded = False

        if arm == "corpus_mutator":
            mut_sql = self.corpus.mutate_seed()
            if not mut_sql:
                item = self.gen.generate("dist_merge_join")
            else:
                item = {"mode": "dist_diff", "sql": mut_sql, "ordered": False}
        else:
            item = self.gen.generate(arm)

        mode = item["mode"]
        sql = item.get("sql", "")
        self._last_sql = sql
        self._last_arm = arm

        # 1) Distributed Local vs Merge+Remote Differential Oracle
        if mode == "dist_diff":
            sql_local = sql
            sql_dist = rewrite_local_to_merge(sql_local)
            # Sample PLAN novelty occasionally on distributed SQL to feed corpus
            if self.mode == "guided" and self.rng.random() < 0.35:
                _, pn = self._probe_plan_novelty(conn, sql_dist, arm)
                plan_novel += pn

            self.total_queries += 1
            ok_l, rows_l, err_l = _safe_exec(conn, sql_local, fetch=True, query_timeout_s=3)
            if not ok_l and _is_connection_broken(err_l):
                new_faults += self._check_and_recover_crashes(arm, sql_local, t_rel)
                return 3.0 if new_faults else 0.0, plan_novel, new_faults, False

            self.total_queries += 1
            ok_d, rows_d, err_d = _safe_exec(conn, sql_dist, fetch=True, query_timeout_s=4)
            if not ok_d and _is_connection_broken(err_d):
                new_faults += self._check_and_recover_crashes(arm, sql_dist, t_rel)
                return 3.0 if new_faults else 0.0, plan_novel, new_faults, False

            crashed_now = self._check_and_recover_crashes(arm, sql_dist, t_rel)
            if crashed_now:
                return 4.0, plan_novel, crashed_now, False

            if ok_l and ok_d:
                succeeded = True
                self.total_success += 2
                reward += 0.35 + (0.85 * plan_novel)
                if not is_ignorable_nondeterministic_sql(sql_local):
                    ordered = bool(item.get("ordered", False))
                    if not rows_equal_multiset(rows_l or [], rows_d or [], ordered=ordered):
                        # Re-verify immediately once to eliminate transient noise
                        ok_l2, rows_l2, _ = _safe_exec(conn, sql_local, fetch=True, query_timeout_s=3)
                        ok_d2, rows_d2, _ = _safe_exec(conn, sql_dist, fetch=True, query_timeout_s=4)
                        if ok_l2 and ok_d2 and not rows_equal_multiset(rows_l2 or [], rows_d2 or [], ordered=ordered):
                            sig = f"DIST_DIFF:{arm}:{hash(sql_local) & 0xFFFFF:x}"
                            if self._record_fault(
                                oracle="distributed_diff",
                                arm=arm,
                                sql=sql_dist,
                                summary=f"Result mismatch between local table and distributed Merge+Remote table ({len(rows_l2 or [])} vs {len(rows_d2 or [])} rows)",
                                signature=sig,
                                details={
                                    "sql_local": sql_local,
                                    "sql_dist": sql_dist,
                                    "diff": format_diff_preview(rows_l2 or [], rows_d2 or []),
                                },
                                t_rel=t_rel,
                            ):
                                new_faults += 1
                                reward += 3.0
            elif ok_l and not ok_d:
                self.total_success += 1
                self.total_errors += 1
                # Local succeeded, distributed remote/merge errored! Check if interesting (skip timeout)
                if "timeout" not in err_d.lower():
                    norm_err = re.sub(r"['\"].*?['\"]", "'X'", err_d)[:100]
                    sig = f"DIST_ERR:{norm_err}"
                    if self._record_fault(
                        oracle="distributed_error",
                        arm=arm,
                        sql=sql_dist,
                        summary=f"Query succeeds locally but fails on distributed Merge+Remote table: {err_d[:140]}",
                        signature=sig,
                        details={"sql_local": sql_local, "sql_dist": sql_dist, "error_dist": err_d},
                        t_rel=t_rel,
                    ):
                        new_faults += 1
                        reward += 2.5
            else:
                self.total_errors += 2

        # 2) TLP (Ternary Logic Partitioning) Oracle
        elif mode == "tlp":
            q_all = item["sql"]
            q_part = item["sql_part"]
            if self.mode == "guided" and self.rng.random() < 0.3:
                _, pn = self._probe_plan_novelty(conn, q_part, arm)
                plan_novel += pn

            self.total_queries += 2
            ok1, r1, e1 = _safe_exec(conn, q_all, fetch=True, query_timeout_s=3)
            ok2, r2, e2 = _safe_exec(conn, q_part, fetch=True, query_timeout_s=4)
            if (not ok1 and _is_connection_broken(e1)) or (not ok2 and _is_connection_broken(e2)):
                new_faults += self._check_and_recover_crashes(arm, q_part, t_rel)
                return 3.5 if new_faults else 0.0, plan_novel, new_faults, False

            crashed_now = self._check_and_recover_crashes(arm, q_part, t_rel)
            if crashed_now:
                return 4.0, plan_novel, crashed_now, False

            if ok1 and ok2:
                succeeded = True
                self.total_success += 2
                reward += 0.35 + (0.8 * plan_novel)
                if not rows_equal_multiset(r1 or [], r2 or [], ordered=False):
                    # Re-verify
                    ok1b, r1b, _ = _safe_exec(conn, q_all, fetch=True, query_timeout_s=3)
                    ok2b, r2b, _ = _safe_exec(conn, q_part, fetch=True, query_timeout_s=4)
                    if ok1b and ok2b and not rows_equal_multiset(r1b or [], r2b or [], ordered=False):
                        sig = f"TLP_DIFF:{item.get('pred', '')[:50]}"
                        if self._record_fault(
                            oracle="tlp",
                            arm=arm,
                            sql=q_part,
                            summary=f"TLP logic violation: full={len(r1b or [])} rows vs partitioned={len(r2b or [])} rows",
                            signature=sig,
                            details={
                                "sql_all": q_all,
                                "sql_part": q_part,
                                "predicate": item.get("pred", ""),
                                "diff": format_diff_preview(r1b or [], r2b or []),
                            },
                            t_rel=t_rel,
                        ):
                            new_faults += 1
                            reward += 3.5
            else:
                self.total_errors += 1

        # 3) Optimizer Pipeline Differential Oracle
        elif mode == "opt_diff":
            alt_pipe = item["alt_pipe"]
            self.total_queries += 2
            _safe_exec(conn, "SET optimizer = 'default_pipe'", fetch=False)
            ok1, r1, e1 = _safe_exec(conn, sql, fetch=True, query_timeout_s=3)
            _safe_exec(conn, f"SET optimizer = '{alt_pipe}'", fetch=False)
            ok2, r2, e2 = _safe_exec(conn, sql, fetch=True, query_timeout_s=4)
            _safe_exec(conn, "SET optimizer = 'default_pipe'", fetch=False)

            crashed_now = self._check_and_recover_crashes(arm, f"SET optimizer='{alt_pipe}'; {sql}", t_rel)
            if crashed_now:
                return 4.0, plan_novel, crashed_now, False

            if ok1 and ok2:
                succeeded = True
                self.total_success += 2
                reward += 0.35
                if not is_ignorable_nondeterministic_sql(sql):
                    ordered = bool(item.get("ordered", False))
                    if not rows_equal_multiset(r1 or [], r2 or [], ordered=ordered):
                        sig = f"OPT_DIFF:{alt_pipe}:{hash(sql) & 0xFFFFF:x}"
                        if self._record_fault(
                            oracle="optimizer_diff",
                            arm=arm,
                            sql=sql,
                            summary=f"Result mismatch between default_pipe and {alt_pipe} ({len(r1 or [])} vs {len(r2 or [])} rows)",
                            signature=sig,
                            details={
                                "alt_pipe": alt_pipe,
                                "diff": format_diff_preview(r1 or [], r2 or []),
                            },
                            t_rel=t_rel,
                        ):
                            new_faults += 1
                            reward += 3.5
            else:
                self.total_errors += 1

        # 4) PREPARE / EXECUTE
        elif mode == "prepare_exec":
            self.total_queries += 2
            ok1, _, e1 = _safe_exec(conn, item["prep"], fetch=False, query_timeout_s=3)
            if ok1:
                # Query last prepared id from sys.prepared_statements
                ok_id, id_rows, _ = _safe_exec(conn, "SELECT MAX(statementid) FROM sys.prepared_statements", fetch=True)
                if ok_id and id_rows and id_rows[0][0] is not None:
                    pid = id_rows[0][0]
                    exec_sql = item["exec_tpl"].format(id=pid)
                    ok2, _, e2 = _safe_exec(conn, exec_sql, fetch=True, query_timeout_s=3)
                    _safe_exec(conn, f"DEALLOCATE {pid}", fetch=False)
                    if ok2:
                        succeeded = True
                        self.total_success += 2
                        reward += 0.45
                else:
                    self.total_success += 1
                    succeeded = True
                    reward += 0.25
            else:
                self.total_errors += 1
            crashed_now = self._check_and_recover_crashes(arm, item["prep"], t_rel)
            if crashed_now:
                return 4.0, plan_novel, crashed_now, False

        # 5) Multi-statement DML / DDL / Transaction batches
        elif mode == "batch_stmts":
            stmts = item["stmts"]
            ok_cnt = 0
            for s in stmts:
                self.total_queries += 1
                ok, _, err = _safe_exec(conn, s, fetch=s.strip().upper().startswith("SELECT"), query_timeout_s=3)
                if ok:
                    ok_cnt += 1
                    self.total_success += 1
                else:
                    self.total_errors += 1
                    if _is_connection_broken(err):
                        new_faults += self._check_and_recover_crashes(arm, s, t_rel)
                        break
            crashed_now = self._check_and_recover_crashes(arm, sql, t_rel)
            new_faults += crashed_now
            if ok_cnt > 0:
                succeeded = True
                reward += min(0.6, 0.1 * ok_cnt)
            if new_faults:
                reward += 3.5

        # 6) Single rich SQL execution
        else:
            if self.mode == "guided" and self.rng.random() < 0.35:
                _, pn = self._probe_plan_novelty(conn, sql, arm)
                plan_novel += pn
            self.total_queries += 1
            ok, _, err = _safe_exec(conn, sql, fetch=True, query_timeout_s=3)
            if ok:
                succeeded = True
                self.total_success += 1
                reward += 0.35 + (0.8 * plan_novel)
            else:
                self.total_errors += 1
                if _is_connection_broken(err):
                    new_faults += self._check_and_recover_crashes(arm, sql, t_rel)
                elif _is_internal_compiler_error(err):
                    sig = f"INTERNAL:{arm}:{re.sub(r'X_\\d+', 'X_N', err)[:90]}"
                    if self._record_fault(
                        oracle="internal_error",
                        arm=arm,
                        sql=sql,
                        summary=f"Internal MonetDB MAL/GDK error: {err[:160]}",
                        signature=sig,
                        details={"error": err},
                        t_rel=t_rel,
                    ):
                        new_faults += 1
                        reward += 2.5
            crashed_now = self._check_and_recover_crashes(arm, sql, t_rel)
            new_faults += crashed_now
            if new_faults:
                reward += 3.5

        return reward, plan_novel, new_faults, succeeded

    def run(self) -> Dict[str, Any]:
        """Run full fuzzing experiment across epochs, collecting true gcov coverage curves."""
        print(f"[*] Starting MonetFuzzEngine mode={self.mode}, duration={self.duration_s}s, epoch={self.epoch_s}s", flush=True)
        removed = self.collector.reset_gcda()
        print(f"[*] Reset {removed} old .gcda files for clean measurement.", flush=True)

        self.cluster.start(clean_db=True)
        self.cluster.init_benchmark_schema()

        prev_cov_lines = 0
        elapsed_fuzz_s = 0.0
        n_epochs = max(1, (self.duration_s + self.epoch_s - 1) // self.epoch_s)

        for ep in range(1, n_epochs + 1):
            ep_budget = min(self.epoch_s, self.duration_s - int(elapsed_fuzz_s))
            if ep_budget <= 0:
                break

            ep_start = time.time()
            ep_arm_pulls: Dict[str, int] = {}
            while (time.time() - ep_start) < ep_budget:
                t_rel = elapsed_fuzz_s + (time.time() - ep_start)
                arm = self.scheduler.select_arm(random_mode=(self.mode == "ablation_random"))
                ep_arm_pulls[arm] = ep_arm_pulls.get(arm, 0) + 1
                try:
                    rew, pn, nf, ok = self._run_one_iteration(arm, t_rel)
                    self.scheduler.update(arm, rew, plan_novel=pn, faults=nf, succeeded=ok)
                except Exception as exc:
                    self._close_conn()
                    self._check_and_recover_crashes(arm, self._last_sql, t_rel)
                    self.scheduler.update(arm, 0.0, succeeded=False)

            elapsed_fuzz_s += ep_budget

            # Gracefully stop all 3 nodes so GCC --coverage flushes cumulative .gcda counters!
            self._close_conn()
            self.cluster.stop_gracefully()
            snap, _ = self.collector.collect()
            new_lines = max(0, snap.covered_lines - prev_cov_lines)
            prev_cov_lines = snap.covered_lines

            if self.mode == "guided":
                self.scheduler.apply_epoch_gcov_bonus(ep_arm_pulls, new_lines)

            point = {
                "epoch": ep,
                "elapsed_s": int(round(elapsed_fuzz_s)),
                "queries": self.total_queries,
                "success": self.total_success,
                "errors": self.total_errors,
                "crashes": self.total_crashes,
                "unique_faults": len(self.faults),
                "plan_signatures": self.plan_signatures,
                "corpus_size": len(self.corpus.seeds),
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
            self.timeseries.append(point)
            print(
                f"  [Epoch {ep}/{n_epochs} | t={point['elapsed_s']}s] "
                f"queries={self.total_queries} | line={snap.line_pct:.2f}% (+{new_lines}) | "
                f"branch={snap.branch_pct:.2f}% | dist_line={snap.distributed_line_pct:.2f}% | "
                f"plans={self.plan_signatures} | faults={len(self.faults)}",
                flush=True,
            )

            # Restart nodes (preserving DB!) if more epochs remain
            if ep < n_epochs:
                self.cluster.start(clean_db=False)
                self.cluster.init_benchmark_schema()

        final_result = {
            "mode": self.mode,
            "duration_s": self.duration_s,
            "epoch_s": self.epoch_s,
            "seed": self.seed,
            "total_queries": self.total_queries,
            "total_success": self.total_success,
            "total_errors": self.total_errors,
            "total_crashes": self.total_crashes,
            "unique_faults_count": len(self.faults),
            "plan_signatures": self.plan_signatures,
            "corpus_size": len(self.corpus.seeds),
            "final_coverage": snap.to_dict(),
            "timeseries": self.timeseries,
            "arms": self.scheduler.summary(),
            "faults": [f.to_dict() for f in self.faults],
        }

        out_path = self.results_dir / f"{self.mode}_results.json"
        out_path.write_text(json.dumps(final_result, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"[+] Saved {self.mode} results to {out_path}", flush=True)
        return final_result
