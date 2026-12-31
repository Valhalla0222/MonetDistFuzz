"""Multi-node local MonetDB cluster manager (Coord + Shard1 + Shard2) with clean POSIX SIGTERM .gcda flushing."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pymonetdb


def win_to_msys(p: Path) -> str:
    ap = Path(p).resolve()
    drive = ap.drive.rstrip(":").lower()
    rest = ap.as_posix().split(":", 1)[-1]
    return f"/{drive}{rest}"


@dataclass
class MonetNode:
    name: str
    port: int
    db_name: str
    db_dir: Path
    log_file: Path
    pid_file: Path
    proc: Optional[subprocess.Popen] = None
    _log_fh: Any = None
    crash_count: int = 0
    last_stderr_tail: str = ""

    def is_alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def read_log_tail(self, max_bytes: int = 16384) -> str:
        if not self.log_file.exists():
            return ""
        try:
            data = self.log_file.read_bytes()
            return data[-max_bytes:].decode("utf-8", errors="replace")
        except OSError:
            return ""


class MonetCluster:
    """Manages 1 or 3 local instrumented MonetDB mserver5 instances with Distributed Remote/Merge tables."""

    def __init__(
        self,
        install_dir: Path,
        work_dir: Path,
        msys_bash: str = r"C:\msys64\usr\bin\bash.exe",
        base_port: int = 50100,
        distributed: bool = True,
        threads_per_node: int = 2,
    ) -> None:
        self.install_dir = Path(install_dir).resolve()
        self.work_dir = Path(work_dir).resolve()
        self.msys_bash = msys_bash
        self.base_port = base_port
        self.distributed = distributed
        self.threads_per_node = threads_per_node

        self.mserver_posix = win_to_msys(self.install_dir / "bin" / "mserver5")
        self.lib_posix = win_to_msys(self.install_dir / "lib")
        self.bin_posix = win_to_msys(self.install_dir / "bin")
        self.nodes: Dict[str, MonetNode] = {}

        if distributed:
            specs = [
                ("shard1", base_port + 1, "shard1"),
                ("shard2", base_port + 2, "shard2"),
                ("coord", base_port, "coord"),
            ]
        else:
            specs = [("coord", base_port, "coord")]

        for name, port, dbname in specs:
            ndir = self.work_dir / f"node_{name}"
            self.nodes[name] = MonetNode(
                name=name,
                port=port,
                db_name=dbname,
                db_dir=ndir / dbname,
                log_file=self.work_dir / f"{name}.log",
                pid_file=self.work_dir / f"{name}.pid",
            )

    def _start_node(self, node: MonetNode, clean_db: bool = False) -> None:
        self.work_dir.mkdir(parents=True, exist_ok=True)
        if clean_db and node.db_dir.parent.exists():
            shutil.rmtree(node.db_dir.parent, ignore_errors=True)
        node.db_dir.parent.mkdir(parents=True, exist_ok=True)
        if node.pid_file.exists():
            try:
                node.pid_file.unlink()
            except OSError:
                pass

        db_posix = win_to_msys(node.db_dir)
        pid_posix = win_to_msys(node.pid_file)
        # Use exec so $$ recorded in pid_file is the exact Cygwin PID of mserver5.
        # Sending POSIX SIGTERM via /usr/bin/kill lets mserver5 exit cleanly & flush .gcda files!
        cmd_str = (
            f"export PATH={self.bin_posix}:{self.lib_posix}:/usr/bin:/bin; "
            f"echo $$ > '{pid_posix}'; "
            f"exec '{self.mserver_posix}' "
            f"--dbpath='{db_posix}' "
            f"--set mapi_port={node.port} "
            f"--set mapi_listenaddr=127.0.0.1 "
            f"--set mapi_autosense=false "
            f"--set gdk_nr_threads={self.threads_per_node} "
            f"--set sql_debug=0 "
            f"--in-memory=no"
        )
        # Note: omit --in-memory if unsupported by mserver5; use standard persistent dbpath
        cmd_str = (
            f"export PATH={self.bin_posix}:{self.lib_posix}:/usr/bin:/bin; "
            f"echo $$ > '{pid_posix}'; "
            f"exec '{self.mserver_posix}' "
            f"--dbpath='{db_posix}' "
            f"--set mapi_port={node.port} "
            f"--set mapi_listenaddr=127.0.0.1 "
            f"--set mapi_autosense=false "
            f"--set gdk_nr_threads={self.threads_per_node}"
        )
        node._log_fh = open(node.log_file, "ab")
        node.proc = subprocess.Popen(
            [self.msys_bash, "-c", cmd_str],
            stdout=node._log_fh,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
        )

    def _wait_ready(self, node: MonetNode, timeout_s: float = 25.0) -> None:
        deadline = time.time() + timeout_s
        last_err = ""
        while time.time() < deadline:
            if not node.is_alive():
                tail = node.read_log_tail(4000)
                raise RuntimeError(
                    f"mserver5 node '{node.name}' exited early (rc={node.proc.returncode if node.proc else '?'}):\n{tail}"
                )
            try:
                conn = pymonetdb.connect(
                    username="monetdb",
                    password="monetdb",
                    hostname="127.0.0.1",
                    port=node.port,
                    database=node.db_name,
                    autocommit=True,
                    connect_timeout=2,
                )
                cur = conn.cursor()
                cur.execute("SELECT 1")
                cur.fetchone()
                cur.close()
                conn.close()
                return
            except Exception as exc:
                last_err = str(exc)
                time.sleep(0.25)
        raise TimeoutError(f"MonetDB node '{node.name}' on port {node.port} not ready: {last_err}")

    def start(self, clean_db: bool = True) -> None:
        for name, node in self.nodes.items():
            self._start_node(node, clean_db=clean_db)
        for name, node in self.nodes.items():
            self._wait_ready(node)

    def stop_gracefully(self, timeout_s: float = 12.0) -> None:
        """Send POSIX SIGTERM via MSYS2 kill so mserver5 shuts down cleanly and flushes .gcda files."""
        pids: List[str] = []
        for node in self.nodes.values():
            if node.is_alive() and node.pid_file.exists():
                try:
                    pid = node.pid_file.read_text(encoding="utf-8").strip()
                    if pid.isdigit():
                        pids.append(pid)
                except OSError:
                    pass
        if pids:
            subprocess.run(
                [self.msys_bash, "-c", f"/usr/bin/kill -TERM {' '.join(pids)} 2>/dev/null || true"],
                capture_output=True,
                timeout=10,
            )

        deadline = time.time() + timeout_s
        for node in self.nodes.values():
            if node.proc is not None:
                rem = max(0.5, deadline - time.time())
                try:
                    node.proc.wait(timeout=rem)
                except subprocess.TimeoutExpired:
                    node.proc.kill()
                    try:
                        node.proc.wait(timeout=3.0)
                    except subprocess.TimeoutExpired:
                        pass
                node.proc = None
            if node._log_fh is not None:
                try:
                    node._log_fh.close()
                except OSError:
                    pass
                node._log_fh = None

    def restart_node(self, name: str, clean_db: bool = False) -> None:
        node = self.nodes[name]
        if node.is_alive() and node.pid_file.exists():
            pid = node.pid_file.read_text(encoding="utf-8").strip()
            if pid.isdigit():
                subprocess.run(
                    [self.msys_bash, "-c", f"/usr/bin/kill -TERM {pid} 2>/dev/null || true"],
                    capture_output=True,
                    timeout=5,
                )
        if node.proc is not None:
            try:
                node.proc.wait(timeout=4.0)
            except subprocess.TimeoutExpired:
                node.proc.kill()
            node.proc = None
        if node._log_fh is not None:
            try:
                node._log_fh.close()
            except OSError:
                pass
            node._log_fh = None
        self._start_node(node, clean_db=clean_db)
        self._wait_ready(node)

    def check_health(self) -> List[Tuple[str, int, str]]:
        """Return list of (node_name, exit_code, stderr_tail) for any crashed node."""
        crashed: List[Tuple[str, int, str]] = []
        for name, node in self.nodes.items():
            if node.proc is not None and node.proc.poll() is not None:
                rc = node.proc.returncode
                tail = node.read_log_tail(8192)
                node.crash_count += 1
                node.last_stderr_tail = tail
                crashed.append((name, rc, tail))
        return crashed

    def connect(self, node_name: str = "coord", autocommit: bool = True, timeout: float = 5.0):
        node = self.nodes[node_name]
        conn = pymonetdb.connect(
            username="monetdb",
            password="monetdb",
            hostname="127.0.0.1",
            port=node.port,
            database=node.db_name,
            autocommit=autocommit,
            connect_timeout=int(max(2, timeout)),
        )
        return conn

    def exec_statements(self, node_name: str, stmts: List[str], ignore_errors: bool = False) -> None:
        conn = self.connect(node_name, autocommit=True)
        cur = conn.cursor()
        try:
            for s in stmts:
                s = s.strip()
                if not s:
                    continue
                try:
                    cur.execute(s)
                except Exception:
                    if not ignore_errors:
                        raise
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    def init_benchmark_schema(self) -> None:
        """Initialize rich local tables + isomorphic distributed Remote/Merge tables across 3 nodes."""
        t1_cols = (
            "id INT, grp INT, val_i BIGINT, val_d DOUBLE, val_dec DECIMAL(12,3), "
            "txt VARCHAR(64), flag BOOLEAN, dt DATE, ts TIMESTAMP"
        )
        t2_cols = (
            "id INT, t1_id INT, grp INT, score DOUBLE, tag VARCHAR(32), "
            "big_n HUGEINT, active BOOLEAN"
        )
        part_cols = "id INT, grp INT, amount DECIMAL(10,2), label VARCHAR(32)"

        # Deterministic rich dataset covering NULLs, -0.0, negatives, duplicates, empty strings, boundaries
        t1_rows_s1 = [
            "(1, 1, 10, 1.5, 10.250, 'alpha', TRUE, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00')",
            "(2, 1, -20, -0.0, -5.125, 'beta', FALSE, DATE '2024-02-15', TIMESTAMP '2024-02-15 12:30:00')",
            "(3, 2, 0, 0.0, 0.000, '', TRUE, DATE '2024-03-10', TIMESTAMP '2024-03-10 23:59:59')",
            "(4, 2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
            "(5, 3, 2147483647, 1e10, 999999.999, 'gamma', TRUE, DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59')",
            "(6, 1, 10, 1.5, 10.250, 'alpha', TRUE, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00')",
            "(7, 3, -999999, -3.14159, -0.001, 'delta_1', FALSE, DATE '2025-06-01', TIMESTAMP '2025-06-01 08:00:00')",
            "(8, NULL, 42, 2.71828, 42.000, 'null_grp', NULL, DATE '2023-07-04', TIMESTAMP '2023-07-04 04:05:06')",
            "(9, 2, 100, 100.0, 100.500, 'ALPHA', FALSE, DATE '2024-11-11', TIMESTAMP '2024-11-11 11:11:11')",
            "(10, 1, -1, -1.0, -1.000, 'zeta', TRUE, DATE '2020-02-29', TIMESTAMP '2020-02-29 00:00:01')",
        ]
        t1_rows_s2 = [
            "(101, 4, 50, 5.5, 50.500, 'omega', TRUE, DATE '2024-05-01', TIMESTAMP '2024-05-01 10:00:00')",
            "(102, 4, -50, -0.0, -50.500, 'psi', FALSE, DATE '2024-05-02', TIMESTAMP '2024-05-02 10:00:00')",
            "(103, 5, 0, 1e-9, 0.001, 'chi', TRUE, DATE '2024-08-20', TIMESTAMP '2024-08-20 15:45:00')",
            "(104, 5, NULL, NULL, NULL, 'only_txt', NULL, NULL, NULL)",
            "(105, 6, 9999999999, 42.42, 12345.678, 'alpha', FALSE, DATE '2026-01-01', TIMESTAMP '2026-01-01 00:00:00')",
            "(106, 2, 10, 1.5, 10.250, 'cross_grp', TRUE, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00')",
            "(107, NULL, -42, NULL, 0.000, '', FALSE, DATE '2021-03-14', TIMESTAMP '2021-03-14 03:14:15')",
            "(108, 6, 777, 77.7, 77.770, 'eta', TRUE, DATE '2024-09-09', TIMESTAMP '2024-09-09 09:09:09')",
            "(109, 4, 1, 0.0, 1.000, 'beta', TRUE, DATE '2024-12-25', TIMESTAMP '2024-12-25 00:00:00')",
            "(110, 5, -2147483648, -1e10, -999999.999, 'theta', FALSE, DATE '2000-01-01', TIMESTAMP '2000-01-01 00:00:00')",
        ]

        t2_rows_s1 = [
            "(1, 1, 1, 9.5, 't_a', 1000000000000, TRUE)",
            "(2, 1, 2, 4.0, 't_b', -1000000000000, FALSE)",
            "(3, 2, 1, NULL, 't_a', 0, NULL)",
            "(4, 4, 3, -0.0, NULL, NULL, TRUE)",
            "(5, 5, 2, 100.25, '', 42, FALSE)",
            "(6, 101, 4, 55.5, 'cross_shard', 999, TRUE)",
            "(7, NULL, NULL, 1.0, 'orphan', -1, TRUE)",
            "(8, 9, 2, 0.0, 't_c', 7, FALSE)",
        ]
        t2_rows_s2 = [
            "(101, 101, 4, 88.8, 't_d', 5000000000000, TRUE)",
            "(102, 102, 5, -12.5, 't_a', -5000000000000, FALSE)",
            "(103, 1, 1, 3.3, 'cross_back', 123, TRUE)",
            "(104, 104, 5, NULL, NULL, NULL, NULL)",
            "(105, 105, 6, 0.0, 't_e', 0, FALSE)",
            "(106, 106, 2, 42.0, 't_b', 42, TRUE)",
            "(107, 110, 6, -0.0, '', -999, FALSE)",
            "(108, 3, 3, 7.7, 'cross_3', 88, TRUE)",
        ]

        part_r1_rows = [
            "(10, 1, 10.50, 'r1_a')",
            "(50, 2, -5.00, 'r1_b')",
            "(100, 3, NULL, NULL)",
            "(250, 1, 0.00, '')",
            "(499, 2, 499.99, 'edge_lo')",
        ]
        part_r2_rows = [
            "(501, 4, 501.01, 'edge_hi')",
            "(750, 5, -750.25, 'r2_a')",
            "(1000, 6, 1000.00, 'r2_b')",
            "(2500, 4, NULL, 'r2_null')",
            "(NULL, 5, 12.34, 'null_id')",
        ]
        part_v1_rows = [
            "(1, 1, 11.11, 'v1_1')",
            "(2, 2, 22.22, 'v1_2')",
            "(3, 3, NULL, 'v1_3')",
        ]
        part_v2_rows = [
            "(4, 4, 44.44, 'v2_4')",
            "(5, 5, -55.55, 'v2_5')",
            "(6, 6, 0.00, '')",
            "(7, NULL, 77.77, 'v2_null')",
        ]

        # Coordinator always has local_t1, local_t2, local_part_range, local_part_vals, local_extra
        coord_stmts = [
            f"CREATE TABLE IF NOT EXISTS local_t1 ({t1_cols})",
            f"CREATE TABLE IF NOT EXISTS local_t2 ({t2_cols})",
            f"CREATE TABLE IF NOT EXISTS local_part_range ({part_cols})",
            f"CREATE TABLE IF NOT EXISTS local_part_vals ({part_cols})",
            "CREATE TABLE IF NOT EXISTS local_extra (k INT PRIMARY KEY, js JSON, uid UUID, iv INTERVAL SECOND, raw BLOB)",
            "DELETE FROM local_t1",
            "DELETE FROM local_t2",
            "DELETE FROM local_part_range",
            "DELETE FROM local_part_vals",
            "DELETE FROM local_extra",
            f"INSERT INTO local_t1 VALUES {', '.join(t1_rows_s1 + t1_rows_s2)}",
            f"INSERT INTO local_t2 VALUES {', '.join(t2_rows_s1 + t2_rows_s2)}",
            f"INSERT INTO local_part_range VALUES {', '.join(part_r1_rows + part_r2_rows)}",
            f"INSERT INTO local_part_vals VALUES {', '.join(part_v1_rows + part_v2_rows)}",
            (
                "INSERT INTO local_extra VALUES "
                "(1, JSON '{\"a\":1,\"b\":[1,2,3]}', UUID '65950c76-a2f6-4543-660a-b849cf5f2453', INTERVAL '3600' SECOND, BLOB 'AABBCC'), "
                "(2, JSON '{\"a\":null,\"c\":\"hi\"}', UUID '11111111-2222-3333-4444-555555555555', INTERVAL '-60' SECOND, BLOB ''), "
                "(3, NULL, NULL, NULL, NULL)"
            ),
        ]
        self.exec_statements("coord", coord_stmts)

        if not self.distributed:
            return

        # Setup Shard 1
        s1_stmts = [
            f"CREATE TABLE IF NOT EXISTS rt_t1_s1 ({t1_cols})",
            f"CREATE TABLE IF NOT EXISTS rt_t2_s1 ({t2_cols})",
            f"CREATE TABLE IF NOT EXISTS rt_part_r1 ({part_cols})",
            f"CREATE TABLE IF NOT EXISTS rt_part_v1 ({part_cols})",
            "DELETE FROM rt_t1_s1",
            "DELETE FROM rt_t2_s1",
            "DELETE FROM rt_part_r1",
            "DELETE FROM rt_part_v1",
            f"INSERT INTO rt_t1_s1 VALUES {', '.join(t1_rows_s1)}",
            f"INSERT INTO rt_t2_s1 VALUES {', '.join(t2_rows_s1)}",
            f"INSERT INTO rt_part_r1 VALUES {', '.join(part_r1_rows)}",
            f"INSERT INTO rt_part_v1 VALUES {', '.join(part_v1_rows)}",
        ]
        self.exec_statements("shard1", s1_stmts)

        # Setup Shard 2
        s2_stmts = [
            f"CREATE TABLE IF NOT EXISTS rt_t1_s2 ({t1_cols})",
            f"CREATE TABLE IF NOT EXISTS rt_t2_s2 ({t2_cols})",
            f"CREATE TABLE IF NOT EXISTS rt_part_r2 ({part_cols})",
            f"CREATE TABLE IF NOT EXISTS rt_part_v2 ({part_cols})",
            "DELETE FROM rt_t1_s2",
            "DELETE FROM rt_t2_s2",
            "DELETE FROM rt_part_r2",
            "DELETE FROM rt_part_v2",
            f"INSERT INTO rt_t1_s2 VALUES {', '.join(t1_rows_s2)}",
            f"INSERT INTO rt_t2_s2 VALUES {', '.join(t2_rows_s2)}",
            f"INSERT INTO rt_part_r2 VALUES {', '.join(part_r2_rows)}",
            f"INSERT INTO rt_part_v2 VALUES {', '.join(part_v2_rows)}",
        ]
        self.exec_statements("shard2", s2_stmts)

        # Wire up Remote Tables & Merge Tables on Coordinator
        p1 = self.nodes["shard1"].port
        p2 = self.nodes["shard2"].port
        # Drop existing merge/remote tables cleanly before recreating (idempotent across restarts)
        drop_stmts = [
            "DROP TABLE IF EXISTS mt_t1",
            "DROP TABLE IF EXISTS mt_t2",
            "DROP TABLE IF EXISTS mt_part_range",
            "DROP TABLE IF EXISTS mt_part_vals",
            "DROP TABLE IF EXISTS rt_t1_s1",
            "DROP TABLE IF EXISTS rt_t1_s2",
            "DROP TABLE IF EXISTS rt_t2_s1",
            "DROP TABLE IF EXISTS rt_t2_s2",
            "DROP TABLE IF EXISTS rt_part_r1",
            "DROP TABLE IF EXISTS rt_part_r2",
            "DROP TABLE IF EXISTS rt_part_v1",
            "DROP TABLE IF EXISTS rt_part_v2",
        ]
        self.exec_statements("coord", drop_stmts, ignore_errors=True)

        dist_stmts = [
            f"CREATE REMOTE TABLE rt_t1_s1 ({t1_cols}) ON 'mapi:monetdb://127.0.0.1:{p1}/shard1' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_t1_s2 ({t1_cols}) ON 'mapi:monetdb://127.0.0.1:{p2}/shard2' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_t2_s1 ({t2_cols}) ON 'mapi:monetdb://127.0.0.1:{p1}/shard1' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_t2_s2 ({t2_cols}) ON 'mapi:monetdb://127.0.0.1:{p2}/shard2' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_part_r1 ({part_cols}) ON 'mapi:monetdb://127.0.0.1:{p1}/shard1' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_part_r2 ({part_cols}) ON 'mapi:monetdb://127.0.0.1:{p2}/shard2' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_part_v1 ({part_cols}) ON 'mapi:monetdb://127.0.0.1:{p1}/shard1' WITH USER 'monetdb' PASSWORD 'monetdb'",
            f"CREATE REMOTE TABLE rt_part_v2 ({part_cols}) ON 'mapi:monetdb://127.0.0.1:{p2}/shard2' WITH USER 'monetdb' PASSWORD 'monetdb'",
            # Standard Merge Tables over Remote Shards
            f"CREATE MERGE TABLE mt_t1 ({t1_cols})",
            "ALTER TABLE mt_t1 ADD TABLE rt_t1_s1",
            "ALTER TABLE mt_t1 ADD TABLE rt_t1_s2",
            f"CREATE MERGE TABLE mt_t2 ({t2_cols})",
            "ALTER TABLE mt_t2 ADD TABLE rt_t2_s1",
            "ALTER TABLE mt_t2 ADD TABLE rt_t2_s2",
            # Range-Partitioned Merge Table over Remote Shards
            f"CREATE MERGE TABLE mt_part_range ({part_cols}) PARTITION BY RANGE ON (id)",
            "ALTER TABLE mt_part_range ADD TABLE rt_part_r1 AS PARTITION FROM 0 TO 500",
            "ALTER TABLE mt_part_range ADD TABLE rt_part_r2 AS PARTITION FROM 501 TO 10000 WITH NULL VALUES",
            # Value-Partitioned Merge Table over Remote Shards
            f"CREATE MERGE TABLE mt_part_vals ({part_cols}) PARTITION BY VALUES ON (grp)",
            "ALTER TABLE mt_part_vals ADD TABLE rt_part_v1 AS PARTITION IN (1, 2, 3)",
            "ALTER TABLE mt_part_vals ADD TABLE rt_part_v2 AS PARTITION IN (4, 5, 6) WITH NULL VALUES",
        ]
        self.exec_statements("coord", dist_stmts)
