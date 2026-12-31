"""Source-level line & branch coverage collection for MonetDB via GCC gcov (--json-format)."""

from __future__ import annotations

import concurrent.futures
import gzip
import json
import os
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Set, Tuple


SUBSYSTEM_PREFIXES = (
    ("sql/server", "sql/server/"),
    ("sql/backends/monet5", "sql/backends/monet5/"),
    ("sql/storage", "sql/storage/"),
    ("sql/common", "sql/common/"),
    ("monetdb5/optimizer", "monetdb5/optimizer/"),
    ("monetdb5/mal", "monetdb5/mal/"),
    ("monetdb5/modules", "monetdb5/modules/"),
    ("gdk", "gdk/"),
    ("common", "common/"),
    ("clients", "clients/"),
    ("tools", "tools/"),
)

# Distributed & relational algebra / optimizer focus subsystems
DISTRIBUTED_FILE_KEYWORDS = (
    "remote",
    "mergetable",
    "merge",
    "partition",
    "mitosis",
    "matpack",
    "rel_distribute",
    "rel_remote",
    "rel_partition",
    "sql_remote",
    "opt_remoteQueries",
    "opt_mergetable",
    "opt_mitosis",
    "opt_matpack",
    "opt_dataflow",
    "dataflow",
)


@dataclass
class CoverageSnapshot:
    total_lines: int = 0
    covered_lines: int = 0
    total_branches: int = 0
    covered_branches: int = 0
    total_functions: int = 0
    covered_functions: int = 0
    subsystems: Dict[str, Dict[str, float]] = field(default_factory=dict)
    distributed_lines_total: int = 0
    distributed_lines_covered: int = 0
    distributed_branches_total: int = 0
    distributed_branches_covered: int = 0
    files_measured: int = 0
    gcda_files_found: int = 0

    @property
    def line_pct(self) -> float:
        return (100.0 * self.covered_lines / self.total_lines) if self.total_lines else 0.0

    @property
    def branch_pct(self) -> float:
        return (100.0 * self.covered_branches / self.total_branches) if self.total_branches else 0.0

    @property
    def func_pct(self) -> float:
        return (100.0 * self.covered_functions / self.total_functions) if self.total_functions else 0.0

    @property
    def distributed_line_pct(self) -> float:
        return (
            100.0 * self.distributed_lines_covered / self.distributed_lines_total
            if self.distributed_lines_total
            else 0.0
        )

    @property
    def distributed_branch_pct(self) -> float:
        return (
            100.0 * self.distributed_branches_covered / self.distributed_branches_total
            if self.distributed_branches_total
            else 0.0
        )

    def to_dict(self) -> Dict:
        return {
            "total_lines": self.total_lines,
            "covered_lines": self.covered_lines,
            "line_pct": round(self.line_pct, 4),
            "total_branches": self.total_branches,
            "covered_branches": self.covered_branches,
            "branch_pct": round(self.branch_pct, 4),
            "total_functions": self.total_functions,
            "covered_functions": self.covered_functions,
            "func_pct": round(self.func_pct, 4),
            "distributed_lines_total": self.distributed_lines_total,
            "distributed_lines_covered": self.distributed_lines_covered,
            "distributed_line_pct": round(self.distributed_line_pct, 4),
            "distributed_branches_total": self.distributed_branches_total,
            "distributed_branches_covered": self.distributed_branches_covered,
            "distributed_branch_pct": round(self.distributed_branch_pct, 4),
            "files_measured": self.files_measured,
            "gcda_files_found": self.gcda_files_found,
            "subsystems": self.subsystems,
        }


def _classify_subsystem(rel_path: str) -> str:
    norm = rel_path.replace("\\", "/").lstrip("/")
    for name, prefix in SUBSYSTEM_PREFIXES:
        if norm.startswith(prefix):
            return name
    return "other"


def _is_distributed_file(rel_path: str) -> bool:
    low = rel_path.replace("\\", "/").lower()
    return any(kw in low for kw in DISTRIBUTED_FILE_KEYWORDS)


def _normalize_src_path(raw_file: str, src_root_posix: str, src_root_win: str) -> Optional[str]:
    norm = raw_file.replace("\\", "/")
    # Strip trailing /./ or //
    while "//" in norm:
        norm = norm.replace("//", "/")
    for root in (src_root_posix, src_root_win):
        r = root.replace("\\", "/").rstrip("/") + "/"
        if norm.lower().startswith(r.lower()):
            rel = norm[len(r):]
            if rel.endswith((".c", ".h", ".cc", ".cpp", ".y")):
                return rel
    return None


def _run_gcov_batch(
    gcov_exe: str,
    gcno_batch: List[str],
    cwd: str,
    env: Dict[str, str],
) -> List[Dict]:
    """Run MSYS2 gcov --json-format --branch-probabilities --stdout on a batch of .gcno files."""
    if not gcno_batch:
        return []
    cmd = [gcov_exe, "--json-format", "--branch-probabilities", "--stdout", *gcno_batch]
    proc = subprocess.run(
        cmd,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
    )
    parsed: List[Dict] = []
    # GCC gcov --json-format --stdout writes one JSON document per input object file (one per line)
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            parsed.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return parsed


class GcovCoverageCollector:
    """Fast parallel GCC gcov coverage collector over MonetDB's build tree.

    Because every compiled translation unit has a .gcno file, scanning all .gcno
    files guarantees an identical denominator across Baseline, Ablation, and Guided runs,
    even for translation units that were never executed (no .gcda file yet).
    """

    def __init__(
        self,
        build_dir: Path,
        src_dir: Path,
        gcov_exe: str = r"C:\msys64\usr\bin\gcov.exe",
        msys_bin: str = r"C:\msys64\usr\bin",
        max_workers: int = 12,
    ) -> None:
        self.build_dir = Path(build_dir).resolve()
        self.src_dir = Path(src_dir).resolve()
        self.gcov_exe = gcov_exe
        self.msys_bin = msys_bin
        self.max_workers = max_workers
        # POSIX form as embedded by MSYS2 GCC (e.g. /c/Users/...)
        drive = self.src_dir.drive.rstrip(":").lower()
        rest = self.src_dir.as_posix().split(":", 1)[-1]
        self.src_root_posix = f"/{drive}{rest}"
        self.src_root_win = self.src_dir.as_posix()

        self._gcno_files: Optional[List[Path]] = None
        self._env = os.environ.copy()
        self._env["PATH"] = f"{self.msys_bin};{self._env.get('PATH', '')}"

    def discover_gcno(self) -> List[Path]:
        if self._gcno_files is None:
            # Exclude CMake scratch directories
            files = [
                p
                for p in self.build_dir.rglob("*.gcno")
                if "CMakeFiles" in p.parts and "CompilerId" not in str(p)
            ]
            files.sort()
            self._gcno_files = files
        return self._gcno_files

    def reset_gcda(self) -> int:
        """Delete all .gcda files in build_dir for a fresh controlled experiment."""
        removed = 0
        for p in self.build_dir.rglob("*.gcda"):
            try:
                p.unlink()
                removed += 1
            except OSError:
                pass
        return removed

    def count_gcda(self) -> int:
        return sum(1 for _ in self.build_dir.rglob("*.gcda"))

    def collect(self, return_covered_line_keys: bool = False) -> Tuple[CoverageSnapshot, Set[str]]:
        """Collect unified line, branch, and function coverage across all MonetDB .gcno units."""
        gcno_files = self.discover_gcno()
        gcda_count = self.count_gcda()

        # Group .gcno files by parent directory (keeps gcov invocation fast & clean)
        by_dir: Dict[Path, List[str]] = {}
        for p in gcno_files:
            by_dir.setdefault(p.parent, []).append(p.name)

        # Split large directories into chunks of 16 files for balanced parallelism
        tasks: List[Tuple[str, List[str]]] = []
        for parent, names in by_dir.items():
            for i in range(0, len(names), 16):
                tasks.append((str(parent), names[i : i + 16]))

        # Merge per source file (same header/file may appear in multiple TUs)
        # line_map[rel_path][line_no] = max_count
        line_map: Dict[str, Dict[int, int]] = {}
        # branch_map[rel_path][(line_no, branch_idx)] = max_count
        branch_map: Dict[str, Dict[Tuple[int, int], int]] = {}
        # func_map[rel_path][func_name] = max_count
        func_map: Dict[str, Dict[str, int]] = {}

        with concurrent.futures.ThreadPoolExecutor(max_workers=self.max_workers) as ex:
            futs = [
                ex.submit(_run_gcov_batch, self.gcov_exe, batch, cwd, self._env)
                for cwd, batch in tasks
            ]
            for fut in concurrent.futures.as_completed(futs):
                for doc in fut.result():
                    for fobj in doc.get("files", []):
                        rel = _normalize_src_path(
                            fobj.get("file", ""),
                            self.src_root_posix,
                            self.src_root_win,
                        )
                        if not rel:
                            continue
                        # Focus only on core MonetDB server/SQL/GDK/common C sources (exclude tests)
                        if "/Tests/" in rel or "/tests/" in rel:
                            continue

                        lm = line_map.setdefault(rel, {})
                        bm = branch_map.setdefault(rel, {})
                        for lobj in fobj.get("lines", []):
                            ln = int(lobj.get("line_number", 0))
                            cnt = int(lobj.get("count", 0))
                            if ln > 0:
                                prev = lm.get(ln, 0)
                                if cnt > prev or ln not in lm:
                                    lm[ln] = max(prev, cnt)
                            for bidx, bobj in enumerate(lobj.get("branches", [])):
                                bcnt = int(bobj.get("count", 0))
                                key = (ln, bidx)
                                prev_b = bm.get(key, 0)
                                if bcnt > prev_b or key not in bm:
                                    bm[key] = max(prev_b, bcnt)

                        fm = func_map.setdefault(rel, {})
                        for fnobj in fobj.get("functions", []):
                            fname = fnobj.get("name", "")
                            fcnt = int(fnobj.get("execution_count", 0))
                            if fname:
                                prev_f = fm.get(fname, 0)
                                if fcnt > prev_f or fname not in fm:
                                    fm[fname] = max(prev_f, fcnt)

        snap = CoverageSnapshot(files_measured=len(line_map), gcda_files_found=gcda_count)
        sub_stats: Dict[str, Dict[str, int]] = {}
        covered_keys: Set[str] = set()

        for rel, lm in line_map.items():
            sub = _classify_subsystem(rel)
            st = sub_stats.setdefault(
                sub,
                {
                    "total_lines": 0,
                    "covered_lines": 0,
                    "total_branches": 0,
                    "covered_branches": 0,
                    "total_functions": 0,
                    "covered_functions": 0,
                    "files": 0,
                },
            )
            st["files"] += 1

            t_lines = len(lm)
            c_lines = sum(1 for v in lm.values() if v > 0)
            bm = branch_map.get(rel, {})
            t_br = len(bm)
            c_br = sum(1 for v in bm.values() if v > 0)
            fm = func_map.get(rel, {})
            t_fn = len(fm)
            c_fn = sum(1 for v in fm.values() if v > 0)

            snap.total_lines += t_lines
            snap.covered_lines += c_lines
            snap.total_branches += t_br
            snap.covered_branches += c_br
            snap.total_functions += t_fn
            snap.covered_functions += c_fn

            st["total_lines"] += t_lines
            st["covered_lines"] += c_lines
            st["total_branches"] += t_br
            st["covered_branches"] += c_br
            st["total_functions"] += t_fn
            st["covered_functions"] += c_fn

            if _is_distributed_file(rel):
                snap.distributed_lines_total += t_lines
                snap.distributed_lines_covered += c_lines
                snap.distributed_branches_total += t_br
                snap.distributed_branches_covered += c_br

            if return_covered_line_keys:
                for ln, v in lm.items():
                    if v > 0:
                        covered_keys.add(f"{rel}:{ln}")

        for sub, st in sorted(sub_stats.items()):
            tl = st["total_lines"]
            tb = st["total_branches"]
            tf = st["total_functions"]
            snap.subsystems[sub] = {
                "files": st["files"],
                "total_lines": tl,
                "covered_lines": st["covered_lines"],
                "line_pct": round(100.0 * st["covered_lines"] / tl, 3) if tl else 0.0,
                "total_branches": tb,
                "covered_branches": st["covered_branches"],
                "branch_pct": round(100.0 * st["covered_branches"] / tb, 3) if tb else 0.0,
                "total_functions": tf,
                "covered_functions": st["covered_functions"],
                "func_pct": round(100.0 * st["covered_functions"] / tf, 3) if tf else 0.0,
            }

        return snap, covered_keys
