"""Testing oracles for MonetDB: Crash/Assertion, Distributed Remote/Merge Differential, TLP, and Optimizer Differential."""

from __future__ import annotations

import datetime
import decimal
import hashlib
import math
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class FaultRecord:
    fault_id: str
    oracle: str  # "crash", "assertion", "distributed_diff", "distributed_error", "tlp", "optimizer_diff"
    arm: str
    sql: str
    summary: str
    details: Dict[str, Any] = field(default_factory=dict)
    signature: str = ""
    timestamp: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "fault_id": self.fault_id,
            "oracle": self.oracle,
            "arm": self.arm,
            "sql": self.sql,
            "summary": self.summary,
            "signature": self.signature,
            "timestamp": round(self.timestamp, 3),
            "details": self.details,
        }


def normalize_val(v: Any) -> Any:
    """Canonicalize SQL result values for multiset comparison (handles float precision, Decimal, -0.0, NULL)."""
    if v is None:
        return ("NULL",)
    if isinstance(v, bool):
        return ("B", v)
    if isinstance(v, int):
        return ("I", v)
    if isinstance(v, decimal.Decimal):
        if v.is_nan():
            return ("F", "NaN")
        if v == 0:
            return ("D", "0")
        return ("D", format(v.normalize(), "f"))
    if isinstance(v, float):
        if math.isnan(v):
            return ("F", "NaN")
        if math.isinf(v):
            return ("F", "Inf" if v > 0 else "-Inf")
        if v == 0.0:
            return ("F", "0.0")
        # Round to 9 significant digits to avoid harmless FP associativity noise across parallel shards
        return ("F", f"{v:.9g}")
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return ("T", v.isoformat())
    if isinstance(v, (bytes, bytearray, memoryview)):
        return ("X", bytes(v).hex())
    return ("S", str(v))


def normalize_multiset(rows: List[Tuple[Any, ...]]) -> Counter:
    return Counter(tuple(normalize_val(c) for c in row) for row in rows)


def rows_equal_multiset(
    rows_a: List[Tuple[Any, ...]],
    rows_b: List[Tuple[Any, ...]],
    ordered: bool = False,
) -> bool:
    if len(rows_a) != len(rows_b):
        return False
    if ordered:
        na = [tuple(normalize_val(c) for c in r) for r in rows_a]
        nb = [tuple(normalize_val(c) for c in r) for r in rows_b]
        return na == nb
    return normalize_multiset(rows_a) == normalize_multiset(rows_b)


def extract_crash_signature(stderr_tail: str, fallback: str = "crash") -> Tuple[str, str]:
    """Extract deduplication signature and human-readable summary from mserver5 logs."""
    # Check MonetDB assertion pattern: "assertion ... failed" or "Assertion `...' failed"
    m = re.search(
        r"(assertion\s+[\"']?[^\n]{3,160}?failed[^\n]*|Assertion\s+`[^`]+'\s+failed[^\n]*)",
        stderr_tail,
        flags=re.IGNORECASE,
    )
    if m:
        line = m.group(1).strip()
        # Also look for file:line immediately preceding
        m_loc = re.search(r"([a-zA-Z0-9_./-]+\.[ch]:\d+)", stderr_tail[max(0, m.start() - 160) : m.end() + 80])
        loc = m_loc.group(1) if m_loc else "unknown"
        sig = f"ASSERT:{loc}:{line[:80]}"
        return sig, f"Assertion failure at {loc}: {line}"

    # Check GDKfatal / SIGSEGV / SIGABRT / SIGFPE / stack trace
    m2 = re.search(
        r"(GDKfatal[^\n]*|Segmentation fault[^\n]*|SIGSEGV[^\n]*|SIGABRT[^\n]*|SIGFPE[^\n]*|Aborted[^\n]*|Floating point exception[^\n]*)",
        stderr_tail,
        flags=re.IGNORECASE,
    )
    if m2:
        line = m2.group(1).strip()
        sig = f"CRASH:{line[:90]}"
        return sig, f"Server crash: {line}"

    h = hashlib.sha1(stderr_tail[-400:].encode("utf-8", errors="ignore")).hexdigest()[:10]
    return f"{fallback}:{h}", f"Unexpected server termination ({fallback})"


def rewrite_local_to_merge(sql: str) -> str:
    """Map local table identifiers to their isomorphic distributed Merge+Remote counterparts."""
    out = re.sub(r"\blocal_t1\b", "mt_t1", sql)
    out = re.sub(r"\blocal_t2\b", "mt_t2", out)
    out = re.sub(r"\blocal_part_range\b", "mt_part_range", out)
    out = re.sub(r"\blocal_part_vals\b", "mt_part_vals", out)
    return out


def is_ignorable_nondeterministic_sql(sql: str) -> bool:
    """Filter queries whose output order or values are inherently non-deterministic across partitions."""
    up = sql.upper()
    if any(tok in up for tok in ("RAND(", "RANDOM(", "NOW(", "CURRENT_TIMESTAMP", "CURRENT_TIME", "SAMPLE ")):
        return True
    # LIMIT without ORDER BY can legitimately return different subsets across distributed shards
    if "LIMIT " in up and "ORDER BY" not in up:
        return True
    return False


def format_diff_preview(rows_a: List[Tuple], rows_b: List[Tuple], max_items: int = 5) -> Dict[str, Any]:
    ca = normalize_multiset(rows_a)
    cb = normalize_multiset(rows_b)
    only_a = list((ca - cb).items())[:max_items]
    only_b = list((cb - ca).items())[:max_items]
    return {
        "count_a": len(rows_a),
        "count_b": len(rows_b),
        "only_in_a": [[list(k), cnt] for k, cnt in only_a],
        "only_in_b": [[list(k), cnt] for k, cnt in only_b],
    }
