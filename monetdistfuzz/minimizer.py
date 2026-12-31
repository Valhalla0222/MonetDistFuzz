"""Automated SQL reproducer verifier & delta-debugging minimizer for MonetDB faults."""

from __future__ import annotations

import re
from typing import Callable, List


def ddmin_lines(lines: List[str], test_fn: Callable[[List[str]], bool]) -> List[str]:
    """Standard Zeller ddmin algorithm over SQL statements or lines."""
    if len(lines) <= 1:
        return lines
    n = 2
    current = list(lines)
    while len(current) >= 2:
        chunk_size = max(1, len(current) // n)
        reduced = False
        # Try subsets first
        for i in range(0, len(current), chunk_size):
            subset = current[i : i + chunk_size]
            if len(subset) < len(current) and test_fn(subset):
                current = subset
                n = 2
                reduced = True
                break
        if reduced:
            continue
        # Try complements
        for i in range(0, len(current), chunk_size):
            comp = current[:i] + current[i + chunk_size :]
            if comp and len(comp) < len(current) and test_fn(comp):
                current = comp
                n = max(n - 1, 2)
                reduced = True
                break
        if reduced:
            continue
        if n >= len(current):
            break
        n = min(len(current), n * 2)
    return current


def simplify_sql_clauses(sql: str, test_sql: Callable[[str], bool]) -> str:
    """Greedily strip optional SQL clauses (LIMIT, ORDER BY, HAVING, WHERE) while preserving bug trigger."""
    cur = sql.strip().rstrip(";")
    patterns = [
        r"\s+LIMIT\s+\d+(\s+OFFSET\s+\d+)?$",
        r"\s+ORDER\s+BY\s+[^)]+$",
        r"\s+HAVING\s+[^)]+$",
    ]
    changed = True
    while changed:
        changed = False
        for pat in patterns:
            cand = re.sub(pat, "", cur, count=1, flags=re.IGNORECASE).strip()
            if cand != cur and cand and test_sql(cand):
                cur = cand
                changed = True
    return cur
