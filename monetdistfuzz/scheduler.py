"""UCB1 coverage-and-plan-guided scheduler + SQL feature-interaction corpus mutator."""

from __future__ import annotations

import math
import random
import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple


@dataclass
class ArmStats:
    name: str
    pulls: int = 0
    total_reward: float = 0.0
    plan_discoveries: int = 0
    cov_line_gains: int = 0
    faults_found: int = 0
    success_queries: int = 0
    error_queries: int = 0

    @property
    def mean_reward(self) -> float:
        return self.total_reward / self.pulls if self.pulls > 0 else 0.0

    def to_dict(self) -> Dict:
        return {
            "name": self.name,
            "pulls": self.pulls,
            "mean_reward": round(self.mean_reward, 4),
            "plan_discoveries": self.plan_discoveries,
            "cov_line_gains": self.cov_line_gains,
            "faults_found": self.faults_found,
            "success_queries": self.success_queries,
            "error_queries": self.error_queries,
        }


class UCB1Scheduler:
    """Multi-armed bandit scheduler guided by PLAN operator novelty, gcov deltas, and faults."""

    def __init__(self, arm_names: List[str], exploration_c: float = 1.45, seed: int = 42) -> None:
        self.rng = random.Random(seed)
        self.exploration_c = exploration_c
        self.arms: Dict[str, ArmStats] = {n: ArmStats(name=n) for n in arm_names}
        self.arm_order = list(arm_names)
        self.total_pulls = 0

    def select_arm(self, random_mode: bool = False) -> str:
        if random_mode:
            return self.rng.choice(self.arm_order)

        # Ensure every arm is explored at least twice first
        under_explored = [n for n in self.arm_order if self.arms[n].pulls < 2]
        if under_explored:
            return self.rng.choice(under_explored)

        log_t = math.log(max(self.total_pulls, 1))
        best_score = -1e18
        best_arms: List[str] = []
        for n in self.arm_order:
            st = self.arms[n]
            score = st.mean_reward + self.exploration_c * math.sqrt(log_t / st.pulls)
            if score > best_score + 1e-9:
                best_score = score
                best_arms = [n]
            elif abs(score - best_score) <= 1e-9:
                best_arms.append(n)
        return self.rng.choice(best_arms)

    def update(
        self,
        arm_name: str,
        reward: float,
        plan_novel: int = 0,
        cov_delta: int = 0,
        faults: int = 0,
        succeeded: bool = True,
    ) -> None:
        st = self.arms[arm_name]
        st.pulls += 1
        st.total_reward += reward
        st.plan_discoveries += plan_novel
        st.cov_line_gains += cov_delta
        st.faults_found += faults
        if succeeded:
            st.success_queries += 1
        else:
            st.error_queries += 1
        self.total_pulls += 1

    def apply_epoch_gcov_bonus(self, arm_pull_counts: Dict[str, int], new_lines: int) -> None:
        """Distribute real gcov new-line credit proportionally to arms active in the epoch."""
        total = sum(arm_pull_counts.values())
        if total <= 0 or new_lines <= 0:
            return
        for name, cnt in arm_pull_counts.items():
            if cnt <= 0 or name not in self.arms:
                continue
            share = (cnt / total) * new_lines
            # Log-scaled coverage bonus so high-yield arms stay prioritized
            bonus = min(3.0, math.log1p(share) * 0.45)
            self.arms[name].total_reward += bonus
            self.arms[name].cov_line_gains += int(round(share))

    def summary(self) -> List[Dict]:
        return [self.arms[n].to_dict() for n in self.arm_order]


@dataclass
class CorpusSeed:
    sql: str
    arm: str
    plan_sig: str
    energy: float = 1.0
    hits: int = 0


class SQLCorpus:
    """Coverage/plan-guided SQL corpus with structural MonetDB feature-interaction mutations."""

    MAX_SEEDS = 300

    def __init__(self, seed: int = 1337) -> None:
        self.rng = random.Random(seed)
        self.seeds: List[CorpusSeed] = []
        self.seen_plan_sigs: Set[str] = set()
        self.seen_sql_hashes: Set[int] = set()

    def register_plan(self, sql: str, arm: str, plan_lines: List[str]) -> Tuple[bool, str]:
        """Extract normalized MonetDB physical MAL / relational operator signature from EXPLAIN PHYSICAL output."""
        ops: List[str] = []
        for ln in plan_lines:
            # Match MAL operator calls like 'algebra.projection(', 'remote.exec(', 'aggr.subsum(', 'mat.packIncrement('
            m_mal = re.search(r":=\s*([a-zA-Z0-9_]+\.[a-zA-Z0-9_]+)\s*\(", ln)
            if m_mal:
                op = m_mal.group(1)
                if op not in ("querylog.define", "sql.mvc", "sql.resultSet", "sql.exportResult"):
                    ops.append(op)
                continue
            m_rel = re.match(r"^\s*\|?\s*([a-zA-Z_ ]+?)\s*\(", ln)
            if m_rel:
                ops.append(m_rel.group(1).strip().lower())
        # Deduplicate adjacent identical operators to capture compact execution topology
        compact: List[str] = []
        for op in ops:
            if not compact or compact[-1] != op:
                compact.append(op)
        sig = "->".join(compact[:22]) if compact else "EMPTY"
        is_new = sig not in self.seen_plan_sigs
        if is_new:
            self.seen_plan_sigs.add(sig)
            h = hash(sql)
            if h not in self.seen_sql_hashes:
                self.seen_sql_hashes.add(h)
                if len(self.seeds) >= self.MAX_SEEDS:
                    # Evict lowest-energy seed
                    self.seeds.sort(key=lambda s: s.energy, reverse=True)
                    self.seeds.pop()
                self.seeds.append(CorpusSeed(sql=sql, arm=arm, plan_sig=sig, energy=2.0))
        return is_new, sig

    def mutate_seed(self) -> Optional[str]:
        """Pick an energy-weighted seed and apply MonetDB-targeted structural mutations."""
        if not self.seeds:
            return None
        weights = [max(0.1, s.energy / (1.0 + 0.15 * s.hits)) for s in self.seeds]
        chosen = self.rng.choices(self.seeds, weights=weights, k=1)[0]
        chosen.hits += 1
        sql = chosen.sql.strip().rstrip(";")

        mut_choice = self.rng.choice([
            "wrap_distinct_limit",
            "wrap_window",
            "wrap_union_remote",
            "wrap_cte_selfjoin",
            "inject_null_cast",
            "swap_join_type",
            "wrap_rollup",
            "flip_order_nulls",
            "wrap_exists_subquery",
            "swap_local_merge",
        ])

        if mut_choice == "wrap_distinct_limit" and sql.upper().startswith("SELECT"):
            return f"SELECT DISTINCT * FROM ({sql}) AS _m1 ORDER BY 1 NULLS FIRST LIMIT 7 OFFSET 1"
        if mut_choice == "wrap_window" and sql.upper().startswith("SELECT"):
            return (
                f"SELECT *, ROW_NUMBER() OVER (ORDER BY 1) AS _rn, "
                f"NTH_VALUE(1, 2) OVER (ORDER BY 1 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS _nv "
                f"FROM ({sql}) AS _m2 LIMIT 15"
            )
        if mut_choice == "wrap_union_remote" and sql.upper().startswith("SELECT"):
            op = self.rng.choice(["UNION DISTINCT", "UNION ALL", "INTERSECT DISTINCT", "EXCEPT DISTINCT"])
            return f"({sql}) {op} ({sql})"
        if mut_choice == "wrap_cte_selfjoin" and sql.upper().startswith("SELECT"):
            return (
                f"WITH _c1 AS (SELECT * FROM ({sql}) AS _b LIMIT 15) "
                f"SELECT COUNT(*), COUNT(DISTINCT 1) FROM _c1 a LEFT JOIN _c1 b ON TRUE"
            )
        if mut_choice == "inject_null_cast":
            # Perturb integer literals with boundary/negative-zero/cast interactions
            mutated = re.sub(
                r"\b([0-9]+)\b",
                lambda m: self.rng.choice([
                    f"CAST({m.group(1)} AS DECIMAL(18,4))",
                    f"CAST(-0.0 AS DOUBLE)",
                    f"NULLIF({m.group(1)}, {m.group(1)})",
                    f"COALESCE(NULL, {m.group(1)})",
                    m.group(1),
                ]),
                sql,
                count=2,
            )
            return mutated
        if mut_choice == "swap_join_type":
            for a, b in [
                ("INNER JOIN", "LEFT OUTER JOIN"),
                ("LEFT JOIN", "FULL OUTER JOIN"),
                ("LEFT OUTER JOIN", "RIGHT OUTER JOIN"),
                ("CROSS JOIN", "LEFT JOIN"),
            ]:
                if a in sql.upper():
                    return re.sub(a, b, sql, count=1, flags=re.IGNORECASE)
            return f"SELECT * FROM ({sql}) AS _mj ORDER BY 1 DESC NULLS LAST LIMIT 10"
        if mut_choice == "wrap_rollup" and sql.upper().startswith("SELECT"):
            return f"SELECT COUNT(*) FROM ({sql}) AS _mr GROUP BY ROLLUP(1)"
        if mut_choice == "flip_order_nulls":
            if "ORDER BY" in sql.upper():
                return sql + " LIMIT 5"
            return f"{sql} ORDER BY 1 DESC NULLS FIRST LIMIT 10"
        if mut_choice == "wrap_exists_subquery" and sql.upper().startswith("SELECT"):
            return f"SELECT CASE WHEN EXISTS ({sql}) THEN 1 ELSE 0 END AS _ex, NOT EXISTS ({sql}) AS _nex"
        if mut_choice == "swap_local_merge":
            if "local_t1" in sql:
                return sql.replace("local_t1", "mt_t1").replace("local_t2", "mt_t2")
            if "mt_t1" in sql:
                return sql.replace("mt_t1", "mt_part_range").replace("mt_t2", "mt_part_vals")
        return sql
