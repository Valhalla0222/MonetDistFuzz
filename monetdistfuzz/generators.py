"""Grammar-aware SQL feature-interaction & distributed query generators for MonetDB."""

from __future__ import annotations

import random
from typing import Dict, List, Tuple


ARM_NAMES: List[str] = [
    "dist_merge_join",
    "dist_agg_grouping",
    "dist_window_qualify",
    "dist_partition_pruning",
    "lateral_table_funcs",
    "cte_recursive_setops",
    "correlated_subqueries",
    "case_cast_coercion",
    "rich_types_funcs",
    "dml_merge_tx",
    "ddl_views_schema",
    "prepare_optimizer_pipes",
    "tlp_logic_oracle",
    "catalog_func_sweeper",
    "storage_copy_sysviews",
    "deep_nested_ast",
    "corpus_mutator",
]

# Reduced core arm set for Ablation (Dist-Random): same distributed cluster, no UCB1/corpus/catalog-sweeper/optimizer-pipes/deep-AST
ABLATION_ARM_NAMES: List[str] = [
    "dist_merge_join",
    "dist_agg_grouping",
    "dist_window_qualify",
    "dist_partition_pruning",
    "lateral_table_funcs",
    "cte_recursive_setops",
    "correlated_subqueries",
    "case_cast_coercion",
    "dml_merge_tx",
]


class MonetSQLGenerator:
    """Synthesizes diverse valid & boundary-pushing MonetDB SQL targeting algebra, optimizer, GDK, and distributed execution."""

    def __init__(self, seed: int = 2026) -> None:
        self.rng = random.Random(seed)
        self._ddl_counter = 0

    def _pick(self, seq):
        return self.rng.choice(seq)

    def _num_expr(self, alias: str = "a", table: str = "t1") -> str:
        if table == "t1":
            cols = [f"{alias}.id", f"{alias}.grp", f"{alias}.val_i", f"{alias}.val_d", f"{alias}.val_dec"]
        elif table == "t2":
            cols = [f"{alias}.id", f"{alias}.t1_id", f"{alias}.grp", f"{alias}.score", f"{alias}.big_n"]
        else:
            cols = [f"{alias}.id", f"{alias}.grp", f"{alias}.amount"]
        c = self._pick(cols)
        return self._pick([
            c,
            f"COALESCE({c}, 0)",
            f"NULLIF({c}, 0)",
            f"ABS({c})",
            f"({c} + {self._pick([-1, 0, 1, 2])})",
            f"CASE WHEN {c} IS NULL THEN -1 WHEN {c} > 0 THEN 1 ELSE 0 END",
            f"CAST({c} AS DOUBLE)",
            f"CAST({c} AS BIGINT)",
        ])

    def _pred(self, alias: str = "a", table: str = "t1", depth: int = 0) -> str:
        if table == "t1":
            atoms = [
                f"{alias}.id > {self._pick([0, 2, 5, 50, 105])}",
                f"{alias}.grp IN ({self._pick(['1, 2', '2, 4, 5', '1, 4, NULL', '3, 6'])})",
                f"{alias}.val_i BETWEEN {self._pick([-100, -1, 0])} AND {self._pick([10, 100, 1000])}",
                f"{alias}.val_d IS NOT DISTINCT FROM {self._pick(['0.0', '-0.0', '1.5', 'NULL'])}",
                f"{alias}.val_dec <> 0.000",
                f"{alias}.flag = TRUE",
                f"{alias}.flag = FALSE",
                f"{alias}.flag IS NULL",
                f"{alias}.flag IS NOT NULL",
                f"{alias}.txt LIKE '{self._pick(['a%', '%a%', '_l%', '%', ''])}'",
                f"{alias}.txt ILIKE '{self._pick(['alpha', '%LP%', 'beta%'])}'",
                f"{alias}.dt >= DATE '{self._pick(['2020-01-01', '2024-01-01', '2024-06-01'])}'",
                f"COALESCE({alias}.val_i, -1) % 3 = {self._pick([0, 1, 2])}",
                f"NULLIF({alias}.grp, 2) IS NULL",
                f"({alias}.val_d = -0.0 OR {alias}.val_d = 0.0)",
            ]
        elif table == "t2":
            atoms = [
                f"{alias}.score > {self._pick([-10.0, 0.0, 5.0, 50.0])}",
                f"{alias}.active = TRUE",
                f"{alias}.active = FALSE",
                f"{alias}.active IS NULL",
                f"{alias}.active IS NOT NULL",
                f"{alias}.tag IN ('t_a', 't_b', '', NULL)",
                f"{alias}.t1_id IS NOT NULL",
                f"{alias}.big_n BETWEEN -1000 AND 1000000",
                f"{alias}.grp IS DISTINCT FROM {self._pick(['1', '4', 'NULL'])}",
            ]
        else:
            atoms = [
                f"{alias}.id BETWEEN {self._pick([0, 499, 500])} AND {self._pick([500, 501, 1000])}",
                f"{alias}.id IS NULL",
                f"{alias}.id IS NOT DISTINCT FROM {self._pick(['NULL', '500', '501'])}",
                f"{alias}.grp IN (1, 4, NULL)",
                f"{alias}.amount >= {self._pick([-100.0, 0.0, 10.5])}",
                f"{alias}.label LIKE '{self._pick(['r%', 'v%', 'edge%', '%'])}'",
            ]
        if depth >= 1 or self.rng.random() < 0.45:
            p = self._pick(atoms)
            return f"NOT ({p})" if self.rng.random() < 0.25 else p
        op = self._pick(["AND", "OR"])
        return f"({self._pred(alias, table, depth + 1)} {op} {self._pred(alias, table, depth + 1)})"

    # 1. Distributed Merge + Remote Multi-Way Joins (Differential Local vs Merge)
    def gen_dist_merge_join(self) -> Dict:
        jtype = self._pick(["INNER JOIN", "LEFT OUTER JOIN", "RIGHT OUTER JOIN", "FULL OUTER JOIN", "CROSS JOIN"])
        distinct = self._pick(["", "DISTINCT "])
        cond = self._pick([
            "a.id = b.t1_id",
            "a.grp = b.grp",
            "a.grp IS NOT DISTINCT FROM b.grp",
            "a.id = b.t1_id AND COALESCE(a.flag, FALSE) = COALESCE(b.active, FALSE)",
            "a.grp = b.grp AND a.val_d <= b.score",
            "a.id < b.id AND a.grp = b.grp",
        ])
        join_clause = f"{jtype} local_t2 b" if jtype == "CROSS JOIN" else f"{jtype} local_t2 b ON {cond}"
        where_clause = f" WHERE {self._pred('a', 't1')}" if self.rng.random() < 0.7 else ""
        # Optionally add 3-way join with partitioned table
        if self.rng.random() < 0.35:
            j3 = self._pick(["LEFT JOIN", "INNER JOIN"])
            join_clause += f" {j3} local_part_vals c ON a.grp = c.grp"
            proj = "a.id, a.grp, b.id AS b_id, b.score, c.amount"
        else:
            proj = self._pick([
                "a.id, a.grp, a.txt, b.id AS b_id, b.score, b.tag",
                "a.id, b.t1_id, COALESCE(a.val_d, b.score) AS comb, CASE WHEN a.flag THEN b.tag ELSE a.txt END AS lbl",
                "COUNT(*) AS cnt, SUM(a.val_i) AS si, MIN(b.score) AS ms",
            ])
        order_limit = ""
        if "COUNT(" not in proj and self.rng.random() < 0.4:
            order_limit = f" ORDER BY 1 {self._pick(['ASC', 'DESC'])} {self._pick(['NULLS FIRST', 'NULLS LAST'])}, 2 ASC LIMIT {self._pick([5, 10, 20])}"
        sql = f"SELECT {distinct}{proj} FROM local_t1 a {join_clause}{where_clause}{order_limit}"
        return {"mode": "dist_diff", "sql": sql, "ordered": "LIMIT" in order_limit}

    # 2. Distributed Aggregations + GROUPING SETS / ROLLUP / CUBE / FILTER
    def gen_dist_agg_grouping(self) -> Dict:
        variant = self._pick(["rollup", "cube", "gsets", "filter_aggr", "distinct_aggr", "join_aggr"])
        if variant == "rollup":
            sql = (
                f"SELECT a.grp, a.flag, GROUPING(a.grp, a.flag) AS gmask, "
                f"COUNT(*) AS c_all, COUNT(a.val_i) AS c_vi, SUM(a.val_dec) AS s_dec, MIN(a.txt) AS m_txt "
                f"FROM local_t1 a WHERE {self._pred('a', 't1')} "
                f"GROUP BY ROLLUP(a.grp, a.flag)"
            )
        elif variant == "cube":
            sql = (
                f"SELECT a.grp, a.flag, COUNT(*) AS cnt, MAX(a.val_i) AS mx, AVG(a.val_d) AS av "
                f"FROM local_t1 a GROUP BY CUBE(a.grp, a.flag) "
                f"HAVING COUNT(*) >= {self._pick([1, 2])}"
            )
        elif variant == "gsets":
            sql = (
                f"SELECT a.grp, a.flag, COUNT(DISTINCT a.txt) AS d_txt, SUM(COALESCE(a.val_i, 0)) AS sv "
                f"FROM local_t1 a GROUP BY GROUPING SETS ((a.grp, a.flag), (a.grp), (a.flag), ())"
            )
        elif variant == "filter_aggr":
            sql = (
                f"SELECT a.grp, "
                f"SUM(CASE WHEN a.flag = TRUE THEN 1 ELSE 0 END) AS c_true, "
                f"SUM(CASE WHEN a.val_i > 0 THEN a.val_i ELSE 0 END) AS s_pos, "
                f"MAX(CASE WHEN a.txt IS NOT NULL THEN a.val_dec ELSE NULL END) AS mx_dec, "
                f"AVG(CASE WHEN a.id > 5 THEN a.val_d ELSE NULL END) AS av_hi "
                f"FROM local_t1 a GROUP BY a.grp"
            )
        elif variant == "distinct_aggr":
            sql = (
                f"SELECT a.grp, COUNT(DISTINCT a.val_i) AS cd_i, COUNT(DISTINCT a.txt) AS cd_t, "
                f"SUM(DISTINCT a.val_i) AS sd_i, AVG(DISTINCT a.val_d) AS ad_d "
                f"FROM local_t1 a GROUP BY a.grp HAVING COUNT(*) > 0"
            )
        else:
            sql = (
                f"SELECT a.grp, b.active, COUNT(*) AS cnt, SUM(a.val_i) AS si, "
                f"SUM(b.score) AS ss, MAX(b.big_n) AS mb "
                f"FROM local_t1 a LEFT JOIN local_t2 b ON a.id = b.t1_id "
                f"GROUP BY a.grp, b.active"
            )
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 3. Analytical Window Functions & Frame Specifications
    def gen_dist_window_qualify(self) -> Dict:
        frame = self._pick([
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
            "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
            "GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
            "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING EXCLUDE NO OTHERS",
            "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE NO OTHERS",
            "GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS",
        ])
        wfunc = self._pick([
            f"SUM(a.val_i) OVER (PARTITION BY a.grp ORDER BY a.id ASC NULLS FIRST {frame})",
            f"AVG(a.val_d) OVER (PARTITION BY a.grp ORDER BY a.id DESC NULLS LAST {frame})",
            f"COUNT(a.txt) OVER (PARTITION BY a.flag ORDER BY a.id ASC {frame})",
            f"FIRST_VALUE(a.txt) OVER (PARTITION BY a.grp ORDER BY a.id ASC {frame})",
            f"LAST_VALUE(a.val_dec) OVER (PARTITION BY a.grp ORDER BY a.id ASC {frame})",
            f"NTH_VALUE(a.val_i, {self._pick([1, 2, 3])}) OVER (PARTITION BY a.grp ORDER BY a.id ASC {frame})",
            "ROW_NUMBER() OVER (PARTITION BY a.grp ORDER BY a.id ASC), RANK() OVER (PARTITION BY a.grp ORDER BY a.val_i DESC NULLS LAST)",
            "LAG(a.val_i, 1, -99) OVER (PARTITION BY a.grp ORDER BY a.id), LEAD(a.txt, 2, 'none') OVER (PARTITION BY a.grp ORDER BY a.id)",
            "DENSE_RANK() OVER (ORDER BY a.grp NULLS FIRST), NTILE(4) OVER (ORDER BY a.id)",
            "PERCENT_RANK() OVER (PARTITION BY a.grp ORDER BY a.id), CUME_DIST() OVER (PARTITION BY a.grp ORDER BY a.id)",
        ])
        inner = f"SELECT a.id, a.grp, {wfunc} AS wv FROM local_t1 a WHERE {self._pred('a', 't1')}"
        if "," in wfunc:
            inner = f"SELECT a.id, a.grp, {wfunc} FROM local_t1 a WHERE {self._pred('a', 't1')}"
        if self.rng.random() < 0.4:
            # Nested window in subquery + filter
            sql = f"SELECT * FROM ({inner}) AS _w WHERE id IS NOT NULL"
        else:
            sql = inner
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 4. Partitioned Remote Merge Tables (Range & Values Partition Pruning)
    def gen_dist_partition_pruning(self) -> Dict:
        variant = self._pick(["range_point", "range_cross", "range_null", "vals_in", "vals_join", "range_vals_join", "part_union"])
        if variant == "range_point":
            bound = self._pick([0, 10, 499, 500, 501, 750, 1000, 99999])
            op = self._pick(["=", "<", "<=", ">", ">=", "<>"])
            sql = f"SELECT id, grp, amount, label FROM local_part_range WHERE id {op} {bound}"
        elif variant == "range_cross":
            sql = (
                f"SELECT id, grp, amount, label FROM local_part_range "
                f"WHERE (id BETWEEN 200 AND 800) OR (id IS NULL AND grp > 2)"
            )
        elif variant == "range_null":
            sql = (
                f"SELECT grp, COUNT(*) AS c, SUM(amount) AS s FROM local_part_range "
                f"WHERE id IS NULL OR id = 499 OR id = 501 GROUP BY grp"
            )
        elif variant == "vals_in":
            sql = (
                f"SELECT id, grp, amount, label FROM local_part_vals "
                f"WHERE grp IN ({self._pick(['1, 4', '2, 5, NULL', '3, 6', '99'])}) OR grp IS NULL"
            )
        elif variant == "vals_join":
            sql = (
                f"SELECT p.id, p.grp, p.amount, t.txt "
                f"FROM local_part_vals p LEFT JOIN local_t1 t ON p.grp = t.grp AND t.flag = TRUE"
            )
        elif variant == "range_vals_join":
            jtype = self._pick(["INNER JOIN", "LEFT JOIN", "FULL OUTER JOIN"])
            sql = (
                f"SELECT r.id AS rid, r.amount AS ramt, v.id AS vid, v.amount AS vamt "
                f"FROM local_part_range r {jtype} local_part_vals v ON r.grp = v.grp"
            )
        else:
            sql = (
                f"(SELECT id, grp, amount FROM local_part_range WHERE {self._pred('local_part_range', 'part')}) "
                f"{self._pick(['UNION ALL', 'UNION DISTINCT', 'INTERSECT DISTINCT', 'EXCEPT DISTINCT'])} "
                f"(SELECT id, grp, amount FROM local_part_vals WHERE {self._pred('local_part_vals', 'part')})"
            )
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 5. LATERAL Joins + generate_series + VALUES table expressions
    def gen_lateral_table_funcs(self) -> Dict:
        variant = self._pick(["lat_gen", "lat_subq", "lat_left", "values_join", "gen_agg", "lat_merge"])
        if variant == "lat_gen":
            step = self._pick([1, 2, 3])
            sql = (
                f"SELECT a.id, g.value FROM local_t1 a, "
                f"LATERAL sys.generate_series(1, LEAST(GREATEST(COALESCE(a.grp, 1), 1), 5), {step}) AS g "
                f"WHERE a.id < 20"
            )
        elif variant == "lat_subq":
            sql = (
                f"SELECT a.id, a.grp, l.mx_score, l.cnt FROM local_t1 a "
                f"LEFT JOIN LATERAL ("
                f"  SELECT MAX(b.score) AS mx_score, COUNT(*) AS cnt FROM local_t2 b WHERE b.grp = a.grp"
                f") AS l ON TRUE"
            )
        elif variant == "lat_left":
            sql = (
                f"SELECT a.id, l.tag, l.score FROM local_t1 a "
                f"LEFT JOIN LATERAL ("
                f"  SELECT b.tag, b.score FROM local_t2 b WHERE b.t1_id = a.id ORDER BY b.id ASC LIMIT 1"
                f") AS l ON TRUE"
            )
        elif variant == "values_join":
            sql = (
                f"SELECT v.k, v.lbl, COUNT(a.id) AS cnt, SUM(a.val_i) AS sv "
                f"FROM (VALUES (1, 'one'), (2, 'two'), (4, 'four'), (NULL, 'nil')) AS v(k, lbl) "
                f"LEFT JOIN local_t1 a ON a.grp IS NOT DISTINCT FROM v.k "
                f"GROUP BY v.k, v.lbl"
            )
        elif variant == "gen_agg":
            sql = (
                f"SELECT g.value, COUNT(a.id) AS cnt, SUM(a.val_dec) AS sd "
                f"FROM sys.generate_series(1, 7) AS g "
                f"LEFT JOIN local_t1 a ON a.grp = g.value "
                f"GROUP BY g.value"
            )
        else:
            sql = (
                f"SELECT a.id, a.grp, x.amt FROM local_t1 a "
                f"CROSS JOIN LATERAL ("
                f"  SELECT SUM(p.amount) AS amt FROM local_part_range p WHERE p.grp = a.grp"
                f") AS x WHERE a.grp IS NOT NULL"
            )
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 6. CTEs, Recursive CTEs, and Set Operations
    def gen_cte_recursive_setops(self) -> Dict:
        variant = self._pick(["rec_cte", "multi_cte", "setop_chain", "setop_corr", "cte_window_dist"])
        if variant == "rec_cte":
            lim = self._pick([5, 8, 12])
            sql = (
                f"WITH RECURSIVE seq(n, acc) AS ("
                f"  SELECT 1, 1 "
                f"  UNION ALL "
                f"  SELECT n + 1, acc + n + 1 FROM seq WHERE n < {lim}"
                f") "
                f"SELECT s.n, s.acc, COUNT(a.id) AS hits "
                f"FROM seq s LEFT JOIN local_t1 a ON a.grp = s.n "
                f"GROUP BY s.n, s.acc"
            )
        elif variant == "multi_cte":
            sql = (
                f"WITH c1 AS (SELECT id, grp, val_i FROM local_t1 WHERE {self._pred('local_t1', 't1')}), "
                f"c2 AS (SELECT grp, AVG(score) AS avg_s FROM local_t2 GROUP BY grp) "
                f"SELECT c1.id, c1.grp, c1.val_i, c2.avg_s FROM c1 LEFT JOIN c2 ON c1.grp = c2.grp"
            )
        elif variant == "setop_chain":
            op1 = self._pick(["UNION ALL", "UNION DISTINCT", "INTERSECT DISTINCT", "EXCEPT DISTINCT"])
            op2 = self._pick(["UNION DISTINCT", "EXCEPT ALL", "INTERSECT ALL", "UNION ALL"])
            sql = (
                f"(SELECT grp, CAST(val_i AS DOUBLE) AS v FROM local_t1 WHERE id < 50) "
                f"{op1} "
                f"(SELECT grp, score AS v FROM local_t2 WHERE score IS NOT NULL) "
                f"{op2} "
                f"(SELECT grp, CAST(amount AS DOUBLE) AS v FROM local_part_vals)"
            )
        elif variant == "setop_corr":
            op = self._pick(["UNION CORRESPONDING", "INTERSECT CORRESPONDING", "EXCEPT CORRESPONDING"])
            sql = f"(SELECT id, grp, amount FROM local_part_range) {op} (SELECT grp, id, label FROM local_part_vals)"
        else:
            sql = (
                f"WITH ranked AS ("
                f"  SELECT id, grp, val_i, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS rn FROM local_t1"
                f") "
                f"SELECT r1.id, r1.grp, r2.val_i AS next_v "
                f"FROM ranked r1 LEFT JOIN ranked r2 ON r1.grp = r2.grp AND r2.rn = r1.rn + 1"
            )
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 7. Correlated Subqueries (rel_unnest / semi / anti / mark joins)
    def gen_correlated_subqueries(self) -> Dict:
        variant = self._pick(["exists_corr", "not_exists_corr", "in_subq", "not_in_null", "any_all", "scalar_select", "having_subq", "nested_2lvl"])
        if variant == "exists_corr":
            sql = (
                f"SELECT a.id, a.grp, a.txt FROM local_t1 a "
                f"WHERE EXISTS (SELECT 1 FROM local_t2 b WHERE b.t1_id = a.id AND b.score >= COALESCE(a.val_d, -1e9))"
            )
        elif variant == "not_exists_corr":
            sql = (
                f"SELECT a.id, a.grp FROM local_t1 a "
                f"WHERE NOT EXISTS (SELECT 1 FROM local_t2 b WHERE b.grp = a.grp AND b.active = TRUE)"
            )
        elif variant == "in_subq":
            sql = (
                f"SELECT a.id, a.val_i FROM local_t1 a "
                f"WHERE (a.grp, a.flag) IN (SELECT b.grp, b.active FROM local_t2 b WHERE b.id > 0)"
            )
        elif variant == "not_in_null":
            sql = (
                f"SELECT a.id, a.grp FROM local_t1 a "
                f"WHERE a.grp NOT IN (SELECT b.grp FROM local_t2 b WHERE b.score > 10)"
            )
        elif variant == "any_all":
            op = self._pick(["<", "<=", ">", ">=", "=", "<>"])
            quant = self._pick(["ANY", "ALL"])
            sql = (
                f"SELECT a.id, a.val_d FROM local_t1 a "
                f"WHERE a.val_d {op} {quant} (SELECT b.score FROM local_t2 b WHERE b.grp = a.grp)"
            )
        elif variant == "scalar_select":
            sql = (
                f"SELECT a.id, "
                f"(SELECT MAX(b.score) FROM local_t2 b WHERE b.grp = a.grp) AS max_s, "
                f"(SELECT COUNT(*) FROM local_part_range p WHERE p.grp = a.grp) AS p_cnt "
                f"FROM local_t1 a"
            )
        elif variant == "having_subq":
            sql = (
                f"SELECT a.grp, SUM(a.val_i) AS sv FROM local_t1 a GROUP BY a.grp "
                f"HAVING COUNT(*) >= (SELECT COUNT(*) / 5 FROM local_t2 b WHERE b.grp IS NOT DISTINCT FROM a.grp)"
            )
        else:
            sql = (
                f"SELECT a.id FROM local_t1 a WHERE EXISTS ("
                f"  SELECT 1 FROM local_t2 b WHERE b.grp = a.grp AND EXISTS ("
                f"    SELECT 1 FROM local_part_vals p WHERE p.grp = b.grp AND p.amount IS NOT NULL"
                f"  )"
                f")"
            )
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 8. CASE / CAST / Type Coercion / -0.0 / NULL Edge Cases
    def gen_case_cast_coercion(self) -> Dict:
        variant = self._pick(["cast_matrix", "neg_zero_distinct", "case_null_branch", "greatest_least", "coalesce_mixed", "interval_ts"])
        if variant == "cast_matrix":
            sql = (
                "SELECT id, "
                "CAST(val_i AS DECIMAL(18,3)), CAST(val_dec AS DOUBLE), "
                "CAST(flag AS INT), CAST(val_i <> 0 AS VARCHAR(10)), "
                "CAST(CAST(val_d AS REAL) AS DOUBLE), CAST(id AS HUGEINT) "
                "FROM local_t1"
            )
        elif variant == "neg_zero_distinct":
            sql = (
                "SELECT DISTINCT CAST(val_d AS DOUBLE) AS d, "
                "CASE WHEN val_d = 0.0 THEN 'zero' WHEN val_d IS NULL THEN 'null' ELSE 'nz' END AS cls "
                "FROM local_t1 WHERE val_d IS NOT DISTINCT FROM -0.0 OR val_d = 0.0 OR val_d IS NULL"
            )
        elif variant == "case_null_branch":
            sql = (
                "SELECT id, "
                "CASE WHEN flag = TRUE THEN val_i WHEN flag = FALSE THEN CAST(val_dec AS BIGINT) ELSE NULL END AS c1, "
                "CASE grp WHEN 1 THEN 'a' WHEN 2 THEN '' WHEN 4 THEN NULL ELSE txt END AS c2, "
                "NULLIF(COALESCE(val_d, -0.0), 0.0) AS c3 "
                "FROM local_t1"
            )
        elif variant == "greatest_least":
            sql = (
                "SELECT id, GREATEST(val_i, id, -10) AS g1, LEAST(val_d, 0.0, 100.5) AS l1, "
                "IFNULL(txt, 'fallback') AS t1, COALESCE(NULL, val_dec, 0.000) AS d1 "
                "FROM local_t1"
            )
        elif variant == "coalesce_mixed":
            sql = (
                "SELECT id, "
                "CASE WHEN (val_i IS NULL) = (val_d IS NULL) THEN 1 ELSE 0 END AS same_null, "
                "(id IS DISTINCT FROM grp) AS diff_ig, "
                "(flag IS NOT DISTINCT FROM TRUE) AS nd_t "
                "FROM local_t1"
            )
        else:
            sql = (
                "SELECT id, dt + INTERVAL '10' DAY AS d_plus, "
                "ts - INTERVAL '3600' SECOND AS ts_minus, "
                "EXTRACT(YEAR FROM dt) AS yr, EXTRACT(DOW FROM dt) AS dow, "
                "AGE(TIMESTAMP '2026-01-01 00:00:00', ts) IS NOT NULL AS has_age "
                "FROM local_t1 WHERE dt IS NOT NULL"
            )
        return {"mode": "dist_diff", "sql": sql, "ordered": False}

    # 9. MonetDB Rich Types & Builtin Functions (JSON, UUID, BLOB, PCRE Regex, String, Math, Bit)
    def gen_rich_types_funcs(self) -> Dict:
        queries = [
            "SELECT k, json.isvalid(CAST(js AS VARCHAR(200))), json.length(js), json.text(js), json.filter(js, '$.a'), json.keyarray(js) FROM local_extra",
            "SELECT k, CAST(uid AS VARCHAR(64)), length(raw), octet_length(raw), iv + INTERVAL '60' SECOND FROM local_extra",
            "SELECT id, md5(COALESCE(txt,'')), length(txt), char_length(txt), upper(txt), lower(txt), ltrim(txt), repeat(COALESCE(txt,'x'), 2), splitpart(COALESCE(txt,'a_b'), '_', 1) FROM local_t1",
            "SELECT id, txt, sys.pcre_imatch(COALESCE(txt,''), '^[a-z]+$'), patindex('%al%', COALESCE(txt,'')), locate('a', COALESCE(txt,'')), substring(COALESCE(txt,'abcde'), 1, 3) FROM local_t1",
            "SELECT id, soundex(COALESCE(txt,'alpha')), difference(COALESCE(txt,'alpha'), 'beta'), levenshtein(COALESCE(txt,''), 'alpha') FROM local_t1",
            "SELECT id, sqrt(ABS(val_d)), power(2.0, LEAST(ABS(COALESCE(grp,0)), 10)), floor(val_d), ceil(val_d), round(val_dec, 1), sign(val_i), pi() FROM local_t1",
            "SELECT grp, sys.group_concat(txt, '|'), sys.median(val_d), sys.quantile(val_d, 0.75), sys.stddev_pop(val_d), sys.var_samp(val_d) FROM local_t1 GROUP BY grp",
            "SELECT id, date_to_str(dt, '%Y-%m-%d'), str_to_date('2024-06-15', '%Y-%m-%d'), date_trunc('month', ts), epoch(ts) FROM local_t1 WHERE dt IS NOT NULL",
            "SELECT id, COALESCE(grp, 7) & 7, COALESCE(grp, 0) | 1, COALESCE(grp, 1) ^ 3 FROM local_t1",
            "SELECT sys.inet '192.168.1.5/24' << sys.inet '192.168.0.0/16', sys.broadcast(sys.inet '10.0.0.1/24'), sys.host(sys.inet '10.0.0.1/24')",
            "SELECT sys.url 'https://monetdb.org:443/docs/sql?q=1', sys.gethost(sys.url 'https://monetdb.org/docs'), sys.getprotocol(sys.url 'https://monetdb.org/docs')",
            "SELECT id, xmlconcat(xmlelement(name row_el, xmlattributes(id AS row_id), txt)) FROM local_t1 WHERE txt IS NOT NULL",
        ]
        return {"mode": "exec_single", "sql": self._pick(queries)}

    # 10. DML, MERGE INTO, UPDATE FROM, DELETE USING, Transactions & Savepoints
    def gen_dml_merge_tx(self) -> Dict:
        self._ddl_counter += 1
        tag = self._ddl_counter % 4
        t_a = f"fuzz_dml_a_{tag}"
        t_b = f"fuzz_dml_b_{tag}"
        variant = self._pick(["merge_into", "update_from", "delete_using", "savepoint_tx", "insert_subq_returning"])
        setup = [
            f"CREATE TABLE IF NOT EXISTS {t_a} (k INT PRIMARY KEY, v INT, note VARCHAR(32))",
            f"CREATE TABLE IF NOT EXISTS {t_b} (k INT, v INT, note VARCHAR(32))",
            f"DELETE FROM {t_a}",
            f"DELETE FROM {t_b}",
            f"INSERT INTO {t_a} VALUES (1, 10, 'init1'), (2, 20, 'init2'), (3, NULL, 'init3')",
            f"INSERT INTO {t_b} VALUES (2, 200, 'upd2'), (3, 300, 'upd3'), (4, 400, 'ins4')",
        ]
        if variant == "merge_into":
            stmts = setup + [
                (
                    f"MERGE INTO {t_a} AS tgt USING {t_b} AS src ON tgt.k = src.k "
                    f"WHEN MATCHED THEN UPDATE SET v = COALESCE(tgt.v, 0) + src.v, note = src.note "
                    f"WHEN NOT MATCHED THEN INSERT (k, v, note) VALUES (src.k, src.v, src.note)"
                ),
                f"SELECT * FROM {t_a} ORDER BY k",
            ]
        elif variant == "update_from":
            stmts = setup + [
                f"UPDATE {t_a} SET v = {t_b}.v + 1, note = {t_b}.note FROM {t_b} WHERE {t_a}.k = {t_b}.k",
                f"SELECT * FROM {t_a} ORDER BY k",
            ]
        elif variant == "delete_using":
            stmts = setup + [
                f"DELETE FROM {t_a} WHERE k IN (SELECT k FROM {t_b} WHERE v >= 200)",
                f"SELECT COUNT(*) FROM {t_a}",
            ]
        elif variant == "savepoint_tx":
            stmts = setup + [
                "START TRANSACTION",
                f"INSERT INTO {t_a} VALUES (10, 100, 'tx1')",
                "SAVEPOINT sp1",
                f"UPDATE {t_a} SET v = -999 WHERE k = 1",
                f"DELETE FROM {t_a} WHERE k = 2",
                "ROLLBACK TO SAVEPOINT sp1",
                f"INSERT INTO {t_a} VALUES (11, 110, 'tx2')",
                "RELEASE SAVEPOINT sp1",
                "COMMIT",
                f"SELECT * FROM {t_a} ORDER BY k",
            ]
        else:
            stmts = setup + [
                f"INSERT INTO {t_a} SELECT k + 10, v, note FROM {t_b} WHERE v IS NOT NULL",
                f"TRUNCATE TABLE {t_b}",
                f"SELECT COUNT(*) FROM {t_a}",
            ]
        return {"mode": "batch_stmts", "stmts": stmts, "sql": " ; ".join(stmts[-2:])}

    # 11. DDL, Views, Constraints, Sequences, UDFs, Triggers, Local Merge Partition Ops
    def gen_ddl_views_schema(self) -> Dict:
        self._ddl_counter += 1
        idx = self._ddl_counter % 5
        variant = self._pick(["alter_table", "views_cte", "udf_func", "trigger_seq", "local_merge_part", "analyze_explain"])
        if variant == "alter_table":
            t = f"fuzz_ddl_t_{idx}"
            stmts = [
                f"DROP TABLE IF EXISTS {t}",
                f"CREATE TABLE {t} (id INT PRIMARY KEY, a INT DEFAULT 5 CHECK (a >= 0), b VARCHAR(20) UNIQUE)",
                f"INSERT INTO {t} (id, b) VALUES (1, 'x'), (2, 'y')",
                f"ALTER TABLE {t} ADD COLUMN c DOUBLE DEFAULT 1.5",
                f"CREATE INDEX idx_{t}_c ON {t} (c)",
                f"UPDATE {t} SET a = a + 10 WHERE id = 1",
                f"ALTER TABLE {t} ALTER COLUMN a DROP DEFAULT",
                f"SELECT * FROM {t} ORDER BY id",
                f"DROP INDEX idx_{t}_c",
                f"ALTER TABLE {t} DROP COLUMN c",
                f"DROP TABLE {t}",
            ]
        elif variant == "views_cte":
            v = f"fuzz_view_{idx}"
            stmts = [
                f"CREATE OR REPLACE VIEW {v} AS SELECT grp, COUNT(*) AS cnt, SUM(val_i) AS sv FROM mt_t1 GROUP BY grp",
                f"SELECT v.grp, v.cnt, a.txt FROM {v} v LEFT JOIN local_t1 a ON v.grp = a.grp ORDER BY v.grp LIMIT 10",
                f"DROP VIEW IF EXISTS {v}",
            ]
        elif variant == "udf_func":
            fn = f"fuzz_fn_{idx}"
            stmts = [
                f"DROP FUNCTION IF EXISTS {fn}",
                f"CREATE FUNCTION {fn}(x INT, y INT) RETURNS INT BEGIN IF x IS NULL THEN RETURN y; ELSE RETURN x * 2 + COALESCE(y, 0); END IF; END",
                f"SELECT id, {fn}(id, grp) FROM local_t1 ORDER BY id LIMIT 10",
                f"DROP FUNCTION IF EXISTS {fn}",
            ]
        elif variant == "trigger_seq":
            seq = f"fuzz_seq_{idx}"
            t = f"fuzz_trg_t_{idx}"
            audit = f"fuzz_trg_log_{idx}"
            trg = f"fuzz_trg_{idx}"
            stmts = [
                f"DROP TRIGGER IF EXISTS {trg}",
                f"DROP TABLE IF EXISTS {t}",
                f"DROP TABLE IF EXISTS {audit}",
                f"DROP SEQUENCE IF EXISTS {seq}",
                f"CREATE SEQUENCE {seq} AS INT START WITH 10 INCREMENT BY 5",
                f"CREATE TABLE {t} (id INT DEFAULT NEXT VALUE FOR {seq}, val INT)",
                f"CREATE TABLE {audit} (ev VARCHAR(16), old_v INT, new_v INT)",
                f"CREATE TRIGGER {trg} AFTER INSERT ON {t} REFERENCING NEW ROW AS nr FOR EACH ROW INSERT INTO {audit} VALUES ('ins', 0, nr.val)",
                f"INSERT INTO {t} (val) VALUES (100), (200)",
                f"SELECT * FROM {t} ORDER BY id",
                f"SELECT * FROM {audit}",
                f"DROP TRIGGER IF EXISTS {trg}",
                f"DROP TABLE IF EXISTS {t}",
                f"DROP TABLE IF EXISTS {audit}",
                f"DROP SEQUENCE IF EXISTS {seq}",
            ]
        elif variant == "local_merge_part":
            mt = f"fuzz_lmt_{idx}"
            p1 = f"fuzz_lp1_{idx}"
            p2 = f"fuzz_lp2_{idx}"
            stmts = [
                f"DROP TABLE IF EXISTS {mt}",
                f"DROP TABLE IF EXISTS {p1}",
                f"DROP TABLE IF EXISTS {p2}",
                f"CREATE MERGE TABLE {mt} (k INT, v VARCHAR(16)) PARTITION BY RANGE ON (k)",
                f"CREATE TABLE {p1} (k INT, v VARCHAR(16))",
                f"CREATE TABLE {p2} (k INT, v VARCHAR(16))",
                f"ALTER TABLE {mt} ADD TABLE {p1} AS PARTITION FROM 0 TO 10",
                f"ALTER TABLE {mt} ADD TABLE {p2} AS PARTITION FROM 11 TO 100 WITH NULL VALUES",
                f"INSERT INTO {mt} VALUES (5, 'lo'), (50, 'hi'), (NULL, 'nil')",
                f"SELECT * FROM {mt} WHERE k IS NULL OR k BETWEEN 4 AND 60 ORDER BY k NULLS FIRST",
                f"ALTER TABLE {mt} DROP TABLE {p1}",
                f"ALTER TABLE {mt} DROP TABLE {p2}",
                f"DROP TABLE {mt}",
                f"DROP TABLE {p1}",
                f"DROP TABLE {p2}",
            ]
        else:
            stmts = [
                "ANALYZE sys.local_t1",
                "ANALYZE sys.local_t2",
                "SELECT * FROM sys.statistics() LIMIT 10",
                "SELECT name, type, query FROM sys.tables WHERE system = FALSE LIMIT 15",
            ]
        return {"mode": "batch_stmts", "stmts": stmts, "sql": stmts[min(1, len(stmts) - 1)]}

    # 12. PREPARE / EXECUTE + Optimizer Pipeline Differential (default_pipe vs minimal_pipe vs no_mitosis_pipe)
    def gen_prepare_optimizer_pipes(self) -> Dict:
        if self.rng.random() < 0.35:
            # Test PREPARE + EXECUTE + EXPLAIN + PLAN
            q_prep = self._pick([
                ("PREPARE SELECT id, grp, val_i FROM mt_t1 WHERE grp = ? AND val_i > ?", "EXEC {id}(1, -100)"),
                ("PREPARE SELECT a.id, COUNT(b.id) FROM local_t1 a LEFT JOIN local_t2 b ON a.id = b.t1_id WHERE a.grp = ? GROUP BY a.id", "EXEC {id}(2)"),
                ("PREPARE SELECT id, amount FROM mt_part_range WHERE id BETWEEN ? AND ?", "EXEC {id}(10, 800)"),
                ("PREPARE SELECT id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) FROM mt_t1 WHERE flag = ?", "EXEC {id}(TRUE)"),
            ])
            return {"mode": "prepare_exec", "prep": q_prep[0], "exec_tpl": q_prep[1], "sql": q_prep[0]}

        # Optimizer pipeline differential oracle on complex analytical query
        sub_gen = self._pick([
            self.gen_dist_merge_join,
            self.gen_dist_agg_grouping,
            self.gen_dist_window_qualify,
            self.gen_correlated_subqueries,
            self.gen_cte_recursive_setops,
        ])
        item = sub_gen()
        sql = item["sql"]
        if self.rng.random() < 0.5:
            # Run optimizer diff directly on distributed Merge Tables too!
            sql = sql.replace("local_t1", "mt_t1").replace("local_t2", "mt_t2").replace("local_part_range", "mt_part_range").replace("local_part_vals", "mt_part_vals")
        alt_pipe = self._pick(["minimal_pipe", "no_mitosis_pipe", "sequential_pipe"])
        return {"mode": "opt_diff", "sql": sql, "alt_pipe": alt_pipe, "ordered": item.get("ordered", False)}

    # 13. TLP (Ternary Logic Partitioning) Oracle (Local + Distributed Merge Tables!)
    def gen_tlp_logic_oracle(self) -> Dict:
        use_dist = self.rng.random() < 0.55
        t1 = "mt_t1" if use_dist else "local_t1"
        t2 = "mt_t2" if use_dist else "local_t2"
        variant = self._pick(["simple_where", "join_where", "distinct_where", "part_where"])
        if variant == "simple_where":
            pred = self._pred("a", "t1")
            q_all = f"SELECT a.id, a.grp, a.val_i, a.txt FROM {t1} a"
            q_part = (
                f"(SELECT a.id, a.grp, a.val_i, a.txt FROM {t1} a WHERE ({pred})) "
                f"UNION ALL "
                f"(SELECT a.id, a.grp, a.val_i, a.txt FROM {t1} a WHERE NOT ({pred})) "
                f"UNION ALL "
                f"(SELECT a.id, a.grp, a.val_i, a.txt FROM {t1} a WHERE ({pred}) IS NULL)"
            )
        elif variant == "join_where":
            pred = self._pred("b", "t2")
            jtype = self._pick(["INNER JOIN", "LEFT OUTER JOIN"])
            q_all = f"SELECT a.id, b.id AS bid, b.score FROM {t1} a {jtype} {t2} b ON a.id = b.t1_id"
            q_part = (
                f"(SELECT a.id, b.id AS bid, b.score FROM {t1} a {jtype} {t2} b ON a.id = b.t1_id WHERE ({pred})) "
                f"UNION ALL "
                f"(SELECT a.id, b.id AS bid, b.score FROM {t1} a {jtype} {t2} b ON a.id = b.t1_id WHERE NOT ({pred})) "
                f"UNION ALL "
                f"(SELECT a.id, b.id AS bid, b.score FROM {t1} a {jtype} {t2} b ON a.id = b.t1_id WHERE ({pred}) IS NULL)"
            )
        elif variant == "distinct_where":
            pred = self._pred("a", "t1")
            q_all = f"SELECT DISTINCT a.grp, a.flag FROM {t1} a"
            q_part = (
                f"SELECT DISTINCT grp, flag FROM ("
                f"  (SELECT a.grp, a.flag FROM {t1} a WHERE ({pred})) "
                f"  UNION ALL "
                f"  (SELECT a.grp, a.flag FROM {t1} a WHERE NOT ({pred})) "
                f"  UNION ALL "
                f"  (SELECT a.grp, a.flag FROM {t1} a WHERE ({pred}) IS NULL)"
                f") AS _u"
            )
        else:
            pt = "mt_part_range" if use_dist else "local_part_range"
            pred = self._pred("p", "part")
            q_all = f"SELECT p.id, p.grp, p.amount FROM {pt} p"
            q_part = (
                f"(SELECT p.id, p.grp, p.amount FROM {pt} p WHERE ({pred})) "
                f"UNION ALL "
                f"(SELECT p.id, p.grp, p.amount FROM {pt} p WHERE NOT ({pred})) "
                f"UNION ALL "
                f"(SELECT p.id, p.grp, p.amount FROM {pt} p WHERE ({pred}) IS NULL)"
            )
        return {"mode": "tlp", "sql": q_all, "sql_part": q_part, "pred": pred}

    # 14. MonetDB Catalog Function & Operator Sweeper (covers monetdb5/modules, gdk_calc, str, mtime, txtsim, inet, json, xml, analytics)
    def gen_catalog_func_sweeper(self) -> Dict:
        batches = [
            # Math & numeric & bit operations across TINYINT/SMALLINT/INT/BIGINT/HUGEINT/REAL/DOUBLE/DECIMAL
            [
                "SELECT sin(val_d), cos(val_d), tan(val_d), asin(0.5), acos(0.5), atan(val_d), atan2(val_d, 2.0), sinh(0.5), cosh(0.5), tanh(0.5), cot(1.0) FROM local_t1 WHERE val_d IS NOT NULL",
                "SELECT exp(1.0), ln(ABS(val_d)+1.0), log(ABS(val_d)+1.0), log10(ABS(val_d)+1.0), log2(ABS(val_d)+1.0), radians(val_d), degrees(val_d), cbrt(val_d) FROM local_t1 WHERE val_d IS NOT NULL",
                "SELECT CAST(12 AS TINYINT) + CAST(3 AS TINYINT), CAST(1000 AS SMALLINT) * CAST(2 AS SMALLINT), CAST(val_i AS HUGEINT) % 7, COALESCE(grp,0) & 3, COALESCE(grp,0) | 4, left_shift(1, 3), right_shift(16, 2) FROM local_t1",
                "SELECT id, val_d, round(val_d, 2), ceil(val_d), floor(val_d), mod(val_i, 3), abs(val_dec) FROM mt_t1",
            ],
            # String, Unicode, PCRE regex, txtsim (Levenshtein, Jaro-Winkler, Qgram, Soundex)
            [
                "SELECT id, trim(txt), ltrim(txt, 'a'), rtrim(txt, 'a'), lpad(COALESCE(txt,''), 10, '*'), rpad(COALESCE(txt,''), 10, '#'), ascii(COALESCE(txt,'A')), code(65), space(3) FROM local_t1",
                "SELECT id, insert(COALESCE(txt,'abc'), 2, 1, 'ZZ'), replace(COALESCE(txt,'alpha'), 'a', 'A'), charindex('a', COALESCE(txt,'')), startswith(COALESCE(txt,''), 'al'), endswith(COALESCE(txt,''), 'a'), contains(COALESCE(txt,''), 'p') FROM local_t1",
                "SELECT id, sys.pcre_imatch(COALESCE(txt,''), 'ALPHA'), sys.pcre_replace(COALESCE(txt,'alpha'), '[aeiou]', '*', 'g'), sys.pcre_replacefirst(COALESCE(txt,'alpha'), 'a', 'X', '') FROM local_t1",
                "SELECT id, sys.levenshtein(COALESCE(txt,''), 'alpha'), sys.dameraulevenshtein(COALESCE(txt,''), 'alpha'), sys.jarowinkler(COALESCE(txt,''), 'alpha'), sys.qgramdistance(COALESCE(txt,''), 'alpha'), sys.soundex(COALESCE(txt,'alpha')) FROM local_t1",
            ],
            # Temporal: DATE, TIME, TIMETZ, TIMESTAMP, TIMESTAMPTZ, INTERVAL YEAR/MONTH/DAY/SECOND
            [
                "SELECT id, dt, ts, EXTRACT(CENTURY FROM dt), EXTRACT(DECADE FROM dt), EXTRACT(QUARTER FROM dt), EXTRACT(WEEK FROM dt), EXTRACT(DOY FROM dt), EXTRACT(EPOCH FROM ts), dayofyear(dt), dayofweek(dt), weekofyear(dt) FROM local_t1 WHERE dt IS NOT NULL",
                "SELECT id, str_to_timestamp('2024-06-15 12:34:56', '%Y-%m-%d %H:%M:%S'), timestamp_to_str(ts, '%Y/%m/%d %H:%M'), str_to_time('12:34:56', '%H:%M:%S'), time_to_str(TIME '12:34:56', '%H:%M') FROM local_t1 WHERE ts IS NOT NULL",
                "SELECT id, date_trunc('year', ts), date_trunc('quarter', ts), date_trunc('month', ts), date_trunc('week', ts), date_trunc('day', ts), date_trunc('hour', ts), date_trunc('minute', ts) FROM local_t1 WHERE ts IS NOT NULL",
                "SELECT DATE '2024-01-31' + INTERVAL '1' MONTH, TIMESTAMP '2024-02-29 23:59:59' - INTERVAL '1' YEAR, TIME '10:00:00' + INTERVAL '90' MINUTE, LOCALTIMESTAMP, CURRENT_DATE, CURRENT_TIME",
            ],
            # JSON, XML, UUID, INET, URL, BLOB, Crypto hashes
            [
                "SELECT json.isvalid('{\"x\":[1,2,3]}'), json.isobject(js), json.isarray(js), json.length(js), json.text(js), json.text(js, ','), json.number(JSON '42.5'), json.integer(JSON '42'), json.filter(js, '$.b'), json.keyarray(js), json.valuearray(js) FROM local_extra WHERE js IS NOT NULL",
                "SELECT xmlelement(name root, xmlattributes(id AS row_id, grp AS g), xmlcomment('c'), xmlpi(name target, 'val'), xmlforest(txt, val_i)) FROM local_t1 WHERE id <= 5",
                "SELECT xmlparse(DOCUMENT '<root><a>1</a><b>2</b></root>' STRIP WHITESPACE), xmlisdocument('<root/>'), xmlvalidate('<a/>', '')",
                "SELECT sys.inet '192.168.1.5/24', sys.broadcast(sys.inet '192.168.1.5/24'), sys.host(sys.inet '192.168.1.5/24'), sys.masklen(sys.inet '192.168.1.5/24'), sys.setmasklen(sys.inet '192.168.1.5/24', 16), sys.netmask(sys.inet '192.168.1.5/24'), sys.hostmask(sys.inet '192.168.1.5/24'), sys.network(sys.inet '192.168.1.5/24'), sys.abbrev(sys.inet '192.168.1.5/24'), sys.isau(sys.inet '192.168.1.5/24')",
                "SELECT sys.getanchor(sys.url 'https://user@host.org:8080/a/b?k=v#frag'), sys.getbasename(sys.url 'https://host.org/a/file.txt'), sys.getcontent(sys.url 'https://host.org/a'), sys.getcontext(sys.url 'https://host.org/a/b'), sys.getdomain(sys.url 'https://sub.host.org/a'), sys.getextension(sys.url 'https://host.org/a/file.txt'), sys.getfile(sys.url 'https://host.org/a/file.txt'), sys.getport(sys.url 'https://host.org:8080/a'), sys.getquery(sys.url 'https://host.org/a?k=v'), sys.getroboturl(sys.url 'https://host.org/a'), sys.getuser(sys.url 'https://user@host.org/a'), sys.isaurl('https://host.org')",
                "SELECT md5('hello'), sha1('hello'), sha256('hello'), sha512('hello'), ripemd160('hello'), sys.uuid(), sys.isauuid('65950c76-a2f6-4543-660a-b849cf5f2453')",
            ],
            # Statistical & Analytics aggregates (stddev, variance, covariance, correlation, quantile, median, prod)
            [
                "SELECT grp, sys.stddev_samp(val_d), sys.stddev_pop(val_d), sys.var_samp(val_d), sys.var_pop(val_d), sys.covar_samp(val_d, CAST(val_i AS DOUBLE)), sys.covar_pop(val_d, CAST(val_i AS DOUBLE)), sys.corr(val_d, CAST(val_i AS DOUBLE)) FROM mt_t1 GROUP BY grp",
                "SELECT grp, sys.median(val_d), sys.median_avg(val_d), sys.quantile(val_d, 0.25), sys.quantile_avg(val_d, 0.75), prod(COALESCE(grp, 1)), sys.group_concat(txt, ';') FROM mt_t1 GROUP BY grp",
                "SELECT id, grp, sys.stddev_samp(val_d) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), sys.covar_pop(val_d, CAST(val_i AS DOUBLE)) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM mt_t1",
            ],
        ]
        stmts = self._pick(batches)
        return {"mode": "batch_stmts", "stmts": stmts, "sql": stmts[0]}

    # 15. Storage, Indexes (IMPRINTS, ORDERIDX), COPY/CSV/JSON loader, Catalog/Dump/Information Schema, Optimizer Diagnostics
    def gen_storage_copy_sysviews(self) -> Dict:
        self._ddl_counter += 1
        idx = self._ddl_counter % 4
        batches = [
            # IMPRINTS & ORDERED INDEX + storage inspection (note: ANALYZE after CREATE ORDERED INDEX triggers Bug #1 hang; tested separately)
            [
                f"DROP TABLE IF EXISTS fuzz_idx_t_{idx}",
                f"CREATE TABLE fuzz_idx_t_{idx} (k INT, v BIGINT, d DOUBLE, s VARCHAR(32))",
                f"INSERT INTO fuzz_idx_t_{idx} SELECT value, value * 100, CAST(value AS DOUBLE) / 3.0, 'row_' || CAST(value AS VARCHAR(16)) FROM sys.generate_series(1, 300)",
                f"CREATE IMPRINTS INDEX imp_{idx} ON fuzz_idx_t_{idx} (v)",
                f"CREATE ORDERED INDEX ord_{idx} ON fuzz_idx_t_{idx} (d)",
                f"SELECT COUNT(*), MIN(v), MAX(d) FROM fuzz_idx_t_{idx} WHERE v BETWEEN 5000 AND 15000 AND d > 20.0",
                f"SELECT * FROM sys.storage('sys', 'fuzz_idx_t_{idx}') LIMIT 10",
                f"DROP INDEX imp_{idx}",
                f"DROP INDEX ord_{idx}",
                f"ANALYZE sys.fuzz_idx_t_{idx}",
                f"DROP TABLE fuzz_idx_t_{idx}",
            ],
            # System catalog, dump, describe, information_schema, optimizers, sessions, querylog, tracelog
            [
                "SELECT * FROM sys.dump_tables LIMIT 30",
                "SELECT * FROM sys.describe_tables LIMIT 30",
                "SELECT * FROM sys.describe_views LIMIT 30",
                "SELECT * FROM sys.describe_functions LIMIT 30",
                "SELECT * FROM information_schema.tables LIMIT 20",
                "SELECT * FROM information_schema.columns LIMIT 20",
                "SELECT * FROM information_schema.views LIMIT 20",
                "SELECT * FROM information_schema.routines LIMIT 20",
                "SELECT * FROM sys.optimizers()",
                "SELECT * FROM sys.env() LIMIT 20",
                "SELECT * FROM sys.sessions",
                "SELECT * FROM sys.queue() LIMIT 20",
                "SELECT * FROM sys.storage() LIMIT 20",
                "SELECT * FROM sys.storagemodel LIMIT 20",
                "SELECT * FROM sys.rejects LIMIT 10",
            ],
            # EXPLAIN / EXPLAIN PHYSICAL / TRACE / Optimizer pipelines / SAMPLE / Temporary Tables
            [
                "EXPLAIN PHYSICAL SELECT a.grp, COUNT(b.id), SUM(a.val_i) FROM mt_t1 a LEFT JOIN mt_t2 b ON a.id = b.t1_id GROUP BY ROLLUP(a.grp)",
                "EXPLAIN SELECT a.id, l.score FROM mt_t1 a LEFT JOIN LATERAL (SELECT MAX(b.score) AS score FROM mt_t2 b WHERE b.grp = a.grp) AS l ON TRUE",
                "TRACE SELECT a.grp, SUM(a.val_i) FROM mt_t1 a GROUP BY a.grp",
                "SELECT * FROM sys.tracelog() LIMIT 15",
                "SELECT * FROM local_t1 SAMPLE 5 SEED 42",
                "SELECT * FROM mt_t1 SAMPLE 0.5 SEED 7",
                "CREATE LOCAL TEMP TABLE IF NOT EXISTS tmp_fuzz_1 (a INT, b VARCHAR(16)) ON COMMIT PRESERVE ROWS",
                "DELETE FROM tmp_fuzz_1",
                "INSERT INTO tmp_fuzz_1 VALUES (1, 'a'), (2, 'b'), (NULL, NULL)",
                "SELECT t.a, m.txt FROM tmp_fuzz_1 t FULL OUTER JOIN mt_t1 m ON t.a = m.id ORDER BY 1 NULLS FIRST LIMIT 15",
            ],
            # Schema, Role, User/Grant inspection, Comment, Table Cloning, Remote DDL + COPY INTO FROM STDIN-equivalent VALUES/CSV string
            [
                f"DROP TABLE IF EXISTS fuzz_clone_{idx}",
                f"CREATE TABLE fuzz_clone_{idx} AS SELECT * FROM mt_t1 WITH DATA",
                f"COMMENT ON TABLE fuzz_clone_{idx} IS 'fuzz test table'",
                f"ALTER TABLE fuzz_clone_{idx} SET READ ONLY",
                f"SELECT COUNT(*), SUM(val_i) FROM fuzz_clone_{idx}",
                f"ALTER TABLE fuzz_clone_{idx} SET READ WRITE",
                f"UPDATE fuzz_clone_{idx} SET val_i = COALESCE(val_i, 0) + 1 WHERE grp IN (1, 4)",
                f"DELETE FROM fuzz_clone_{idx} WHERE flag IS NULL",
                f"DROP TABLE fuzz_clone_{idx}",
            ],
        ]
        stmts = self._pick(batches)
        return {"mode": "batch_stmts", "stmts": stmts, "sql": stmts[0]}

    # 16. Deep Nested Random SQL AST Generator (MonetDB-valid deep trees targeting parser, binder, rel_optimizer, rel_bin)
    def gen_deep_nested_ast(self) -> Dict:
        t1 = self._pick(["local_t1", "mt_t1"])
        t2 = self._pick(["local_t2", "mt_t2"])
        pr = self._pick(["local_part_range", "mt_part_range"])
        pv = self._pick(["local_part_vals", "mt_part_vals"])

        variant = self._pick(["deep_subq_chain", "multi_join_window_rollup", "cte_setop_lateral", "deep_case_pred"])
        if variant == "deep_subq_chain":
            sql = (
                f"SELECT q3.grp, COUNT(*) AS cnt, SUM(q3.s_val) AS tot, MAX(q3.rk) AS max_rk "
                f"FROM ("
                f"  SELECT q2.id, q2.grp, q2.s_val, "
                f"         DENSE_RANK() OVER (PARTITION BY q2.grp ORDER BY q2.s_val DESC NULLS LAST) AS rk "
                f"  FROM ("
                f"    SELECT q1.id, q1.grp, COALESCE(q1.val_i, 0) + COALESCE(b.id, 0) AS s_val "
                f"    FROM (SELECT id, grp, val_i, flag FROM {t1} WHERE {self._pred(t1, 't1')}) AS q1 "
                f"    LEFT OUTER JOIN {t2} b ON q1.id = b.t1_id AND b.score IS NOT NULL"
                f"  ) AS q2 "
                f"  WHERE EXISTS (SELECT 1 FROM {pv} p WHERE p.grp IS NOT DISTINCT FROM q2.grp)"
                f") AS q3 "
                f"GROUP BY ROLLUP(q3.grp) "
                f"HAVING COUNT(*) >= 1 "
                f"ORDER BY q3.grp NULLS FIRST LIMIT 20"
            )
        elif variant == "multi_join_window_rollup":
            sql = (
                f"SELECT a.id, a.grp, b.score, r.amount, v.label, "
                f"SUM(a.val_i) OVER (PARTITION BY a.grp ORDER BY a.id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE NO OTHERS) AS win_s, "
                f"CASE WHEN a.flag = TRUE THEN CAST(a.val_dec AS DOUBLE) ELSE COALESCE(b.score, -0.0) END AS eff "
                f"FROM {t1} a "
                f"LEFT JOIN {t2} b ON a.id = b.t1_id "
                f"LEFT JOIN {pr} r ON a.grp = r.grp AND r.id <= 1000 "
                f"LEFT JOIN {pv} v ON a.grp = v.grp "
                f"WHERE {self._pred('a', 't1')} "
                f"ORDER BY a.id ASC NULLS LAST, b.id ASC NULLS FIRST LIMIT 25"
            )
        elif variant == "cte_setop_lateral":
            sql = (
                f"WITH base AS ("
                f"  (SELECT id, grp, CAST(val_d AS DOUBLE) AS m FROM {t1}) "
                f"  UNION ALL "
                f"  (SELECT id, grp, CAST(amount AS DOUBLE) AS m FROM {pr})"
                f"), "
                f"agg AS ("
                f"  SELECT grp, COUNT(*) AS c, AVG(m) AS avg_m, MAX(m) AS max_m FROM base GROUP BY grp"
                f") "
                f"SELECT ag.grp, ag.c, ag.avg_m, l.top_tag "
                f"FROM agg ag "
                f"LEFT JOIN LATERAL ("
                f"  SELECT b.tag AS top_tag FROM {t2} b WHERE b.grp IS NOT DISTINCT FROM ag.grp ORDER BY b.score DESC NULLS LAST LIMIT 1"
                f") AS l ON TRUE "
                f"ORDER BY ag.grp NULLS FIRST"
            )
        else:
            sql = (
                f"SELECT a.id, "
                f"CASE WHEN a.grp IN (SELECT p.grp FROM {pv} p WHERE p.amount IS NOT NULL) "
                f"     THEN CASE WHEN a.val_i > 0 THEN 'pos_in' WHEN a.val_i < 0 THEN 'neg_in' ELSE 'zero_in' END "
                f"     WHEN EXISTS (SELECT 1 FROM {t2} b WHERE b.t1_id = a.id) THEN 'has_t2' "
                f"     ELSE COALESCE(a.txt, 'fallback') END AS bucket, "
                f"NULLIF(a.val_d, -0.0) AS nz_d, "
                f"(SELECT COUNT(*) FROM {pr} r WHERE r.grp = a.grp) AS range_hits "
                f"FROM {t1} a WHERE {self._pred('a', 't1')}"
            )
        # If query used local_* tables, also run Distributed Differential Oracle!
        if "local_" in sql and "mt_" not in sql:
            return {"mode": "dist_diff", "sql": sql, "ordered": "LIMIT" in sql}
        return {"mode": "exec_single", "sql": sql}

    def generate(self, arm: str) -> Dict:
        dispatch = {
            "dist_merge_join": self.gen_dist_merge_join,
            "dist_agg_grouping": self.gen_dist_agg_grouping,
            "dist_window_qualify": self.gen_dist_window_qualify,
            "dist_partition_pruning": self.gen_dist_partition_pruning,
            "lateral_table_funcs": self.gen_lateral_table_funcs,
            "cte_recursive_setops": self.gen_cte_recursive_setops,
            "correlated_subqueries": self.gen_correlated_subqueries,
            "case_cast_coercion": self.gen_case_cast_coercion,
            "rich_types_funcs": self.gen_rich_types_funcs,
            "dml_merge_tx": self.gen_dml_merge_tx,
            "ddl_views_schema": self.gen_ddl_views_schema,
            "prepare_optimizer_pipes": self.gen_prepare_optimizer_pipes,
            "tlp_logic_oracle": self.gen_tlp_logic_oracle,
            "catalog_func_sweeper": self.gen_catalog_func_sweeper,
            "storage_copy_sysviews": self.gen_storage_copy_sysviews,
            "deep_nested_ast": self.gen_deep_nested_ast,
        }
        fn = dispatch.get(arm, self.gen_dist_merge_join)
        return fn()
