"""Serving layer (R9): run the analytical queries in project/queries/ and validate them.

The SQL lives in queries/*.sql; this module only executes it, formats results, runs EXPLAIN,
and reconciles query totals with the fact table so that a join that inflates or drops rows
fails loudly (`cfpb-pipeline validate-analytics`, exit 1).
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

from .config import PROJECT_ROOT
from .quality import CheckResult, save_results

log = logging.getLogger(__name__)

QUERY_DIR = PROJECT_ROOT / "queries"


class AnalyticsError(RuntimeError):
    """A query failed or its result does not reconcile with the fact table."""


def query_files(query_dir: Path = QUERY_DIR) -> list[Path]:
    return sorted(query_dir.glob("[0-9][0-9]_*.sql"))


def resolve_query(name: str, query_dir: Path = QUERY_DIR) -> Path:
    """Accept '01', '01_monthly_fraud_complaint_trends' or a file name."""
    matches = [p for p in query_files(query_dir) if p.stem == name or p.stem.startswith(name + "_") or p.name == name]
    if len(matches) != 1:
        raise AnalyticsError(f"query {name!r} matches {[p.name for p in matches] or 'nothing'} in {query_dir}")
    return matches[0]


def run_query(con: duckdb.DuckDBPyConnection, path: Path) -> tuple[list[str], list[tuple[Any, ...]]]:
    rel = con.execute(path.read_text(encoding="utf-8"))
    return [d[0] for d in rel.description], rel.fetchall()


def explain(con: duckdb.DuckDBPyConnection, path: Path, analyze: bool = False) -> str:
    sql = path.read_text(encoding="utf-8")
    rows = con.execute(("EXPLAIN ANALYZE " if analyze else "EXPLAIN ") + sql).fetchall()
    return "\n".join(r[-1] for r in rows)


def format_table(columns: list[str], rows: list[tuple[Any, ...]], limit: int | None = None) -> str:
    shown = rows if limit is None else rows[:limit]
    cells = [[("" if v is None else str(v)) for v in r] for r in shown]
    widths = [max([len(c)] + [len(r[i]) for r in cells]) for i, c in enumerate(columns)]
    line = " | ".join(c.ljust(w) for c, w in zip(columns, widths))
    out = [line, "-|-".join("-" * w for w in widths)]
    out += [" | ".join(v.ljust(w) for v, w in zip(r, widths)) for r in cells]
    if limit is not None and len(rows) > limit:
        out.append(f"... {len(rows) - limit} more rows")
    return "\n".join(out)


def _rows_as_dicts(columns, rows):
    return [dict(zip(columns, r)) for r in rows]


def validate_analytics(con: duckdb.DuckDBPyConnection, query_dir: Path = QUERY_DIR) -> list[CheckResult]:
    """Run every query and reconcile its totals with independent counts on the fact table."""
    results: list[CheckResult] = []

    def check(name: str, ok: bool, detail: str, failing: int = 1) -> None:
        results.append(CheckResult(name, "analytics", ok, 0 if ok else failing, ("ok - " if ok else "") + detail))

    fact_rows, fact_ids = con.execute(
        "SELECT count(*), count(DISTINCT complaint_id) FROM marts.fact_complaint").fetchone()
    core_rows = con.execute("SELECT count(*) FROM core.complaints").fetchone()[0]
    check("fact_matches_core", fact_rows == fact_ids == core_rows,
          f"fact rows {fact_rows}, distinct ids {fact_ids}, core rows {core_rows}")
    fraud_or_dispute = con.execute(
        """SELECT count(*) FROM marts.fact_complaint f JOIN marts.dim_product_issue p USING (product_issue_key)
           WHERE p.fraud_indicator_category <> 'Other / not fraud-related'""").fetchone()[0]
    fraud_related = con.execute(
        """SELECT count(*) FROM marts.fact_complaint f JOIN marts.dim_product_issue p USING (product_issue_key)
           WHERE p.is_fraud_related""").fetchone()[0]

    files = {p.name[:2]: p for p in query_files(query_dir)}
    for required in ("01", "02", "03"):
        if required not in files:
            check(f"query_{required}_exists", False, f"queries/{required}_*.sql is missing")
    if "01" in files:
        cols, rows = run_query(con, files["01"])
        d = _rows_as_dicts(cols, rows)
        total = sum(r["complaints"] for r in d)
        check("q1_reconciles", bool(rows) and total == fraud_or_dispute,
              f"Q1 sums to {total} complaints = {fraud_or_dispute} non-'Other' complaints in the fact table")
        keys = {(r["received_month"], r["product"], r["fraud_indicator_category"]) for r in d}
        check("q1_one_row_per_cell", len(keys) == len(d), f"{len(d)} rows, {len(keys)} distinct cells")
        bad_share = [r for r in d if r["share_of_product_pct"] is not None and not 0 <= r["share_of_product_pct"] <= 100]
        check("q1_shares_valid", not bad_share, "share_of_product_pct within 0..100")
    if "02" in files:
        con.execute("SET VARIABLE min_complaints = 1")
        con.execute("SET VARIABLE top_n = 1000000")
        try:
            cols, rows = run_query(con, files["02"])
        finally:
            con.execute("RESET VARIABLE min_complaints")
            con.execute("RESET VARIABLE top_n")
        d = _rows_as_dicts(cols, rows)
        for entity_type in ("company", "state"):
            part = [r for r in d if r["entity_type"] == entity_type]
            tot = sum(r["all_complaints"] for r in part)
            fr = sum(r["fraud_related_complaints"] for r in part)
            check(f"q2_{entity_type}_no_inflation", tot == fact_rows and fr == fraud_related,
                  f"{entity_type} rows sum to {tot} complaints ({fr} fraud-related) vs fact {fact_rows} ({fraud_related})")
        nulls = [r for r in d if r["entity"] is None]
        check("q2_no_null_entities", not nulls, "every entity labelled (missing state = 'Not provided')")
        cols, rows = run_query(con, files["02"])  # default thresholds (min 100 complaints, top 10)
        eligible = con.execute(
            """SELECT least(10, count(*) FILTER (WHERE kind = 'company')) + least(10, count(*) FILTER (WHERE kind = 'state'))
               FROM (SELECT 'company' AS kind FROM marts.fact_complaint GROUP BY company_key HAVING count(*) >= 100
                     UNION ALL
                     SELECT 'state' FROM marts.fact_complaint GROUP BY geography_key HAVING count(*) >= 100)"""
        ).fetchone()[0]
        check("q2_default_ranking_size", len(rows) == eligible,
              f"{len(rows)} ranked rows with default thresholds = {eligible} eligible (>= 100 complaints, top 10 per type)")
    if "03" in files:
        cols, rows = run_query(con, files["03"])
        d = _rows_as_dicts(cols, rows)
        grand = [r for r in d if r["fraud_indicator_category"] == "ALL CATEGORIES"]
        ok = len(grand) == 1 and grand[0]["complaints"] == fact_rows
        check("q3_grand_total_reconciles", ok, f"grand total {grand[0]['complaints'] if grand else None} = fact {fact_rows}")
        cells = [r for r in d if r["product"] != "ALL PRODUCTS"]
        check("q3_cells_sum_to_total", sum(r["complaints"] for r in cells) == fact_rows,
              "category x product cells sum to the fact total")
        parts_ok = all(r["complaints"] == r["closed_with_explanation"] + r["closed_with_monetary_relief"]
                       + r["closed_with_non_monetary_relief"] + r["in_progress"] + r["untimely_response"] for r in d)
        check("q3_response_categories_complete", parts_ok, "the 5 response categories add up to complaints")
    return results


def run_validation(con: duckdb.DuckDBPyConnection, query_dir: Path = QUERY_DIR) -> list[CheckResult]:
    results = validate_analytics(con, query_dir)
    for r in results:
        (log.info if r.passed else log.error)("analytics %s %-34s %s", "PASS" if r.passed else "FAIL", r.name, r.detail)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    con.execute("BEGIN TRANSACTION")
    save_results(con, f"analytics@{now:%Y%m%dT%H%M%S%fZ}", results, now)
    con.execute("COMMIT")
    failed = [r for r in results if not r.passed]
    if failed:
        raise AnalyticsError("; ".join(f"{r.name}: {r.detail}" for r in failed))
    return results
