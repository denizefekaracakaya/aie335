"""Data quality checks (R4).

Each check is a SQL query that returns the number of failing rows plus up to five example
values. Checks run in two places:

* staging gate  - inside the load transaction, on TEMP table stg_complaints, BEFORE core is
                  touched. Any failure rolls the transaction back.
* core          - after the merge (still inside the transaction) and on demand with
                  `cfpb-pipeline quality`, on core.complaints.

A failed check is logged at ERROR level, stored in ops.quality_results and makes the command
exit with a non-zero code. No check has a tolerance: one bad row fails it.
"""

from __future__ import annotations

import logging
import tomllib
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb

from .config import DEFAULT_ACCEPTED_VALUES_FILE, ConfigError

log = logging.getLogger(__name__)

REQUIRED_FIELDS = (
    "complaint_id", "date_received", "date_sent_to_company", "product", "sub_product",
    "issue", "company", "company_response", "timely", "submitted_via",
)  # nullable in the source: sub_issue (40,072 nulls), state (3,078 nulls)

FRESHNESS_MAX_LAG_DAYS = 3  # newest complaint must be at most this many days before window end


class QualityError(RuntimeError):
    """One or more data quality checks failed."""

    def __init__(self, results: list["CheckResult"]):
        self.results = results
        failed = [r for r in results if not r.passed]
        super().__init__("; ".join(f"{r.name}: {r.detail}" for r in failed))


@dataclass(frozen=True)
class CheckResult:
    name: str
    stage: str
    passed: bool
    failing_rows: int
    detail: str


@dataclass(frozen=True)
class AcceptedValues:
    products: tuple[str, ...]
    timely: tuple[str, ...]
    company_response: tuple[str, ...]
    submitted_via: tuple[str, ...]
    state: tuple[str, ...]

    @classmethod
    def load(cls, products: tuple[str, ...], path: Path = DEFAULT_ACCEPTED_VALUES_FILE) -> "AcceptedValues":
        try:
            data = tomllib.loads(path.read_text(encoding="utf-8"))
            return cls(
                products=tuple(products),
                timely=tuple(data["timely"]),
                company_response=tuple(data["company_response"]),
                submitted_via=tuple(data["submitted_via"]),
                state=tuple(data["state"]),
            )
        except (OSError, KeyError, tomllib.TOMLDecodeError) as exc:
            raise ConfigError(f"invalid accepted-values file {path}: {exc}") from exc


@dataclass(frozen=True)
class CheckContext:
    window_start: date  # inclusive, UTC day
    window_end: date  # inclusive, UTC day
    scope_start: date  # configs/scope.toml start_date
    accepted: AcceptedValues
    expected_rows: int | None = None  # manifest record count (staging) / reconciled count (core)


def _check(
    con: duckdb.DuckDBPyConnection, name: str, stage: str, failing_sql: str, params: dict | None, what: str
) -> CheckResult:
    """`failing_sql` must return one row: (failing_count, list_of_examples)."""
    count, examples = con.execute(failing_sql, params or {}).fetchone()
    count = int(count or 0)
    examples = [e for e in (examples or [])][:5]
    if count == 0:
        detail = f"ok - {what}"
    else:
        detail = f"{count} rows violate: {what}; examples: {examples}"
    return CheckResult(name=name, stage=stage, passed=count == 0, failing_rows=count, detail=detail)


def run_checks(con: duckdb.DuckDBPyConnection, relation: str, stage: str, ctx: CheckContext) -> list[CheckResult]:
    """Run every check against `relation` (stg_complaints or core.complaints)."""
    a = ctx.accepted
    lo = ctx.window_start
    hi_exclusive = ctx.window_end + timedelta(days=1)
    tomorrow = datetime.now(timezone.utc).date() + timedelta(days=1)
    in_window = f"date_received >= DATE '{lo}' AND date_received < DATE '{hi_exclusive}'"
    is_staging = relation == "stg_complaints"
    # In staging the raw string is available, so an unparseable date is visible as (raw NOT NULL, parsed NULL).
    unparsed = (
        "(date_received IS NULL OR (date_sent_to_company IS NULL AND date_sent_to_company_raw IS NOT NULL))"
        if is_staging else "date_received IS NULL"
    )
    scope_rel = relation if is_staging else f"(SELECT * FROM {relation} WHERE {in_window})"

    results = [
        _check(con, "complaint_id_not_null", stage,
               f"SELECT count(*), list(raw) FROM (SELECT {'raw_file' if is_staging else 'NULL'} AS raw "
               f"FROM {relation} WHERE complaint_id IS NULL OR complaint_id = '')",
               None, "complaint_id is present"),
        _check(con, "complaint_id_unique", stage,
               f"SELECT coalesce(sum(n - 1), 0), list(complaint_id) FROM "
               f"(SELECT complaint_id, count(*) AS n FROM {relation} GROUP BY 1 HAVING count(*) > 1)",
               None, "each complaint_id occurs once"),
        _check(con, "complaint_id_numeric", stage,
               f"SELECT count(*), list(complaint_id) FROM {relation} "
               f"WHERE NOT regexp_full_match(complaint_id, '[0-9]+')",
               None, "complaint_id consists of digits"),
        _check(con, "dates_valid", stage,
               f"SELECT count(*), list(complaint_id) FROM {relation} WHERE {unparsed}",
               None, "date_received / date_sent_to_company parse as ISO-8601 UTC timestamps"),
        (_check(con, "date_received_in_window", stage,
                f"SELECT count(*), list(complaint_id || ':' || coalesce(CAST(date_received AS VARCHAR), 'NULL')) "
                f"FROM {relation} WHERE date_received IS NULL OR NOT ({in_window})",
                None, f"date_received within the snapshot window {lo}..{ctx.window_end} (UTC)")
         if is_staging else
         _check(con, "date_received_in_scope", stage,
                f"SELECT count(*), list(complaint_id || ':' || coalesce(CAST(date_received AS VARCHAR), 'NULL')) "
                f"FROM {relation} WHERE date_received IS NULL OR date_received < DATE '{ctx.scope_start}' "
                f"OR date_received >= DATE '{tomorrow}'",
                None, f"date_received between the scope start {ctx.scope_start} and today (UTC)")),
        _check(con, "date_order", stage,
               f"SELECT count(*), list(complaint_id) FROM {relation} WHERE date_sent_to_company < date_received",
               None, "date_sent_to_company is not before date_received"),
        _check(con, "required_fields_present", stage,
               "SELECT count(*), list(complaint_id) FROM " + relation + " WHERE "
               + " OR ".join(f"{f} IS NULL OR CAST({f} AS VARCHAR) = ''" for f in REQUIRED_FIELDS),
               None, f"{', '.join(REQUIRED_FIELDS)} are non-empty"),
        _check(con, "accepted_values", stage,
               f"""SELECT count(*), list(complaint_id || ' ' || bad) FROM (
                     SELECT complaint_id, concat_ws(',',
                       CASE WHEN product NOT IN (SELECT unnest($products)) THEN 'product=' || product END,
                       CASE WHEN timely NOT IN (SELECT unnest($timely)) THEN 'timely=' || timely END,
                       CASE WHEN company_response NOT IN (SELECT unnest($company_response))
                            THEN 'company_response=' || company_response END,
                       CASE WHEN submitted_via NOT IN (SELECT unnest($submitted_via))
                            THEN 'submitted_via=' || submitted_via END,
                       CASE WHEN state IS NOT NULL AND state NOT IN (SELECT unnest($state))
                            THEN 'state=' || state END) AS bad
                     FROM {relation}) WHERE bad <> ''""",
               {"products": list(a.products), "timely": list(a.timely),
                "company_response": list(a.company_response), "submitted_via": list(a.submitted_via),
                "state": list(a.state)},
               "product, timely, company_response, submitted_via, state are in configs/accepted_values.toml"),
    ]

    if ctx.expected_rows is not None:
        actual = con.execute(f"SELECT count(*) FROM {scope_rel}").fetchone()[0]
        diff = abs(actual - ctx.expected_rows)
        results.append(CheckResult(
            name="manifest_count_consistency", stage=stage, passed=diff == 0, failing_rows=diff,
            detail=(f"ok - {actual} rows = expected {ctx.expected_rows}" if diff == 0 else
                    f"{actual} rows but expected {ctx.expected_rows} (difference {diff})"),
        ))

    newest = con.execute(f"SELECT max(date_received) FROM {scope_rel}").fetchone()[0]
    min_newest = ctx.window_end - timedelta(days=FRESHNESS_MAX_LAG_DAYS)
    fresh = newest is not None and newest.date() >= min_newest
    results.append(CheckResult(
        name="freshness", stage=stage, passed=fresh, failing_rows=0 if fresh else 1,
        detail=(f"ok - newest date_received {newest} >= {min_newest}" if fresh else
                f"newest date_received {newest} is older than {min_newest} "
                f"(window end {ctx.window_end} minus {FRESHNESS_MAX_LAG_DAYS} days)"),
    ))
    return results


def log_results(results: list[CheckResult]) -> None:
    for r in results:
        if r.passed:
            log.info("quality %-7s PASS %-28s %s", r.stage, r.name, r.detail)
        else:
            log.error("quality %-7s FAIL %-28s %s", r.stage, r.name, r.detail)


def save_results(con: duckdb.DuckDBPyConnection, check_run_id: str, results: list[CheckResult], checked_at) -> None:
    con.executemany(
        "INSERT INTO ops.quality_results VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(check_run_id, r.stage, r.name, r.passed, r.failing_rows, r.detail, checked_at) for r in results],
    )
