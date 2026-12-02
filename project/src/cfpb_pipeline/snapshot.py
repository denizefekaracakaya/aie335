"""Full-snapshot loading with deduplication (R3).

One load = one DuckDB transaction:

    BEGIN
      stage raw pages -> TEMP stg_complaints (content hash computed here)
      staging quality gate (R4)                 -- any failure: ROLLBACK
      classify: new / changed / unchanged / absent
      UPDATE changed rows, INSERT new rows      -- unchanged rows are not touched
      core quality checks                       -- any failure: ROLLBACK
      INSERT ops.snapshot_runs (status=success) + ops.quality_results
    COMMIT

core.complaints is therefore never visible in a half-loaded state, and a success row exists only
for a load whose data was committed. After a ROLLBACK a separate small transaction records the
attempt as status=failed (with its check results) for diagnosis; it never touches core.

Complaints that are in core but absent from a snapshot are COUNTED (absent_from_snapshot), never
deleted: the CFPB does not document deletions, and a complaint missing from one response is not
proof that it was withdrawn.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

import duckdb

from . import quality
from .config import Scope
from .database import init_schema, stage_pages
from .manifest import MANIFEST_NAME, SUCCESS, Manifest
from .raw_storage import sha256_file

log = logging.getLogger(__name__)


class LoadError(RuntimeError):
    """The snapshot cannot be loaded (invalid manifest, corrupt raw file, bad arguments)."""


@dataclass(frozen=True)
class LoadResult:
    load_id: str
    run_id: str
    status: str  # success | skipped
    window_start: date
    window_end: date
    staged_rows: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    absent_from_snapshot: int = 0
    core_rows_after: int = 0


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


# -- finding and validating raw snapshots ---------------------------------------------------------
def list_runs(raw_dir: Path) -> list[tuple[Path, Manifest]]:
    """All extraction runs in the raw zone, oldest first (run ids sort chronologically)."""
    runs = []
    for path in raw_dir.glob(f"extract_date=*/run_id=*/{MANIFEST_NAME}"):
        try:
            runs.append((path.parent, Manifest.read(path)))
        except (ValueError, TypeError) as exc:
            log.warning("ignoring unreadable manifest %s: %s", path, exc)
    return sorted(runs, key=lambda r: r[1].run_id)


def find_run(raw_dir: Path, run_id: str | None) -> Path:
    """The run folder for `run_id`, or the newest successful run when run_id is None."""
    runs = list_runs(raw_dir)
    if run_id:
        for path, manifest in runs:
            if manifest.run_id == run_id:
                return path
        raise LoadError(f"no extraction run {run_id!r} under {raw_dir}")
    successful = [path for path, m in runs if m.status == SUCCESS]
    if not successful:
        raise LoadError(f"no successful extraction run under {raw_dir}; run `cfpb-pipeline extract` first")
    return successful[-1]


def validate_manifest(run_path: Path, scope: Scope, verify_checksums: bool = True) -> Manifest:
    """Refuse anything that is not a complete, verified, untampered snapshot of this scope."""
    manifest_path = run_path / MANIFEST_NAME
    if not manifest_path.is_file():
        raise LoadError(f"missing manifest: {manifest_path}")
    m = Manifest.read(manifest_path)
    problems = []
    if m.status != SUCCESS:
        problems.append(f"status is {m.status!r}, only 'success' runs are loadable")
    if m.count_match is not True:
        problems.append("count_match is not true")
    if m.scope_name != scope.name:
        problems.append(f"scope {m.scope_name!r} differs from configured scope {scope.name!r}")
    if not m.pages:
        problems.append("manifest lists no pages")
    if sum(p.records for p in m.pages) != m.record_count:
        problems.append("page record counts do not add up to record_count")
    if m.record_count != m.expected_count:
        problems.append(f"record_count {m.record_count} != expected_count {m.expected_count}")
    for p in m.pages:
        f = run_path / p.file
        if not f.is_file():
            if (run_path / (p.file + ".gz")).is_file():
                problems.append(f"{p.file} was compressed by the retention policy; restore it first with "
                                f"`cfpb-pipeline retention --restore {m.run_id}`")
                break
            problems.append(f"missing raw page {p.file}")
        elif f.stat().st_size != p.bytes:
            problems.append(f"{p.file}: size {f.stat().st_size} != manifest {p.bytes}")
        elif verify_checksums and sha256_file(f) != p.sha256:
            problems.append(f"{p.file}: sha256 does not match the manifest")
    if problems:
        raise LoadError(f"run {m.run_id} is not loadable: " + "; ".join(problems[:10]))
    return m


# -- loading ----------------------------------------------------------------------------------------
MERGE_COUNTS_SQL = """
SELECT
    count(*) FILTER (WHERE c.complaint_id IS NULL)                                   AS new_rows,
    count(*) FILTER (WHERE c.complaint_id IS NOT NULL AND c.content_hash <> s.content_hash) AS changed_rows,
    count(*) FILTER (WHERE c.content_hash = s.content_hash)                         AS unchanged_rows
FROM stg_complaints s LEFT JOIN core.complaints c USING (complaint_id)
"""

UPDATE_SQL = """
UPDATE core.complaints AS c SET
    date_received = s.date_received, date_sent_to_company = s.date_sent_to_company,
    product = s.product, sub_product = s.sub_product, issue = s.issue, sub_issue = s.sub_issue,
    company = s.company, state = s.state, company_response = s.company_response,
    timely = s.timely, submitted_via = s.submitted_via,
    content_hash = s.content_hash, last_changed_run_id = $run_id, last_changed_at = $now
FROM stg_complaints s
WHERE c.complaint_id = s.complaint_id AND c.content_hash <> s.content_hash
"""

INSERT_SQL = """
INSERT INTO core.complaints
SELECT s.complaint_id, s.date_received, s.date_sent_to_company, s.product, s.sub_product, s.issue,
       s.sub_issue, s.company, s.state, s.company_response, s.timely, s.submitted_via, s.content_hash,
       $run_id, $run_id, $now, $now
FROM stg_complaints s
WHERE NOT EXISTS (SELECT 1 FROM core.complaints c WHERE c.complaint_id = s.complaint_id)
"""


def _record_failure(con, load_id, m: Manifest | None, run_id, mode, lo, hi, started, error, results) -> None:
    try:
        con.execute("BEGIN TRANSACTION")
        con.execute(
            """INSERT INTO ops.snapshot_runs (load_id, run_id, status, snapshot_type, load_mode, scope_name,
                   window_start, window_end, manifest_path, manifest_record_count, started_at, finished_at, error)
               VALUES (?, ?, 'failed', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            [load_id, run_id, m.snapshot_type if m else None, mode, m.scope_name if m else None, lo, hi,
             None, m.record_count if m else None, started, _utc_now(), error[:2000]],
        )
        if results:
            quality.save_results(con, load_id, results, _utc_now())
        con.execute("COMMIT")
    except duckdb.Error as exc:  # never hide the original failure
        con.execute("ROLLBACK")
        log.error("could not record the failed load in ops.snapshot_runs: %s", exc)


def load_snapshot(
    con: duckdb.DuckDBPyConnection,
    run_path: Path,
    scope: Scope,
    accepted: quality.AcceptedValues,
    *,
    since: date | None = None,
    reprocess: bool = False,
    allow_older: bool = False,
    now: Callable[[], datetime] = _utc_now,
    _fail_after_update: bool = False,  # test hook: simulate a crash between UPDATE and INSERT
) -> LoadResult:
    """Load one extraction run into core.complaints (see module docstring for the transaction)."""
    init_schema(con)
    started = now()
    m = validate_manifest(run_path, scope)
    window_start, window_end = date.fromisoformat(m.window_start), date.fromisoformat(m.window_end)
    mode = "full"
    if since is not None:
        if not window_start <= since <= window_end:
            raise LoadError(f"--since {since} is outside the snapshot window {window_start}..{window_end}")
        window_start, mode = since, "since"
    load_id = f"{m.run_id}@{started:%Y%m%dT%H%M%S%fZ}"

    done = con.execute(
        """SELECT count(*) FROM ops.snapshot_runs WHERE run_id = ? AND status = 'success'
           AND window_start = ? AND window_end = ?""",
        [m.run_id, window_start, window_end],
    ).fetchone()[0]
    newer = con.execute(
        "SELECT max(run_id) FROM ops.snapshot_runs WHERE status = 'success' AND run_id > ?", [m.run_id]
    ).fetchone()[0]
    if newer and not allow_older:
        raise LoadError(
            f"run {m.run_id} is older than the already loaded run {newer}; loading it would overwrite newer "
            "complaint versions with older ones (use --allow-older only to deliberately roll back)"
        )
    if done and not reprocess:
        log.info("load: run %s (%s..%s) was already loaded successfully; use --reprocess to load it again",
                 m.run_id, window_start, window_end)
        return LoadResult(load_id=load_id, run_id=m.run_id, status="skipped",
                          window_start=window_start, window_end=window_end)

    log.info("load %s: %s snapshot %s, window %s..%s, %d records in %d pages",
             load_id, m.snapshot_type, m.run_id, window_start, window_end, m.record_count, len(m.pages))
    results: list[quality.CheckResult] = []
    con.execute("BEGIN TRANSACTION")
    try:
        staged_total = stage_pages(con, [run_path / p.file for p in m.pages])
        if staged_total != m.record_count:
            raise LoadError(f"staged {staged_total} rows but the manifest lists {m.record_count}")
        if since is not None:
            # A --since load keeps only complaints received on/after `since` (UTC day).
            con.execute("DELETE FROM stg_complaints WHERE date_received < $d", {"d": since})
        staged = con.execute("SELECT count(*) FROM stg_complaints").fetchone()[0]

        ctx = quality.CheckContext(window_start=window_start, window_end=window_end,
                                   scope_start=scope.start_date, accepted=accepted,
                                   expected_rows=m.record_count if since is None else None)
        results = quality.run_checks(con, "stg_complaints", "staging", ctx)
        quality.log_results(results)
        if not all(r.passed for r in results):
            raise quality.QualityError(results)

        new_rows, changed_rows, unchanged_rows = con.execute(MERGE_COUNTS_SQL).fetchone()
        absent = con.execute(
            """SELECT count(*) FROM core.complaints c
               WHERE c.date_received >= $lo AND c.date_received < $hi
                 AND NOT EXISTS (SELECT 1 FROM stg_complaints s WHERE s.complaint_id = c.complaint_id)""",
            {"lo": window_start, "hi": window_end + timedelta(days=1)},
        ).fetchone()[0]

        stamp = now()
        con.execute(UPDATE_SQL, {"run_id": m.run_id, "now": stamp})
        if _fail_after_update:
            raise RuntimeError("simulated crash between UPDATE and INSERT")
        con.execute(INSERT_SQL, {"run_id": m.run_id, "now": stamp})

        core_ctx = quality.CheckContext(window_start=window_start, window_end=window_end,
                                        scope_start=scope.start_date, accepted=accepted,
                                        expected_rows=staged + absent)
        core_results = quality.run_checks(con, "core.complaints", "core", core_ctx)
        reconcile = con.execute(
            """SELECT count(*) FROM stg_complaints s LEFT JOIN core.complaints c USING (complaint_id)
               WHERE c.content_hash IS DISTINCT FROM s.content_hash"""
        ).fetchone()[0]
        core_results.append(quality.CheckResult(
            name="snapshot_reconciled", stage="core", passed=reconcile == 0, failing_rows=reconcile,
            detail="ok - every staged complaint is in core with the staged content hash" if reconcile == 0
            else f"{reconcile} staged complaints are missing from core or have a different hash"))
        quality.log_results(core_results)
        results = results + core_results
        if not all(r.passed for r in core_results):
            raise quality.QualityError(results)

        core_after = con.execute("SELECT count(*) FROM core.complaints").fetchone()[0]
        finished = now()
        con.execute(
            """INSERT INTO ops.snapshot_runs VALUES
               (?, ?, 'success', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)""",
            [load_id, m.run_id, m.snapshot_type, mode, m.scope_name, window_start, window_end,
             str(run_path / MANIFEST_NAME), m.record_count, staged, new_rows, changed_rows, unchanged_rows,
             absent, core_after, m.source_meta.get("last_updated"), started, finished],
        )
        quality.save_results(con, load_id, results, finished)
        con.execute("COMMIT")
    except Exception as exc:
        con.execute("ROLLBACK")
        error = f"{type(exc).__name__}: {exc}"
        log.error("load %s FAILED and was rolled back: %s", load_id, error)
        _record_failure(con, load_id, m, m.run_id, mode, window_start, window_end, started, error, results)
        raise
    finally:
        con.execute("DROP TABLE IF EXISTS stg_complaints")

    log.info("load %s: SUCCESS - staged %d, inserted %d, updated %d, unchanged %d, absent %d, core rows %d",
             load_id, staged, new_rows, changed_rows, unchanged_rows, absent, core_after)
    return LoadResult(load_id=load_id, run_id=m.run_id, status="success", window_start=window_start,
                      window_end=window_end, staged_rows=staged, inserted=new_rows, updated=changed_rows,
                      unchanged=unchanged_rows, absent_from_snapshot=absent, core_rows_after=core_after)


# -- standalone quality run and statistics -------------------------------------------------------------
def check_core(
    con: duckdb.DuckDBPyConnection, scope: Scope, accepted: quality.AcceptedValues
) -> list[quality.CheckResult]:
    """Run the core checks against the state left by the latest successful load; store the results.

    The expected row count for that load's window is staged_rows + absent_from_snapshot, i.e. the
    loaded snapshot plus the older complaints that were kept although the snapshot no longer had them.
    """
    init_schema(con)
    row = con.execute(
        """SELECT load_id, window_start, window_end, staged_rows + absent_from_snapshot
           FROM ops.snapshot_runs WHERE status = 'success' ORDER BY finished_at DESC LIMIT 1"""
    ).fetchone()
    if row is None:
        raise LoadError("no successful load in ops.snapshot_runs; run `cfpb-pipeline load` first")
    load_id, lo, hi, expected = row
    ctx = quality.CheckContext(window_start=lo, window_end=hi, scope_start=scope.start_date,
                               accepted=accepted, expected_rows=expected)
    results = quality.run_checks(con, "core.complaints", "core", ctx)
    quality.log_results(results)
    checked_at = _utc_now()
    con.execute("BEGIN TRANSACTION")
    quality.save_results(con, f"quality@{checked_at:%Y%m%dT%H%M%S%fZ} (after {load_id})", results, checked_at)
    con.execute("COMMIT")
    return results


def stats(con: duckdb.DuckDBPyConnection, limit: int = 10) -> str:
    """Human-readable summary of core.complaints and the latest load attempts."""
    init_schema(con)
    total, ids, lo, hi = con.execute(
        "SELECT count(*), count(DISTINCT complaint_id), min(date_received), max(date_received) FROM core.complaints"
    ).fetchone()
    lines = [f"core.complaints: {total} rows, {ids} distinct complaint_id, date_received {lo} .. {hi}", ""]
    rows = con.execute(
        """SELECT load_id, status, snapshot_type, load_mode, window_start, window_end, staged_rows, inserted,
                  updated, unchanged, absent_from_snapshot, core_rows_after,
                  round(epoch(finished_at - started_at), 1), left(coalesce(error, ''), 120)
           FROM ops.snapshot_runs ORDER BY started_at DESC LIMIT ?""", [limit]
    ).fetchall()
    header = ("load_id", "status", "type", "mode", "from", "to", "staged", "inserted", "updated",
              "unchanged", "absent", "core_after", "secs", "error")
    lines.append(" | ".join(header))
    lines.extend(" | ".join("" if v is None else str(v) for v in r) for r in rows)
    by_month = con.execute(
        """SELECT strftime(date_received, '%Y-%m') AS month, count(*) FROM core.complaints
           GROUP BY 1 ORDER BY 1"""
    ).fetchall()
    lines += ["", "complaints per received month: " + ", ".join(f"{m} {n}" for m, n in by_month)]
    return "\n".join(lines)
