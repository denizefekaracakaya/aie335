"""Clean, month-partitioned Parquet export of core.complaints (R7).

Layout (versioned; readers follow the CURRENT pointer):

    data/parquet/complaints/
        CURRENT                                   <- one line: the published export_id
        versions/<export_id>/
            _export_manifest.json
            received_month=2025-12/part-000.parquet
            received_month=2026-01/part-000.parquet
            ...
        versions/_tmp-<export_id>/                 <- work area of an export in progress

Publication protocol
  1. write every partition into versions/_tmp-<export_id>/ (never visible to readers)
  2. validate the temporary dataset against DuckDB (counts, keys, dates, types, fingerprint)
  3. write the manifest, rename _tmp-<export_id> -> <export_id> (same directory)
  4. replace CURRENT via a temporary file + os.replace()
  5. only then prune versions older than the newest `keep_versions`

What is and is not atomic: a directory is never replaced; the only switch is CURRENT, a small
file replaced with os.replace(). On POSIX that rename is atomic. On Windows/NTFS os.replace()
uses MoveFileEx(MOVEFILE_REPLACE_EXISTING), a single metadata operation on the same volume, but
Windows does not formally guarantee atomicity. The design does not depend on it: CURRENT is
never truncated or written in place, and every version it can point to (old or new) is complete
and validated, because old versions are pruned only after the new pointer is in place.

Idempotency: the export_id embeds a fingerprint of the exported content (sha256 over the
ordered complaint_id/content_hash pairs). If CURRENT already holds that fingerprint, the export
is skipped, so an unchanged database never produces a second copy.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import duckdb

from .raw_storage import atomic_write_bytes, sha256_file

log = logging.getLogger(__name__)

PARTITION_COLUMN = "received_month"
CURRENT_FILE = "CURRENT"
MANIFEST_NAME = "_export_manifest.json"
TMP_PREFIX = "_tmp-"

# Columns written to Parquet and their DuckDB types (the contract validated after writing).
EXPORT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("complaint_id", "VARCHAR"),
    ("date_received", "TIMESTAMP"),
    ("date_sent_to_company", "TIMESTAMP"),
    ("product", "VARCHAR"),
    ("sub_product", "VARCHAR"),
    ("issue", "VARCHAR"),
    ("sub_issue", "VARCHAR"),
    ("company", "VARCHAR"),
    ("state", "VARCHAR"),
    ("company_response", "VARCHAR"),
    ("timely", "VARCHAR"),
    ("submitted_via", "VARCHAR"),
    ("content_hash", "VARCHAR"),
)
REQUIRED_COLUMNS = (
    "complaint_id", "date_received", "date_sent_to_company", "product", "sub_product", "issue",
    "company", "company_response", "timely", "submitted_via", "content_hash",
)

FINGERPRINT_SQL = (
    "SELECT sha256(coalesce(string_agg(complaint_id || ':' || content_hash, ',' "
    "ORDER BY complaint_id), '')) FROM {rel}"
)


class ExportError(RuntimeError):
    """The Parquet export failed validation or could not be published."""


@dataclass(frozen=True)
class ExportResult:
    export_id: str
    status: str  # published | skipped
    path: Path
    records: int
    partitions: int
    manifest_path: Path


def dataset_root(data_dir: Path) -> Path:
    return data_dir / "parquet" / "complaints"


def current_export(root: Path) -> Path | None:
    """Directory of the published export, or None if nothing has been published."""
    pointer = root / CURRENT_FILE
    if not pointer.is_file():
        return None
    export_id = pointer.read_text(encoding="utf-8").strip()
    path = root / "versions" / export_id
    if not (path / MANIFEST_NAME).is_file():
        raise ExportError(f"{pointer} points to {export_id!r}, which has no manifest")
    return path


def parquet_glob(export_dir: Path) -> str:
    return (export_dir / f"{PARTITION_COLUMN}=*" / "*.parquet").as_posix()


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _validate(con: duckdb.DuckDBPyConnection, export_dir: Path, expected_rows: int, fingerprint: str) -> list[str]:
    """Compare the written dataset with core.complaints; return a list of problems."""
    glob = parquet_glob(export_dir)
    rel = f"read_parquet('{glob}', hive_partitioning = true)"
    problems: list[str] = []

    described = con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall()
    types = {name: typ for name, typ, *_ in described}
    for column, expected in EXPORT_COLUMNS:
        if types.get(column) != expected:
            problems.append(f"column {column}: type {types.get(column)} != {expected}")
    if PARTITION_COLUMN not in types:
        problems.append(f"partition column {PARTITION_COLUMN} missing")

    rows, ids = con.execute(f"SELECT count(*), count(DISTINCT complaint_id) FROM {rel}").fetchone()
    if rows != expected_rows:
        problems.append(f"{rows} Parquet rows != {expected_rows} rows in core.complaints")
    if ids != rows:
        problems.append(f"{rows - ids} duplicate complaint_id values")
    wrong_month = con.execute(
        f"SELECT count(*) FROM {rel} WHERE strftime(date_received, '%Y-%m') <> CAST({PARTITION_COLUMN} AS VARCHAR)"
    ).fetchone()[0]
    if wrong_month:
        problems.append(f"{wrong_month} rows are in the wrong {PARTITION_COLUMN} partition")
    missing = con.execute(
        f"SELECT count(*) FROM {rel} WHERE " + " OR ".join(f"{c} IS NULL" for c in REQUIRED_COLUMNS)
    ).fetchone()[0]
    if missing:
        problems.append(f"{missing} rows miss a required field")
    written_fp = con.execute(FINGERPRINT_SQL.format(rel=rel)).fetchone()[0]
    if written_fp != fingerprint:
        problems.append("content fingerprint of the Parquet files differs from core.complaints")
    return problems


def export_parquet(
    con: duckdb.DuckDBPyConnection,
    data_dir: Path,
    *,
    source_db: Path | None = None,
    force: bool = False,
    keep_versions: int = 2,
    now: Callable[[], datetime] = _utc_now,
    _fail_after_partitions: int | None = None,  # test hook: simulate a crash mid-export
) -> ExportResult:
    """Export core.complaints to month-partitioned Parquet and publish it (see module docstring)."""
    if keep_versions < 1:
        raise ExportError("keep_versions must be >= 1")
    root = dataset_root(data_dir)
    versions = root / "versions"
    versions.mkdir(parents=True, exist_ok=True)

    load = con.execute(
        """SELECT load_id, run_id FROM ops.snapshot_runs WHERE status = 'success'
           ORDER BY finished_at DESC LIMIT 1"""
    ).fetchone()
    if load is None:
        raise ExportError("no successful load in ops.snapshot_runs; run `cfpb-pipeline load` first")
    load_id, run_id = load
    rows = con.execute("SELECT count(*) FROM core.complaints").fetchone()[0]
    if rows == 0:
        raise ExportError("core.complaints is empty")
    fingerprint = con.execute(FINGERPRINT_SQL.format(rel="core.complaints")).fetchone()[0]

    current = current_export(root)
    if current is not None and not force:
        manifest = json.loads((current / MANIFEST_NAME).read_text(encoding="utf-8"))
        if manifest.get("content_fingerprint") == fingerprint:
            log.info("export: core.complaints unchanged since export %s; nothing to do", manifest["export_id"])
            return ExportResult(manifest["export_id"], "skipped", current, manifest["record_count"],
                                manifest["partition_count"], current / MANIFEST_NAME)

    started = now()
    export_id = f"{started:%Y%m%dT%H%M%S%fZ}-{fingerprint[:12]}"
    tmp = versions / f"{TMP_PREFIX}{export_id}"
    final = versions / export_id
    if final.exists() or tmp.exists():
        raise ExportError(f"export directory already exists: {final}")

    # Remove work areas left behind by interrupted exports (they were never published).
    for stale in versions.glob(f"{TMP_PREFIX}*"):
        log.warning("export: removing unpublished work area of an interrupted export: %s", stale.name)
        shutil.rmtree(stale)

    tmp.mkdir()
    months = [m for (m,) in con.execute(
        "SELECT DISTINCT strftime(date_received, '%Y-%m') FROM core.complaints ORDER BY 1").fetchall()]
    columns = ", ".join(c for c, _ in EXPORT_COLUMNS)
    files = []
    for i, month in enumerate(months):
        if _fail_after_partitions is not None and i >= _fail_after_partitions:
            raise RuntimeError(f"simulated crash after {i} partitions")
        part_dir = tmp / f"{PARTITION_COLUMN}={month}"
        part_dir.mkdir()
        target = part_dir / "part-000.parquet"
        # Deterministic row order -> identical files for identical data.
        con.execute(
            f"""COPY (SELECT {columns} FROM core.complaints
                      WHERE strftime(date_received, '%Y-%m') = $month
                      ORDER BY date_received, complaint_id)
                TO '{target.as_posix()}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)""",
            {"month": month},
        )
        n = con.execute(f"SELECT count(*) FROM read_parquet('{target.as_posix()}')").fetchone()[0]
        files.append({
            "partition": f"{PARTITION_COLUMN}={month}",
            "path": target.relative_to(tmp).as_posix(),
            "records": n,
            "bytes": target.stat().st_size,
            "sha256": sha256_file(target),
        })

    problems = _validate(con, tmp, rows, fingerprint)
    if problems:
        raise ExportError(f"export {export_id} failed validation (left unpublished in {tmp}): " + "; ".join(problems))

    manifest = {
        "export_id": export_id,
        "dataset": "complaints",
        "source_database": str(source_db) if source_db else None,
        "source_table": "core.complaints",
        "source_load_id": load_id,
        "source_run_id": run_id,
        "exported_at": started.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "record_count": rows,
        "partition_column": PARTITION_COLUMN,
        "partition_rule": "strftime(date_received, '%Y-%m'), date_received in UTC",
        "partition_count": len(files),
        "content_fingerprint": fingerprint,
        "schema": [{"name": c, "type": t} for c, t in EXPORT_COLUMNS]
                  + [{"name": PARTITION_COLUMN, "type": "VARCHAR (hive partition, from the directory name)"}],
        "compression": "zstd",
        "files": files,
        "total_bytes": sum(f["bytes"] for f in files),
        "validation": "row count, unique complaint_id, partition month, column types, required fields, "
                      "content fingerprint: all passed",
    }
    atomic_write_bytes(tmp / MANIFEST_NAME, (json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
    os.replace(tmp, final)  # same parent directory; never replaces an existing directory
    atomic_write_bytes(root / CURRENT_FILE, (export_id + "\n").encode("utf-8"), overwrite=True)
    log.info("export %s: PUBLISHED %d records in %d partitions (%.1f MB) -> %s",
             export_id, rows, len(files), manifest["total_bytes"] / 1e6, final)

    published = sorted(p for p in versions.iterdir() if p.is_dir() and not p.name.startswith(TMP_PREFIX))
    for old in published[:-keep_versions]:
        if old != final:
            log.info("export: pruning superseded export %s", old.name)
            shutil.rmtree(old)
    return ExportResult(export_id, "published", final, rows, len(files), final / MANIFEST_NAME)
