"""Raw-zone retention (R10, decision D21). Dry-run by default; `--execute` to act.

Policy, applied per extraction run (age = now - the run's UTC start time in its run_id):

  protected runs                     keep as they are, whatever their age:
                                     - the run of the latest successful DuckDB load
                                     - the newest successful FULL snapshot in the raw zone
                                     - runs whose manifest says "running" (in progress, or crashed:
                                       a person must look at those)
  successful, age <= compress_after  keep uncompressed
  successful, compress_after < age <= keep_days
                                     gzip every page (page_NNNNN.json -> page_NNNNN.json.gz)
  successful, age > keep_days        delete the page files, keep manifest.json
  failed / partial, age > keep_days  delete the page files, keep manifest.json (diagnostics)
  failed / partial, younger          keep

Manifests are never modified or deleted. Every action is appended to
<raw_dir>/_retention_log.jsonl.

Compression is crash-safe and idempotent: write page.json.gz.tmp -> fsync -> decompress it and
check the SHA-256 recorded in the manifest (the hash of the ORIGINAL bytes) -> os.replace to
page.json.gz -> only then delete page.json. A rerun removes stray .tmp files, finishes a half-done
page (both .json and a verified .json.gz present) and re-creates a .gz that fails verification.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import shutil
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from .manifest import FAILED, PARTIAL, RUNNING, SUCCESS, Manifest
from .snapshot import list_runs

log = logging.getLogger(__name__)

LOG_NAME = "_retention_log.jsonl"


class RetentionError(RuntimeError):
    pass


@dataclass
class RunPlan:
    run_id: str
    path: Path
    status: str
    snapshot_type: str
    age_days: float
    decision: str  # keep | compress | delete_pages
    reason: str
    files: list[str] = field(default_factory=list)  # files that would be compressed / deleted
    bytes: int = 0
    invalid: list[str] = field(default_factory=list)  # missing / corrupt / stray files found


def _run_time(run_id: str) -> datetime | None:
    try:
        return datetime.strptime(run_id, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _sha256_gz(path: Path) -> str | None:
    """SHA-256 of the decompressed content, or None if the file is not a valid gzip stream."""
    digest = hashlib.sha256()
    try:
        with gzip.open(path, "rb") as fh:
            while chunk := fh.read(1 << 20):
                digest.update(chunk)
    except (OSError, EOFError):  # gzip.BadGzipFile is an OSError
        return None
    return digest.hexdigest()


def plan_retention(
    raw_dir: Path,
    protected_run_ids: set[str],
    now: datetime,
    keep_days: int = 14,
    compress_after_days: int = 1,
) -> list[RunPlan]:
    if not 0 <= compress_after_days < keep_days:
        raise RetentionError("need 0 <= compress_after_days < keep_days")
    runs = list_runs(raw_dir)
    newest_full = max((m.run_id for _, m in runs if m.status == SUCCESS and m.snapshot_type == "full"), default=None)
    protected = set(protected_run_ids) | ({newest_full} if newest_full else set())

    plans: list[RunPlan] = []
    for path, m in runs:
        started = _run_time(m.run_id)
        age = (now - started).total_seconds() / 86400 if started else -1.0
        plan = RunPlan(m.run_id, path, m.status, m.snapshot_type, round(age, 2), "keep", "")
        page_files = sorted(p for p in path.iterdir() if p.name.startswith("page_"))
        if started is None:
            plan.reason = "run_id is not a timestamp; never touched"
        elif m.run_id in protected:
            plan.reason = ("latest successful DuckDB load" if m.run_id in protected_run_ids
                           else "newest successful full snapshot")
        elif m.status == RUNNING:
            plan.reason = "manifest says running (in progress or crashed); never touched automatically"
        elif m.status in (SUCCESS, FAILED, PARTIAL) and age > keep_days:
            if page_files:
                plan.decision, plan.reason = "delete_pages", f"{m.status}, older than {keep_days} days"
                plan.files = [p.name for p in page_files]
            else:
                plan.reason = "pages already deleted; manifest kept"
        elif m.status == SUCCESS and age > compress_after_days:
            todo = [p for p in page_files if not p.name.endswith(".json.gz")]
            if todo:
                plan.decision, plan.reason = "compress", f"success, older than {compress_after_days} day(s)"
                plan.files = [p.name for p in todo]
            else:
                plan.reason = "already compressed"
        else:
            plan.reason = f"{m.status}, within the retention period"
        plan.bytes = sum((path / f).stat().st_size for f in plan.files)
        plan.invalid = _inspect_files(path, m)
        plans.append(plan)
    return plans


def _inspect_files(path: Path, m: Manifest) -> list[str]:
    """Report pages that are missing, corrupt, or left half-written (read-only check).

    Uncompressed pages are checked by size (cheap); compressed pages are fully decompressed and
    compared with the manifest SHA-256. Runs whose pages were deleted by retention are fine.
    """
    problems = [f"stray temporary file {p.name}" for p in path.glob("*.tmp")]
    present = {p.name for p in path.iterdir()}
    if not any(n.startswith("page_") for n in present):
        return problems  # pages deleted by retention (or never written by a failed run)
    for page in m.pages:
        if page.file in present:
            if (path / page.file).stat().st_size != page.bytes:
                problems.append(f"{page.file}: size differs from manifest")
        elif page.file + ".gz" in present:
            if _sha256_gz(path / (page.file + ".gz")) != page.sha256:
                problems.append(f"{page.file}.gz: does not reproduce the manifest SHA-256")
        else:
            problems.append(f"{page.file}: missing")
    return problems


def summarize(plans: list[RunPlan], protected: set[str]) -> dict:
    """Small JSON-able summary (used by the Airflow task and its XCom)."""
    return {
        "runs_inspected": len(plans),
        "runs_to_compress": sum(p.decision == "compress" for p in plans),
        "files_to_compress": sum(len(p.files) for p in plans if p.decision == "compress"),
        "runs_to_delete_pages": sum(p.decision == "delete_pages" for p in plans),
        "files_to_delete": sum(len(p.files) for p in plans if p.decision == "delete_pages"),
        "bytes_affected": sum(p.bytes for p in plans if p.decision != "keep"),
        "protected_runs": sorted(p.run_id for p in plans if p.reason in (
            "latest successful DuckDB load", "newest successful full snapshot")),
        "protected_from_db": sorted(protected),
        "invalid_files": {p.run_id: p.invalid for p in plans if p.invalid},
    }


def _append_log(raw_dir: Path, entry: dict) -> None:
    with (raw_dir / LOG_NAME).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, default=str) + "\n")


def compress_run(path: Path, manifest: Manifest) -> int:
    """gzip every page of a run, verified against the manifest; returns pages compressed."""
    done = 0
    for page in manifest.pages:
        src = path / page.file
        gz = path / (page.file + ".gz")
        tmp = path / (page.file + ".gz.tmp")
        if tmp.exists():
            tmp.unlink()  # left by an interrupted compression; never published
        if gz.exists():
            if _sha256_gz(gz) == page.sha256:
                if src.exists():
                    src.unlink()  # the previous run stopped between replace and unlink
                continue
            log.warning("retention: %s fails verification; recreating it", gz)
            if not src.exists():
                raise RetentionError(f"{gz} is corrupt and the original {src.name} is gone")
            gz.unlink()
        if not src.exists():
            raise RetentionError(f"{src} is missing and has no compressed copy")
        with src.open("rb") as fin, gzip.open(tmp, "wb", compresslevel=6) as fout:
            shutil.copyfileobj(fin, fout)
        with tmp.open("rb+") as fh:
            os.fsync(fh.fileno())
        if _sha256_gz(tmp) != page.sha256:
            tmp.unlink()
            raise RetentionError(f"{src}: compressed copy does not reproduce the manifest SHA-256")
        os.replace(tmp, gz)
        src.unlink()
        done += 1
    return done


def restore_run(path: Path) -> int:
    """Decompress a compressed run back to the exact original page bytes (verified)."""
    manifest = Manifest.read(path / "manifest.json")
    restored = 0
    for page in manifest.pages:
        src, gz = path / page.file, path / (page.file + ".gz")
        if src.exists() or not gz.exists():
            continue
        tmp = path / (page.file + ".tmp")
        try:
            with gzip.open(gz, "rb") as fin, tmp.open("wb") as fout:
                shutil.copyfileobj(fin, fout)
        except (OSError, EOFError) as exc:
            tmp.unlink(missing_ok=True)
            raise RetentionError(f"{gz} is not a valid gzip file ({exc}); it does not reproduce the original") from exc
        if hashlib.sha256(tmp.read_bytes()).hexdigest() != page.sha256:
            tmp.unlink()
            raise RetentionError(f"{gz} does not reproduce the manifest SHA-256")
        os.replace(tmp, src)
        gz.unlink()
        restored += 1
    return restored


def execute_plan(raw_dir: Path, plans: list[RunPlan], now: datetime) -> None:
    for plan in plans:
        if plan.decision == "keep":
            continue
        manifest = Manifest.read(plan.path / "manifest.json")
        entry = {"at": now.isoformat(timespec="seconds"), "run_id": plan.run_id, "action": plan.decision,
                 "reason": plan.reason, "files": len(plan.files), "bytes_before": plan.bytes}
        if plan.decision == "compress":
            n = compress_run(plan.path, manifest)
            entry["bytes_after"] = sum(p.stat().st_size for p in plan.path.glob("page_*"))
            log.info("retention: compressed %d pages of %s (%.1f MB -> %.1f MB)", n, plan.run_id,
                     plan.bytes / 1e6, entry["bytes_after"] / 1e6)
        elif plan.decision == "delete_pages":
            for name in plan.files:
                if not name.startswith("page_") or name == "manifest.json":
                    raise RetentionError(f"refusing to delete unexpected file {name}")
                (plan.path / name).unlink(missing_ok=True)
            log.info("retention: deleted %d page files of %s (%.1f MB); manifest kept", len(plan.files),
                     plan.run_id, plan.bytes / 1e6)
        _append_log(raw_dir, entry)


def format_plan(plans: list[RunPlan]) -> str:
    lines = ["run_id | status | type | age_days | decision | files | MB | reason"]
    for p in plans:
        lines.append(f"{p.run_id} | {p.status} | {p.snapshot_type} | {p.age_days} | {p.decision} | "
                     f"{len(p.files)} | {p.bytes / 1e6:.1f} | {p.reason}")
        lines.extend(f"    INVALID: {problem}" for problem in p.invalid)
        verb = {"compress": "gzip", "delete_pages": "delete"}.get(p.decision)
        if verb:
            lines.extend(f"    would {verb}: {p.path / f}" for f in p.files)
    act = [p for p in plans if p.decision != "keep"]
    lines.append(f"{len(act)} run(s) would change, {sum(p.bytes for p in act) / 1e6:.1f} MB affected")
    return "\n".join(lines)


def plans_as_dicts(plans: list[RunPlan]) -> list[dict]:
    return [{**asdict(p), "path": str(p.path)} for p in plans]


def protected_from_db(db_path: Path) -> set[str]:
    """run_id of the latest successful load. Raises if the database is locked by a running load."""
    import duckdb

    if not db_path.exists():
        log.warning("retention: %s does not exist; only the newest full snapshot is protected", db_path)
        return set()
    try:
        con = duckdb.connect(str(db_path), read_only=True)
    except duckdb.Error as exc:
        raise RetentionError(f"cannot open {db_path} read-only ({exc}); a load may be running - try later") from exc
    try:
        row = con.execute(
            "SELECT run_id FROM ops.snapshot_runs WHERE status = 'success' ORDER BY finished_at DESC LIMIT 1"
        ).fetchone()
    finally:
        con.close()
    return {row[0]} if row else set()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_as_of(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc) if "T" in value else \
        datetime.fromisoformat(value + "T00:00:00").replace(tzinfo=timezone.utc)
