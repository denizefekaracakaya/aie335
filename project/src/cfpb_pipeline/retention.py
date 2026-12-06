"""Raw-zone retention (R10, decisions D21 and D31): verified compression. Dry run by default.

Retention never deletes a run. Policy per extraction run (age = now - the UTC time in its run_id):

  protected runs                     keep as they are, whatever their age:
                                     - the run of the latest successful DuckDB load
                                     - the newest successful FULL snapshot in the raw zone
                                     - runs whose manifest says "running" (in progress, or crashed:
                                       a person must look at those)
  successful, age > compress_after   gzip every page (page_NNNNN.json -> page_NNNNN.json.gz)
  everything else                    keep

No field is removed and no run is deleted: the 14-day redaction of `zip_code` and `tags` (D30) was
withdrawn by decision D31. Compression is lossless and `--restore` gives back the exact original bytes.

Per page: verify the source against the manifest SHA-256 and size -> write page.json.gz.tmp
(deterministic gzip: no name, mtime 0) -> fsync -> decompress it and check SHA-256 and size ->
os.replace to page.json.gz -> only then remove the original.

Every page operation, and every failure, is appended to <raw_dir>/_retention_log.jsonl; a run-level
"success" entry is written only after the whole run finished. Runs with corrupt, missing, unexpected
or symlinked files, page names that are not `page_NNNNN.json`, or run directories without a readable
manifest are reported and never acted on.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import re
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .manifest import MANIFEST_NAME, RUNNING, SUCCESS, Manifest
from .snapshot import list_runs

log = logging.getLogger(__name__)

LOG_NAME = "_retention_log.jsonl"
LOCK_NAME = "_maintenance.lock"
PAGE_NAME = re.compile(r"page_\d{5}\.json")
GZIP_LEVEL = 6
PROTECT_DB = "latest successful DuckDB load"
PROTECT_FULL = "newest successful full snapshot"


class RetentionError(RuntimeError):
    pass


@dataclass
class RunPlan:
    run_id: str
    path: Path
    status: str
    snapshot_type: str
    age_days: float
    decision: str  # keep | compress
    reason: str
    files: list[str] = field(default_factory=list)  # files that would be compressed
    bytes: int = 0
    invalid: list[str] = field(default_factory=list)  # missing / corrupt / stray / unexpected files
    protection: list[str] = field(default_factory=list)  # why the run is never changed
    bytes_after: int | None = None  # estimated size after the action (dry run with estimate=True)


def _run_time(run_id: str) -> datetime | None:
    try:
        return datetime.strptime(run_id, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _sha256_file(path: Path) -> tuple[str, int]:
    """(SHA-256, size) of a file's bytes."""
    digest, size = hashlib.sha256(), 0
    with path.open("rb") as fh:
        while chunk := fh.read(1 << 20):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _sha256_gz_sized(path: Path) -> tuple[str, int] | None:
    """(SHA-256, size) of the decompressed content, or None if it is not a valid gzip stream."""
    digest, size = hashlib.sha256(), 0
    try:
        with gzip.open(path, "rb") as fh:
            while chunk := fh.read(1 << 20):
                digest.update(chunk)
                size += len(chunk)
    except (OSError, EOFError):  # gzip.BadGzipFile is an OSError
        return None
    return digest.hexdigest(), size


def _sha256_gz(path: Path) -> str | None:
    result = _sha256_gz_sized(path)
    return result[0] if result else None


def _gzip_to(src: Path, dest_fh) -> None:
    """Deterministic gzip: no file name and mtime 0 in the header, fixed level."""
    with src.open("rb") as fin, gzip.GzipFile(filename="", mode="wb", fileobj=dest_fh,
                                              compresslevel=GZIP_LEVEL, mtime=0) as gz:
        while chunk := fin.read(1 << 20):
            gz.write(chunk)


class _CountingSink:
    def __init__(self) -> None:
        self.size = 0

    def write(self, data) -> int:
        self.size += len(data)
        return len(data)

    def flush(self) -> None:
        pass


def gzip_size(src: Path) -> int:
    """Exact size of the deterministic .gz of `src`, computed in memory (nothing is written)."""
    sink = _CountingSink()
    _gzip_to(src, sink)
    return sink.size


def _check_page_name(name: str) -> None:
    if not PAGE_NAME.fullmatch(name):
        raise RetentionError(f"manifest page name {name!r} is not page_NNNNN.json; refusing to touch it")


def plan_retention(
    raw_dir: Path,
    protected_run_ids: set[str],
    now: datetime,
    compress_after_days: int = 1,
    estimate: bool = False,
) -> list[RunPlan]:
    """Read-only: decide what would happen to every run. Never changes a file."""
    if compress_after_days < 0:
        raise RetentionError("compress_after_days must not be negative")
    runs = list_runs(raw_dir)
    newest_full = max((m.run_id for _, m in runs if m.status == SUCCESS and m.snapshot_type == "full"), default=None)

    plans: list[RunPlan] = []
    for path, m in runs:
        started = _run_time(m.run_id)
        age = (now - started).total_seconds() / 86400 if started else -1.0
        plan = RunPlan(m.run_id, path, m.status, m.snapshot_type, round(age, 2), "keep", "")
        plan.protection = ([PROTECT_DB] if m.run_id in protected_run_ids else []) + \
                          ([PROTECT_FULL] if m.run_id == newest_full else [])
        page_files = sorted(p for p in path.iterdir()
                            if p.name.startswith("page_") and not p.name.endswith(".tmp"))
        if started is None:
            plan.reason = "run_id is not a timestamp; never touched"
        elif plan.protection:
            plan.reason = " + ".join(plan.protection)
        elif m.status == RUNNING:
            plan.reason = "manifest says running (in progress or crashed); never touched automatically"
        elif m.status == SUCCESS and age > compress_after_days:
            plan.files = [p.name for p in page_files if not p.name.endswith(".json.gz")]
            if plan.files:
                plan.decision, plan.reason = "compress", f"success, older than {compress_after_days} day(s)"
            else:
                plan.reason = "already compressed"
        else:
            plan.reason = f"{m.status}, kept as it is"
        plan.bytes = sum((path / f).stat().st_size for f in plan.files)
        plan.invalid = _inspect_files(path, m)
        if estimate and plan.decision == "compress":
            plan.bytes_after = sum(gzip_size(path / f) for f in plan.files)
        plans.append(plan)

    # Run directories without a readable manifest are invisible to list_runs: report them.
    known = {p.path.resolve() for p in plans}
    for run_dir in sorted(raw_dir.glob("extract_date=*/run_id=*")):
        if run_dir.is_dir() and run_dir.resolve() not in known:
            plans.append(RunPlan(run_dir.name.split("=", 1)[1], run_dir, "no-manifest", "?", -1.0, "keep",
                                 "manifest.json missing or unreadable; never touched",
                                 invalid=[f"{MANIFEST_NAME} missing or unreadable"]))
    return plans


def _inspect_files(path: Path, m: Manifest) -> list[str]:
    """Report pages that are missing, corrupt, unexpected or left half-written (read-only check).

    Uncompressed pages are checked by size (cheap); compressed pages are fully decompressed and
    compared with the manifest SHA-256.
    """
    problems = [f"stray temporary file {p.name}" for p in sorted(path.glob("*.tmp"))]
    problems += [f"manifest page name {page.file!r} is not page_NNNNN.json"
                 for page in m.pages if not PAGE_NAME.fullmatch(page.file)]
    allowed = {MANIFEST_NAME} | {page.file for page in m.pages} | {page.file + ".gz" for page in m.pages}
    for p in sorted(path.iterdir()):
        if p.is_symlink():
            problems.append(f"symlink {p.name}")
        elif p.name not in allowed and not p.name.endswith(".tmp"):
            problems.append(f"unexpected file {p.name}")
    present = {p.name for p in path.iterdir()}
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
    compress = [p for p in plans if p.decision == "compress"]
    estimated = all(p.bytes_after is not None for p in compress)
    return {
        "runs_inspected": len(plans),
        "runs_to_compress": len(compress),
        "files_to_compress": sum(len(p.files) for p in compress),
        "bytes_affected": sum(p.bytes for p in compress),
        "bytes_saved_estimate": sum(p.bytes - p.bytes_after for p in compress) if estimated else None,
        "protected_runs": sorted(p.run_id for p in plans if p.protection),
        "protection": {p.run_id: p.protection for p in plans if p.protection},
        "protected_from_db": sorted(protected),
        "invalid_files": {p.run_id: p.invalid for p in plans if p.invalid},
    }


def _append_log(raw_dir: Path, entry: dict) -> None:
    entry = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **entry}
    with (raw_dir / LOG_NAME).open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, default=str) + "\n")
        fh.flush()
        os.fsync(fh.fileno())


def compress_run(path: Path, manifest: Manifest, on_page=None) -> int:
    """gzip every page of a run, verified against the manifest; returns pages compressed.

    `on_page(dict)` is called after each page was verified and published (used for the log).
    """
    done = 0
    for page in manifest.pages:
        _check_page_name(page.file)
        src = path / page.file
        gz = path / (page.file + ".gz")
        tmp = path / (page.file + ".gz.tmp")
        if tmp.exists():
            tmp.unlink()  # left by an interrupted compression; never published
        if gz.exists():
            if _sha256_gz_sized(gz) == (page.sha256, page.bytes):
                if src.exists():
                    if _sha256_file(src) != (page.sha256, page.bytes):
                        raise RetentionError(f"{src} differs from the manifest; left untouched for inspection")
                    src.unlink()  # the previous run stopped between replace and unlink
                continue
            log.warning("retention: %s fails verification; recreating it", gz)
            if not src.exists():
                raise RetentionError(f"{gz} is corrupt and the original {src.name} is gone")
            gz.unlink()
        if not src.exists():
            raise RetentionError(f"{src} is missing and has no compressed copy")
        if src.is_symlink():
            raise RetentionError(f"{src} is a symlink; refusing to compress it")
        if _sha256_file(src) != (page.sha256, page.bytes):  # verify the SOURCE before compressing
            raise RetentionError(f"{src}: source does not match the manifest SHA-256/size; not compressed")
        with tmp.open("xb") as fh:
            _gzip_to(src, fh)
            fh.flush()
            os.fsync(fh.fileno())
        if _sha256_gz_sized(tmp) != (page.sha256, page.bytes):  # restoration check before removal
            tmp.unlink()
            raise RetentionError(f"{src}: compressed copy does not reproduce the manifest SHA-256")
        if gz.exists():  # never overwrite an archive that appeared meanwhile
            tmp.unlink()
            raise RetentionError(f"{gz} appeared during compression; refusing to overwrite it")
        os.replace(tmp, gz)
        compressed_bytes = gz.stat().st_size
        src.unlink()
        done += 1
        if on_page:
            on_page({"action": "compress_page", "source": str(src), "compressed": str(gz),
                     "original_bytes": page.bytes, "compressed_bytes": compressed_bytes,
                     "sha256": page.sha256, "result": "verified"})
    return done


def restore_run(path: Path) -> int:
    """Decompress a compressed run back to the exact original page bytes (verified).

    Never overwrites an existing original: a valid original is kept (a leftover .gz of an
    interrupted restore is then removed); an original that does not match the manifest stops the
    restore. A page with neither original nor archive is an error.
    """
    manifest = Manifest.read(path / MANIFEST_NAME)
    restored = 0
    for page in manifest.pages:
        _check_page_name(page.file)
        src, gz = path / page.file, path / (page.file + ".gz")
        if src.exists():
            if _sha256_file(src) != (page.sha256, page.bytes):
                raise RetentionError(f"{src} exists but does not match the manifest; not overwritten")
            if gz.exists():
                gz.unlink()  # restore stopped between replace and unlink; the original is verified
            continue
        if not gz.exists():
            raise RetentionError(f"{page.file} has neither original nor archive in {path}; "
                                 f"copy it back from a backup")
        tmp = path / (page.file + ".tmp")
        try:
            with gzip.open(gz, "rb") as fin, tmp.open("wb") as fout:
                while chunk := fin.read(1 << 20):
                    fout.write(chunk)
                fout.flush()
                os.fsync(fout.fileno())
        except (OSError, EOFError) as exc:
            tmp.unlink(missing_ok=True)
            raise RetentionError(f"{gz} is not a valid gzip file ({exc}); it does not reproduce the original") from exc
        if _sha256_file(tmp) != (page.sha256, page.bytes):
            tmp.unlink()
            raise RetentionError(f"{gz} does not reproduce the manifest SHA-256")
        os.replace(tmp, src)
        gz.unlink()
        restored += 1
    return restored


@contextmanager
def maintenance_lock(raw_dir: Path):
    """One maintenance run at a time, also between the host and the Airflow container (shared folder)."""
    lock = raw_dir / LOCK_NAME
    try:
        with lock.open("x", encoding="utf-8") as fh:
            fh.write(f"started {utc_now():%Y-%m-%dT%H:%M:%SZ}\n")
    except FileExistsError as exc:
        raise RetentionError(f"another maintenance run is active; if none is running, delete {lock}") from exc
    try:
        yield
    finally:
        lock.unlink()


def execute_plan(raw_dir: Path, plans: list[RunPlan], now: datetime) -> None:
    """Compress the eligible runs.

    Pre-flight checks cover every run before anything changes; afterwards the first error stops the
    whole operation and is logged as "failed" (never as success).
    """
    todo = [p for p in plans if p.decision == "compress"]
    for plan in todo:  # pre-flight: nothing has changed yet
        if plan.protection or plan.status == RUNNING:
            raise RetentionError(f"{plan.run_id} is protected ({plan.reason}); refusing to compress it")
        blocking = [x for x in plan.invalid if not x.startswith("stray temporary file")]
        if blocking:
            raise RetentionError(f"{plan.run_id} has invalid files, nothing was changed: {blocking}")

    for plan in todo:
        manifest = Manifest.read(plan.path / MANIFEST_NAME)
        base = {"run_id": plan.run_id, "policy_as_of": now.isoformat(timespec="seconds")}
        try:
            n = compress_run(plan.path, manifest, on_page=lambda e: _append_log(raw_dir, {**base, **e}))
            after = sum(p.stat().st_size for p in plan.path.glob("page_*.json.gz"))
            log.info("retention: compressed %d pages of %s (%.1f MB -> %.1f MB)", n, plan.run_id,
                     plan.bytes / 1e6, after / 1e6)
            _append_log(raw_dir, {**base, "action": "compress_run", "reason": plan.reason, "pages": n,
                                  "bytes_before": plan.bytes, "bytes_after": after, "result": "success"})
        except Exception as exc:
            _append_log(raw_dir, {**base, "action": "compress", "result": "failed", "error": str(exc)})
            raise


def format_plan(plans: list[RunPlan]) -> str:
    lines = ["run_id | status | type | age_days | decision | files | MB | reason"]
    for p in plans:
        lines.append(f"{p.run_id} | {p.status} | {p.snapshot_type} | {p.age_days} | {p.decision} | "
                     f"{len(p.files)} | {p.bytes / 1e6:.1f} | {p.reason}")
        if p.protection:
            lines.append(f"    PROTECTED: {', '.join(p.protection)}")
        lines.extend(f"    INVALID: {problem}" for problem in p.invalid)
        lines.extend(f"    would gzip: {p.path / f}" for f in p.files)
        if p.bytes_after is not None:
            lines.append(f"    estimated: {p.bytes} -> {p.bytes_after} bytes (saves {p.bytes - p.bytes_after})")
    act = [p for p in plans if p.decision != "keep"]
    lines.append(f"{len(act)} run(s) would change, {sum(p.bytes for p in act) / 1e6:.1f} MB affected")
    return "\n".join(lines)


def cutoff(now: datetime, compress_after_days: int) -> str:
    return f"gzip runs started before {now - timedelta(days=compress_after_days):%Y-%m-%dT%H:%M:%SZ}"


def plans_as_dicts(plans: list[RunPlan]) -> list[dict]:
    return [{**asdict(p), "path": str(p.path)} for p in plans]


def _connect_ro(db_path: Path):
    import duckdb

    try:
        return duckdb.connect(str(db_path), read_only=True)
    except duckdb.Error as exc:
        raise RetentionError(f"cannot open {db_path} read-only ({exc}); a load may be running - try later") from exc


def protected_from_db(db_path: Path) -> set[str]:
    """run_id of the latest successful load. Raises if the database is locked by a running load."""
    if not db_path.exists():
        log.warning("retention: %s does not exist; only the newest full snapshot is protected", db_path)
        return set()
    con = _connect_ro(db_path)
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
