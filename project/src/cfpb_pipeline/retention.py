"""Raw-zone retention (R10, decisions D21 and D30). Dry-run by default; two separate phases to act.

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

Downstream dependencies block DELETION (compression stays allowed: it is lossless and
restorable): runs referenced by core.complaints lineage (first_loaded_run_id /
last_changed_run_id) and the source runs of the retained Parquet export versions.

Two phases, never combined in one call (D30):
  compress  `--execute`: gzip eligible runs. Per page: verify the source against the manifest
            SHA-256 and size -> write page.json.gz.tmp (deterministic gzip: no name, mtime 0) ->
            fsync -> decompress it and check SHA-256 and size -> os.replace to page.json.gz ->
            only then remove the original. Never deletes a run's pages.
  delete    `--execute --delete --backup-dir DIR`: delete the pages of eligible runs, only after
            every page has been verified (SHA-256 + size, decompressed if gzipped) in an
            independent backup copy outside the raw zone, and only if the run is neither
            protected nor referenced downstream. Never compresses.

Manifests are never modified or deleted. Every page operation, and every failure, is appended
to <raw_dir>/_retention_log.jsonl; a run-level "success" entry is written only after the whole
run finished. Runs with corrupt, missing, unexpected or symlinked files, page names that are not
`page_NNNNN.json`, or run directories without a readable manifest are reported and never acted on.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .manifest import FAILED, MANIFEST_NAME, PARTIAL, RUNNING, SUCCESS, Manifest
from .snapshot import list_runs

log = logging.getLogger(__name__)

LOG_NAME = "_retention_log.jsonl"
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
    decision: str  # keep | compress | delete_pages
    reason: str
    files: list[str] = field(default_factory=list)  # files that would be compressed / deleted
    bytes: int = 0
    invalid: list[str] = field(default_factory=list)  # missing / corrupt / stray / unexpected files
    protection: list[str] = field(default_factory=list)  # why the run is never changed
    dependencies: list[str] = field(default_factory=list)  # downstream references (block deletion)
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
    keep_days: int = 14,
    compress_after_days: int = 1,
    dependencies: dict[str, list[str]] | None = None,
    estimate: bool = False,
) -> list[RunPlan]:
    """Read-only: decide what would happen to every run. Never changes a file."""
    if not 0 <= compress_after_days < keep_days:
        raise RetentionError("need 0 <= compress_after_days < keep_days")
    dependencies = dependencies or {}
    runs = list_runs(raw_dir)
    newest_full = max((m.run_id for _, m in runs if m.status == SUCCESS and m.snapshot_type == "full"), default=None)

    plans: list[RunPlan] = []
    for path, m in runs:
        started = _run_time(m.run_id)
        age = (now - started).total_seconds() / 86400 if started else -1.0
        plan = RunPlan(m.run_id, path, m.status, m.snapshot_type, round(age, 2), "keep", "")
        plan.protection = ([PROTECT_DB] if m.run_id in protected_run_ids else []) + \
                          ([PROTECT_FULL] if m.run_id == newest_full else [])
        plan.dependencies = list(dependencies.get(m.run_id, []))
        page_files = sorted(p for p in path.iterdir()
                            if p.name.startswith("page_") and not p.name.endswith(".tmp"))
        if started is None:
            plan.reason = "run_id is not a timestamp; never touched"
        elif plan.protection:
            plan.reason = " + ".join(plan.protection)
        elif m.status == RUNNING:
            plan.reason = "manifest says running (in progress or crashed); never touched automatically"
        elif m.status in (SUCCESS, FAILED, PARTIAL) and age > keep_days and not plan.dependencies:
            if page_files:
                plan.decision, plan.reason = "delete_pages", f"{m.status}, older than {keep_days} days"
                plan.files = [p.name for p in page_files]
            else:
                plan.reason = "pages already deleted; manifest kept"
        elif m.status == SUCCESS and age > compress_after_days:
            todo = [p for p in page_files if not p.name.endswith(".json.gz")]
            blocked = (f"; deletion blocked: referenced by {', '.join(plan.dependencies)}"
                       if age > keep_days else "")
            if todo:
                plan.decision = "compress"
                plan.reason = f"success, older than {compress_after_days} day(s){blocked}"
                plan.files = [p.name for p in todo]
            else:
                plan.reason = f"already compressed{blocked}"
        elif age > keep_days and plan.dependencies:
            plan.reason = (f"{m.status}, older than {keep_days} days; deletion blocked: "
                           f"referenced by {', '.join(plan.dependencies)}")
        else:
            plan.reason = f"{m.status}, within the retention period"
        plan.bytes = sum((path / f).stat().st_size for f in plan.files)
        plan.invalid = _inspect_files(path, m)
        if estimate:
            if plan.decision == "delete_pages":
                plan.bytes_after = 0
            elif plan.decision == "compress":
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
    compared with the manifest SHA-256. Runs whose pages were deleted by retention are fine.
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
    if not any(n.startswith("page_") and not n.endswith(".tmp") for n in present):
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
    compress = [p for p in plans if p.decision == "compress"]
    deleted = sum(p.bytes for p in plans if p.decision == "delete_pages")
    estimated = all(p.bytes_after is not None for p in compress)
    return {
        "runs_inspected": len(plans),
        "runs_to_compress": len(compress),
        "files_to_compress": sum(len(p.files) for p in compress),
        "runs_to_delete_pages": sum(p.decision == "delete_pages" for p in plans),
        "files_to_delete": sum(len(p.files) for p in plans if p.decision == "delete_pages"),
        "bytes_affected": sum(p.bytes for p in plans if p.decision != "keep"),
        "bytes_saved_estimate": (deleted + sum(p.bytes - p.bytes_after for p in compress)) if estimated else None,
        "protected_runs": sorted(p.run_id for p in plans if p.protection),
        "protection": {p.run_id: p.protection for p in plans if p.protection},
        "protected_from_db": sorted(protected),
        "deletion_blocked_by": {p.run_id: p.dependencies for p in plans if p.dependencies},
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
    restore. A page with neither original nor archive (deleted by retention) is an error.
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
            raise RetentionError(f"{page.file} has neither original nor archive in {path} "
                                 f"(pages deleted by retention); restore it from the backup")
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


def verify_backup(raw_dir: Path, run_path: Path, manifest: Manifest, backup_dir: Path) -> Path:
    """Prove that an independent copy of the run exists: identical manifest bytes and every page
    reproducing the manifest SHA-256 and size (gzipped pages are decompressed as a stream).
    Returns the path of the copy."""
    raw_res, backup_res = raw_dir.resolve(), backup_dir.resolve()
    if backup_res == raw_res or raw_res in backup_res.parents or backup_res in raw_res.parents:
        raise RetentionError(f"backup {backup_dir} must be outside (and not contain) the raw zone {raw_dir}")
    copy = backup_dir / run_path.relative_to(raw_dir)
    if not (copy / MANIFEST_NAME).is_file():
        raise RetentionError(f"no backup of {manifest.run_id}: {copy / MANIFEST_NAME} is missing")
    if (copy / MANIFEST_NAME).read_bytes() != (run_path / MANIFEST_NAME).read_bytes():
        raise RetentionError(f"backup manifest of {manifest.run_id} differs from the live manifest")
    for page in manifest.pages:
        _check_page_name(page.file)
        plain, gz = copy / page.file, copy / (page.file + ".gz")
        if plain.is_file() and not plain.is_symlink():
            got = _sha256_file(plain)
        elif gz.is_file() and not gz.is_symlink():
            got = _sha256_gz_sized(gz)
        else:
            raise RetentionError(f"backup of {manifest.run_id} lacks {page.file}")
        if got != (page.sha256, page.bytes):
            raise RetentionError(f"backup copy of {manifest.run_id}/{page.file} does not reproduce the manifest")
    return copy


def execute_plan(raw_dir: Path, plans: list[RunPlan], now: datetime, action: str = "compress",
                 backup_dir: Path | None = None) -> None:
    """Apply ONE phase of the plan: action "compress" or "delete" (never both in one call).

    Pre-flight checks cover every run of the phase before anything changes; afterwards the first
    error stops the whole operation and is logged as "failed" (never as success).
    """
    decision = {"compress": "compress", "delete": "delete_pages"}.get(action)
    if decision is None:
        raise RetentionError(f"unknown retention action {action!r}")
    todo = [p for p in plans if p.decision == decision]
    for plan in todo:  # pre-flight: nothing has changed yet
        if plan.protection or plan.status == RUNNING:
            raise RetentionError(f"{plan.run_id} is protected ({plan.reason}); refusing to {action} it")
        if action == "delete" and plan.dependencies:
            raise RetentionError(f"{plan.run_id} is referenced by {plan.dependencies}; refusing to delete it")
        blocking = [x for x in plan.invalid if not x.startswith("stray temporary file")]
        if blocking:
            raise RetentionError(f"{plan.run_id} has invalid files, nothing was changed: {blocking}")
    backups: dict[str, Path] = {}
    if action == "delete" and todo:
        if backup_dir is None:
            raise RetentionError("deletion needs --backup-dir with a verified independent copy")
        for plan in todo:
            backups[plan.run_id] = verify_backup(raw_dir, plan.path, Manifest.read(plan.path / MANIFEST_NAME),
                                                 backup_dir)

    for plan in todo:
        manifest = Manifest.read(plan.path / MANIFEST_NAME)
        base = {"run_id": plan.run_id, "policy_as_of": now.isoformat(timespec="seconds")}
        try:
            if action == "compress":
                n = compress_run(plan.path, manifest, on_page=lambda e: _append_log(raw_dir, {**base, **e}))
                after = sum(p.stat().st_size for p in plan.path.glob("page_*.json.gz"))
                log.info("retention: compressed %d pages of %s (%.1f MB -> %.1f MB)", n, plan.run_id,
                         plan.bytes / 1e6, after / 1e6)
                _append_log(raw_dir, {**base, "action": "compress_run", "reason": plan.reason, "pages": n,
                                      "bytes_before": plan.bytes, "bytes_after": after, "result": "success"})
            else:
                for name in plan.files:
                    if not PAGE_NAME.fullmatch(name.removesuffix(".gz")):
                        raise RetentionError(f"refusing to delete unexpected file {name}")
                    target = plan.path / name
                    size = target.stat().st_size
                    target.unlink()
                    _append_log(raw_dir, {**base, "action": "delete_page", "file": str(target), "bytes": size,
                                          "backup": str(backups[plan.run_id] / name), "result": "deleted"})
                log.info("retention: deleted %d page files of %s (%.1f MB); manifest kept", len(plan.files),
                         plan.run_id, plan.bytes / 1e6)
                _append_log(raw_dir, {**base, "action": "delete_run_pages", "reason": plan.reason,
                                      "files": len(plan.files), "bytes": plan.bytes,
                                      "backup": str(backups[plan.run_id]), "result": "success"})
        except Exception as exc:
            _append_log(raw_dir, {**base, "action": action, "result": "failed", "error": str(exc)})
            raise


def format_plan(plans: list[RunPlan]) -> str:
    lines = ["run_id | status | type | age_days | decision | files | MB | reason"]
    for p in plans:
        lines.append(f"{p.run_id} | {p.status} | {p.snapshot_type} | {p.age_days} | {p.decision} | "
                     f"{len(p.files)} | {p.bytes / 1e6:.1f} | {p.reason}")
        if p.protection:
            lines.append(f"    PROTECTED: {', '.join(p.protection)}")
        if p.dependencies:
            lines.append(f"    DELETION BLOCKED, referenced by: {', '.join(p.dependencies)}")
        lines.extend(f"    INVALID: {problem}" for problem in p.invalid)
        verb = {"compress": "gzip", "delete_pages": "delete"}.get(p.decision)
        if verb:
            lines.extend(f"    would {verb}: {p.path / f}" for f in p.files)
        if p.bytes_after is not None:
            lines.append(f"    estimated: {p.bytes} -> {p.bytes_after} bytes (saves {p.bytes - p.bytes_after})")
    act = [p for p in plans if p.decision != "keep"]
    lines.append(f"{len(act)} run(s) would change, {sum(p.bytes for p in act) / 1e6:.1f} MB affected")
    return "\n".join(lines)


def cutoffs(now: datetime, keep_days: int, compress_after_days: int) -> str:
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    return (f"gzip runs started before {now - timedelta(days=compress_after_days):{fmt}}; "
            f"delete pages of runs started before {now - timedelta(days=keep_days):{fmt}}")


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


def downstream_dependencies(db_path: Path, data_dir: Path) -> dict[str, list[str]]:
    """Runs that current downstream artifacts point to (read-only); they are never deleted:
    the core.complaints lineage columns and the source run of every retained Parquet export."""
    import duckdb

    deps: dict[str, list[str]] = {}
    if db_path.exists():
        con = _connect_ro(db_path)
        try:
            rows = con.execute(
                "SELECT DISTINCT run_id FROM (SELECT first_loaded_run_id AS run_id FROM core.complaints "
                "UNION ALL SELECT last_changed_run_id FROM core.complaints) ORDER BY run_id"
            ).fetchall()
        except duckdb.CatalogException:
            rows = []  # schema not initialised yet
        finally:
            con.close()
        for (run_id,) in rows:
            deps.setdefault(run_id, []).append("core.complaints lineage")
    root = data_dir / "parquet" / "complaints"
    current = (root / "CURRENT").read_text(encoding="utf-8").strip() if (root / "CURRENT").is_file() else None
    for manifest in sorted(root.glob("versions/*/_export_manifest.json")):
        try:
            run_id = json.loads(manifest.read_text(encoding="utf-8")).get("source_run_id")
        except (OSError, ValueError) as exc:
            raise RetentionError(f"cannot read export manifest {manifest}: {exc}") from exc
        if run_id:
            label = "CURRENT Parquet export" if manifest.parent.name == current else "Parquet export"
            deps.setdefault(run_id, []).append(f"{label} {manifest.parent.name}")
    return deps


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_as_of(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc) if "T" in value else \
        datetime.fromisoformat(value + "T00:00:00").replace(tzinfo=timezone.utc)
