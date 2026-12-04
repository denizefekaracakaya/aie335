"""Field-level redaction of expired raw data (R10, decision D30). Dry run unless execute=True.

A run keeps the unchanged API records for 14 days. After that `zip_code` and `tags` are removed from
its pages; every other field and every record stays. Expiry is per run: the creation time in its
run_id + 14 days. Protected runs are not exempt, because a redacted run can still be loaded and
restored.

The same function handles the raw zone and every copy of it (backup, restore tests). The result
depends only on the original data, so a redacted copy has the same manifest as the redacted original.

Crash safety: the new manifest is written first as `redaction_journal.json`, then the pages are
replaced one by one, and finally the journal becomes manifest.json. A rerun continues from the
journal. Until then the loader and the retention command refuse the run. Replaced files are not
securely erased from the disk.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path

from .manifest import MANIFEST_NAME, Manifest
from .raw_storage import atomic_write_bytes, sha256_bytes, sha256_file
from .retention import GZIP_LEVEL, PAGE_NAME, RetentionError, _append_log, _run_time

REDACT_FIELDS = ("zip_code", "tags")
REDACT_AFTER = timedelta(days=14)
JOURNAL_NAME = "redaction_journal.json"
SUMS_NAME = "SHA256SUMS.txt"


@dataclass
class RedactionPlan:
    root: Path
    path: Path
    run_id: str
    due: datetime | None
    state: str  # retained | due | redacted | blocked
    pages_to_redact: int = 0
    problems: list[str] = field(default_factory=list)


def redact_page(data: bytes) -> bytes:
    """Remove the fields from every record. Unchanged bytes are returned if there is nothing to remove."""
    doc = json.loads(data)
    removed = False
    for hit in doc["hits"]["hits"]:
        for name in REDACT_FIELDS:
            if name in hit["_source"]:
                del hit["_source"][name]
                removed = True
    return json.dumps(doc, separators=(",", ":")).encode("ascii") if removed else data


def _read_page(path: Path) -> bytes:
    data = path.read_bytes()
    return gzip.decompress(data) if path.name.endswith(".gz") else data


def _write_page(path: Path, data: bytes) -> None:
    if path.name.endswith(".gz"):
        buffer = io.BytesIO()
        with gzip.GzipFile(filename="", mode="wb", fileobj=buffer, compresslevel=GZIP_LEVEL, mtime=0) as gz:
            gz.write(data)
        data = buffer.getvalue()
    atomic_write_bytes(path, data, overwrite=True)


def _page_files(path: Path) -> list[Path]:
    return sorted(p for p in path.iterdir() if PAGE_NAME.fullmatch(p.name.removesuffix(".gz")))


def _check_files(path: Path, manifest: Manifest | None, target: Manifest | None) -> list[str]:
    """Anything that could hide unredacted data, or a page that is not what its manifest says."""
    pages = _page_files(path)
    known = {p.name for p in pages} | {MANIFEST_NAME, JOURNAL_NAME, JOURNAL_NAME + ".tmp"}
    if target:  # an interrupted redaction may have left the temporary file of a page
        known |= {p.name + ".tmp" for p in pages}
    problems = [f"unexpected file {p.name}" for p in sorted(path.iterdir()) if p.name not in known or p.is_symlink()]
    names = [p.name.removesuffix(".gz") for p in pages]
    problems += [f"{n}: both original and archive exist" for n in sorted({n for n in names if names.count(n) > 1})]
    if manifest and pages:  # without any page there is nothing to redact
        expected = {p.file: {p.sha256} for p in manifest.pages}
        for p in target.pages if target else []:
            expected[p.file].add(p.sha256)
        problems += [f"{n}: missing" for n in sorted(expected.keys() - set(names))]
        problems += [f"{n}: not in the manifest" for n in sorted(set(names) - expected.keys())]
        for p in pages:
            name = p.name.removesuffix(".gz")
            try:
                if name in expected and sha256_bytes(_read_page(p)) not in expected[name]:
                    problems.append(f"{p.name}: does not match the manifest SHA-256")
            except (OSError, EOFError) as exc:
                problems.append(f"{p.name}: unreadable ({exc})")
    return problems


def _load_manifests(path: Path) -> tuple[Manifest | None, Manifest | None]:
    read = [Manifest.read(path / n) if (path / n).is_file() else None for n in (MANIFEST_NAME, JOURNAL_NAME)]
    return read[0], read[1]


def plan_redaction(root: Path, now: datetime) -> list[RedactionPlan]:
    """Read-only: the state of every run directory below `root` (with or without a manifest)."""
    dirs = sorted(p for p in root.glob("extract_date=*/run_id=*") if p.is_dir())
    if not dirs:
        raise RetentionError(f"no extraction runs found under {root}")
    plans = []
    for path in dirs:
        run_id = path.name.split("=", 1)[1]
        created = _run_time(run_id)
        plan = RedactionPlan(root, path, run_id, created + REDACT_AFTER if created else None, "retained")
        plans.append(plan)
        if created is None:
            plan.state, plan.problems = "blocked", ["run_id is not a timestamp, expiry unknown"]
        elif now >= plan.due:
            try:
                manifest, target = _load_manifests(path)
                plan.problems = _check_files(path, manifest, target)
                if manifest and manifest.redaction and not target:
                    plan.state = "redacted"  # the hashes were just checked, so the pages are the redacted ones
                elif not plan.problems:
                    plan.pages_to_redact = sum(redact_page(d) is not d for d in map(_read_page, _page_files(path)))
                    plan.state = "due" if plan.pages_to_redact or target else "redacted"
            except (ValueError, TypeError, KeyError, OSError, EOFError) as exc:
                plan.problems.append(f"unreadable: {type(exc).__name__}: {exc}")
            if plan.problems:
                plan.state = "blocked"
    return plans


def _redacted_manifest(path: Path, manifest: Manifest, due: datetime) -> Manifest:
    present = {p.name.removesuffix(".gz"): p for p in _page_files(path)}
    pages = []
    for page in manifest.pages:
        data = redact_page(_read_page(present[page.file]))
        pages.append(replace(page, sha256=sha256_bytes(data), bytes=len(data)))
    return replace(manifest, pages=pages, total_bytes=sum(p.bytes for p in pages),
                   redaction={"fields": list(REDACT_FIELDS), "due_at": due.isoformat(timespec="seconds")})


def redact_run(plan: RedactionPlan) -> int:
    """Redact one run in place; returns the number of pages rewritten."""
    path = plan.path
    manifest, target = _load_manifests(path)
    if manifest and not target:
        target = _redacted_manifest(path, manifest, plan.due)
        atomic_write_bytes(path / JOURNAL_NAME, target.to_json_bytes(), overwrite=True)
    rewritten = 0
    for p in _page_files(path):
        data = _read_page(p)
        redacted = redact_page(data)
        if redacted is not data:
            _write_page(p, redacted)
            rewritten += 1
    after = _check_files(path, target, None)
    if after or any(redact_page(d) is not d for d in map(_read_page, _page_files(path))):
        raise RetentionError(f"{path}: verification after redaction failed: {after or 'fields still present'}")
    if target:
        os.replace(path / JOURNAL_NAME, path / MANIFEST_NAME)
    return rewritten


def _refresh_checksum_list(root: Path, run_dirs: list[Path]) -> None:
    """Update the lines of redacted runs in a backup's SHA256SUMS.txt; all other lines stay."""
    sums = root / SUMS_NAME
    if not sums.is_file():
        return
    prefixes = tuple(d.relative_to(root).as_posix() + "/" for d in run_dirs)
    lines = []
    for line in sums.read_text(encoding="utf-8").splitlines():
        digest, name = line.split("  ", 1)
        if name.startswith(prefixes) and (root / name).is_file():
            digest = sha256_file(root / name)
        lines.append(f"{digest}  {name}\n")
    atomic_write_bytes(sums, "".join(lines).encode("utf-8"), overwrite=True)


def execute_redaction(roots: list[Path], now: datetime, log_dir: Path) -> list[RedactionPlan]:
    """Redact every expired run in all roots. Nothing changes if any run in any root is blocked."""
    plans = [p for root in roots for p in plan_redaction(root, now)]
    blocked = {str(p.path): p.problems for p in plans if p.state == "blocked"}
    if blocked:
        raise RetentionError(f"nothing was changed, blocked runs: {blocked}")
    for plan in plans:
        if plan.state != "due":
            continue
        entry = {"action": "redact_run", "run_id": plan.run_id, "path": str(plan.path), "fields": list(REDACT_FIELDS)}
        try:
            pages = redact_run(plan)
        except Exception as exc:
            _append_log(log_dir, {**entry, "result": "failed", "error": str(exc)})
            raise
        _append_log(log_dir, {**entry, "pages": pages, "result": "success"})
    for root in roots:
        expired = [p.path for p in plans if p.root == root and p.state in ("due", "redacted")]
        if expired:
            _refresh_checksum_list(root, expired)
    after = [p for root in roots for p in plan_redaction(root, now)]
    manifests: dict[str, set[str]] = {}
    for p in after:
        if p.state == "redacted" and (p.path / MANIFEST_NAME).is_file():
            digest = hashlib.sha256((p.path / MANIFEST_NAME).read_bytes()).hexdigest()
            manifests.setdefault(p.run_id, set()).add(digest)
    differing = sorted(run_id for run_id, digests in manifests.items() if len(digests) > 1)
    if differing:
        raise RetentionError(f"copies of these runs are redacted but their manifests differ: {differing}")
    return after


def format_redaction(plans: list[RedactionPlan]) -> str:
    lines = ["run_id | redaction due (UTC) | state | pages to redact | location"]
    for p in plans:
        due = f"{p.due:%Y-%m-%dT%H:%M:%SZ}" if p.due else "unknown"
        lines.append(f"{p.run_id} | {due} | {p.state} | {p.pages_to_redact} | {p.root}")
        lines.extend(f"    BLOCKED: {problem}" for problem in p.problems)
    return "\n".join(lines)
