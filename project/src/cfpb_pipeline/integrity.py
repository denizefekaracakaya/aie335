"""Read-only health report of the raw zone and its copies (R10, decision D31). Never changes a file.

`cfpb-pipeline check-raw` answers, from the files alone:

* Is every page of every finished run intact? Each page (`page_NNNNN.json` or its lossless
  `.json.gz`) must reproduce the SHA-256 and size recorded in the run's manifest.
* Are the copies of the raw zone (CFPB_RAW_COPIES: backups, restore tests) reachable and intact,
  and does each run in a copy carry the same page hashes as the same run in the raw zone? A copy
  is a point-in-time copy, so runs extracted after it was made are reported, not counted as errors.
* Is ingestion fresh? The newest successful extraction must be younger than `max_age_hours`
  (default 26: the DAG runs daily at 18:00 UTC). If the computer, Docker or the scheduler was off,
  this is what turns red: no extraction is ever assumed to have happened.
* Is there enough free disk space for the next snapshots?

Exit code 1 on any problem, so the Airflow task and the Windows scheduled task fail visibly.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from .manifest import MANIFEST_NAME, RUNNING, SUCCESS, Manifest
from .retention import _run_time, _sha256_file, _sha256_gz_sized
from .snapshot import list_runs

STUCK_AFTER = timedelta(hours=3)  # longer than the DAG's 2 h run timeout: a "running" run that old crashed


@dataclass
class RootReport:
    root: Path
    reachable: bool
    runs: int = 0
    pages_verified: int = 0
    bytes: int = 0
    problems: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    manifests: dict[str, Manifest] = field(default_factory=dict)
    pages_only: set[str] = field(default_factory=set)  # run folders of a copy without a manifest


def verify_run(path: Path, m: Manifest) -> tuple[int, list[str]]:
    """(pages verified, problems) for one run; every page is hashed in full."""
    problems: list[str] = []
    allowed = {MANIFEST_NAME} | {p.file for p in m.pages} | {p.file + ".gz" for p in m.pages}
    for f in sorted(path.iterdir()):
        if f.is_symlink() or f.name not in allowed:
            problems.append(f"unexpected file {f.name}")
    verified = 0
    for page in m.pages:
        src, gz = path / page.file, path / (page.file + ".gz")
        if src.exists():
            ok = _sha256_file(src) == (page.sha256, page.bytes)
        elif gz.exists():
            ok = _sha256_gz_sized(gz) == (page.sha256, page.bytes)
        else:
            problems.append(f"{page.file}: missing")
            continue
        if ok:
            verified += 1
        else:
            problems.append(f"{page.file}: does not match the manifest SHA-256/size")
    if m.status == SUCCESS and len(m.pages) != m.page_count:
        problems.append(f"manifest lists {len(m.pages)} pages but page_count={m.page_count}")
    return verified, problems


def verify_pages_only(path: Path, reference: Manifest) -> tuple[int, list[str], str | None]:
    """A copy of some pages without a manifest (e.g. a restore test): check them against the raw zone's."""
    by_name = {p.file: p for p in reference.pages} | {p.file + ".gz": p for p in reference.pages}
    problems, verified = [], 0
    for f in sorted(path.iterdir()):
        page = by_name.get(f.name)
        if page is None or f.is_symlink():
            problems.append(f"unexpected file {f.name}")
            continue
        digest = _sha256_gz_sized(f) if f.name.endswith(".gz") else _sha256_file(f)
        if digest == (page.sha256, page.bytes):
            verified += 1
        else:
            problems.append(f"{f.name}: does not match the raw zone's manifest SHA-256/size")
    note = None if verified == len(reference.pages) else (
        f"{path.name}: no manifest, {verified} of {len(reference.pages)} pages present (partial copy)")
    return verified, problems, note


def check_root(root: Path, now: datetime, reference: dict[str, Manifest] | None = None) -> RootReport:
    """`reference`: the raw zone's manifests, used for run folders of a copy that have none."""
    if not root.is_dir():
        return RootReport(root, reachable=False)
    report = RootReport(root, reachable=True)
    runs = list_runs(root)
    seen = {path.resolve() for path, _ in runs}
    for run_dir in sorted(root.glob("extract_date=*/run_id=*")):
        if not run_dir.is_dir() or run_dir.resolve() in seen:
            continue
        run_id = run_dir.name.split("=", 1)[1]
        if reference and run_id in reference:
            verified, problems, note = verify_pages_only(run_dir, reference[run_id])
            report.pages_only.add(run_id)
            report.pages_verified += verified
            report.bytes += sum(f.stat().st_size for f in run_dir.iterdir() if f.is_file())
            report.problems += [f"{run_id}: {p}" for p in problems]
            report.notes += [note] if note else []
        else:
            report.problems.append(f"{run_dir.name}: {MANIFEST_NAME} missing or unreadable")
    for path, m in runs:
        report.runs += 1
        report.manifests[m.run_id] = m
        report.bytes += sum(f.stat().st_size for f in path.iterdir() if f.is_file())
        if m.status == RUNNING:
            started = _run_time(m.run_id)
            if started and now - started > STUCK_AFTER:
                report.problems.append(f"{m.run_id}: manifest still says running after "
                                       f"{(now - started) / timedelta(hours=1):.0f} h (crashed extraction?)")
            else:
                report.notes.append(f"{m.run_id}: extraction in progress, not verified yet")
            continue
        verified, problems = verify_run(path, m)
        report.pages_verified += verified
        report.problems += [f"{m.run_id}: {p}" for p in problems]
    return report


def compare_copy(raw: RootReport, copy: RootReport) -> None:
    """A run present in both places must have the same pages with the same hashes."""
    for run_id, m in copy.manifests.items():
        original = raw.manifests.get(run_id)
        if original is None:
            copy.notes.append(f"{run_id}: only in this copy, not in the raw zone")
        elif [(p.file, p.sha256) for p in m.pages] != [(p.file, p.sha256) for p in original.pages]:
            copy.problems.append(f"{run_id}: page hashes differ from the raw zone")
    held = copy.manifests.keys() | copy.pages_only
    missing = sorted(r for r, m in raw.manifests.items() if r not in held and m.status == SUCCESS)
    if missing:
        copy.notes.append(f"{len(missing)} successful run(s) of the raw zone are not in this copy "
                          f"(newer than the copy?): {', '.join(missing)}")


def ingestion_status(raw: RootReport, now: datetime, max_age_hours: float) -> tuple[dict, list[str]]:
    runs = sorted(raw.manifests.values(), key=lambda m: m.run_id)
    ok = [m for m in runs if m.status == SUCCESS]
    not_ok = [m for m in runs if m.status not in (SUCCESS, RUNNING)]
    status: dict = {"last_success": None, "last_failure": None}
    problems: list[str] = []
    full = [m for m in ok if m.snapshot_type == "full"]
    if full:
        status["last_full_snapshot"] = {"run_id": full[-1].run_id, "records": full[-1].record_count,
                                        "pages": full[-1].page_count, "duration_s": _duration(full[-1])}
    if ok:
        m = ok[-1]
        age = (now - _run_time(m.run_id)) / timedelta(hours=1)
        status["last_success"] = {"run_id": m.run_id, "snapshot_type": m.snapshot_type,
                                  "records": m.record_count, "pages": m.page_count,
                                  "started_at": m.started_at, "finished_at": m.finished_at,
                                  "duration_s": _duration(m), "age_hours": round(age, 1)}
        if age > max_age_hours:
            problems.append(f"ingestion is stale: the newest successful extraction {m.run_id} is "
                            f"{age:.1f} h old (limit {max_age_hours:g} h)")
    else:
        problems.append("no successful extraction in the raw zone")
    if not_ok:
        m = not_ok[-1]
        status["last_failure"] = {"run_id": m.run_id, "status": m.status, "error": m.error}
    return status, problems


def _duration(m: Manifest) -> float | None:
    try:
        return (datetime.fromisoformat(m.finished_at.replace("Z", "+00:00"))
                - datetime.fromisoformat(m.started_at.replace("Z", "+00:00"))).total_seconds()
    except (AttributeError, ValueError):
        return None


def disk_status(raw: RootReport, min_free_gb: float) -> tuple[dict, list[str]]:
    usage = shutil.disk_usage(raw.root)
    full = [m for m in raw.manifests.values() if m.status == SUCCESS and m.snapshot_type == "full"]
    per_full = max((m.total_bytes for m in full), default=0)
    status = {"free_bytes": usage.free, "raw_zone_bytes": raw.bytes, "largest_full_snapshot_bytes": per_full}
    problems = []
    if usage.free < min_free_gb * 1e9:
        problems.append(f"only {usage.free / 1e9:.1f} GB free on the raw zone's disk (limit {min_free_gb:g} GB)")
    return status, problems


def check_raw(raw_dir: Path, copies: list[Path], now: datetime, *, max_age_hours: float = 26,
              min_free_gb: float = 5, require_copies: bool = False) -> dict:
    raw = check_root(raw_dir, now)
    if not raw.reachable:
        return {"ok": False, "problems": [f"raw zone {raw_dir} does not exist"], "roots": []}
    reports = [raw]
    problems = [f"raw zone: {p}" for p in raw.problems]
    for c in copies:
        rep = check_root(c, now, reference=raw.manifests)
        reports.append(rep)
        if not rep.reachable:
            if require_copies:  # otherwise the report's "NOT REACHABLE" line for this copy is enough
                problems.append(f"copy NOT REACHABLE, not checked: {c}")
            continue
        compare_copy(raw, rep)
        problems += [f"copy {c}: {p}" for p in rep.problems]
    ingestion, ing_problems = ingestion_status(raw, now, max_age_hours)
    disk, disk_problems = disk_status(raw, min_free_gb)
    problems += ing_problems + disk_problems
    return {
        "ok": not problems,
        "checked_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "problems": problems,
        "ingestion": ingestion,
        "disk": disk,
        "roots": [{"root": str(r.root), "reachable": r.reachable, "runs": r.runs,
                   "pages_verified": r.pages_verified, "bytes": r.bytes, "problems": r.problems,
                   "notes": r.notes} for r in reports],
    }


def format_report(result: dict) -> str:
    lines = [f"raw-zone check at {result.get('checked_at', '?')}: " + ("OK" if result["ok"] else "PROBLEMS FOUND")]
    for r in result["roots"]:
        if r["reachable"]:
            lines.append(f"{r['root']}: {r['runs']} runs, {r['pages_verified']} pages verified (SHA-256), "
                         f"{r['bytes'] / 1e6:.1f} MB")
        else:
            lines.append(f"{r['root']}: NOT REACHABLE, not checked")
        lines += [f"    note: {n}" for n in r["notes"]]
    ing = result.get("ingestion", {})
    if ing.get("last_success"):
        s = ing["last_success"]
        lines.append(f"last successful extraction: {s['run_id']} ({s['snapshot_type']}, {s['records']} records, "
                     f"{s['pages']} pages, {s['duration_s']} s), {s['age_hours']} h ago")
    if ing.get("last_full_snapshot"):
        s = ing["last_full_snapshot"]
        lines.append(f"last full snapshot: {s['run_id']} ({s['records']} records, {s['pages']} pages, "
                     f"{s['duration_s']} s)")
    if ing.get("last_failure"):
        f = ing["last_failure"]
        lines.append(f"last failed extraction: {f['run_id']} ({f['status']}): {f['error']}")
    if "disk" in result:
        d = result["disk"]
        lines.append(f"disk: {d['free_bytes'] / 1e9:.1f} GB free, raw zone {d['raw_zone_bytes'] / 1e6:.1f} MB, "
                     f"largest full snapshot {d['largest_full_snapshot_bytes'] / 1e6:.1f} MB")
    lines += [f"PROBLEM: {p}" for p in result["problems"]]
    return "\n".join(lines)
