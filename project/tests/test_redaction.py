"""14-day redaction of zip_code / tags, on temporary raw zones only."""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
from datetime import datetime, timedelta, timezone

import pytest

from cfpb_pipeline import cli, redaction
from cfpb_pipeline.manifest import Manifest
from cfpb_pipeline.redaction import JOURNAL_NAME, execute_redaction, plan_redaction
from cfpb_pipeline.retention import LOG_NAME, RetentionError, compress_run, restore_run, verify_backup
from cfpb_pipeline.snapshot import LoadError, load_snapshot, validate_manifest

from conftest import TEST_SCOPE, complaint, write_run

OLD, NEW = "20261201T205708Z", "20261201T235716Z"
OLD_DUE = datetime(2026, 12, 15, 20, 57, 8, tzinfo=timezone.utc)
RECS = [{**complaint(i, day=1 + i), "tags": "Older American"} for i in range(5)]  # 3 pages


@pytest.fixture
def raw(tmp_path):
    raw = tmp_path / "raw"
    write_run(raw, OLD, RECS)
    write_run(raw, NEW, RECS)  # created 3 hours later: expires 3 hours later
    return raw


def run_dir(root, run_id):
    return next(root.glob(f"*/run_id={run_id}"))


def tree(root):
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*")
            if p.is_file() and p.name != LOG_NAME}


def records(path):
    pages = sorted(p for p in path.iterdir() if p.name.startswith("page_"))
    data = [gzip.decompress(p.read_bytes()) if p.suffix == ".gz" else p.read_bytes() for p in pages]
    return [h["_source"] for d in data for h in json.loads(d)["hits"]["hits"]]


def states(root, now):
    return {p.run_id: p.state for p in plan_redaction(root, now)}


def test_expiry_boundary_is_calculated_per_run(raw):
    assert states(raw, OLD_DUE - timedelta(seconds=1)) == {OLD: "retained", NEW: "retained"}
    assert states(raw, OLD_DUE) == {OLD: "due", NEW: "retained"}
    assert states(raw, datetime(2026, 12, 15, 23, 57, 16, tzinfo=timezone.utc)) == {OLD: "due", NEW: "due"}


def test_only_the_two_fields_of_the_expired_run_are_removed(raw):
    young = tree(run_dir(raw, NEW))
    execute_redaction([raw], OLD_DUE, raw)
    expected = [{k: v for k, v in r.items() if k not in ("zip_code", "tags")} for r in RECS]
    assert records(run_dir(raw, OLD)) == expected
    assert tree(run_dir(raw, NEW)) == young  # not expired: original bytes
    assert states(raw, OLD_DUE) == {OLD: "redacted", NEW: "retained"}


def test_manifest_is_regenerated_and_valid(raw):
    before = Manifest.read(run_dir(raw, OLD) / "manifest.json")
    execute_redaction([raw], OLD_DUE, raw)
    after = validate_manifest(run_dir(raw, OLD), TEST_SCOPE)  # checks every SHA-256 and size
    assert after.redaction == {"fields": ["zip_code", "tags"], "due_at": "2026-12-15T20:57:08+00:00"}
    assert after.total_bytes == sum(p.bytes for p in after.pages)
    assert after.record_count == before.record_count and after.started_at == before.started_at
    assert not {p.sha256 for p in before.pages} & {p.sha256 for p in after.pages}


def test_redacted_run_loads_the_same_complaints(raw, con, accepted):
    assert load_snapshot(con, run_dir(raw, OLD), TEST_SCOPE, accepted).inserted == 5
    execute_redaction([raw], OLD_DUE, raw)
    again = load_snapshot(con, run_dir(raw, OLD), TEST_SCOPE, accepted, reprocess=True)
    assert (again.inserted, again.updated, again.unchanged) == (0, 0, 5)  # content hashes unchanged


def test_compressed_run_backup_and_restore_stay_consistent(raw, tmp_path):
    backup = tmp_path / "backup"
    shutil.copytree(raw, backup)
    sums = [f"{hashlib.sha256(b).hexdigest()}  {name}" for name, b in tree(backup).items()]
    (backup / "SHA256SUMS.txt").write_bytes("\r\n".join(sums).encode())  # as written on Windows
    live = run_dir(raw, OLD)
    compress_run(live, Manifest.read(live / "manifest.json"))
    execute_redaction([raw, backup], OLD_DUE, raw)
    assert verify_backup(raw, live, Manifest.read(live / "manifest.json"), backup) == run_dir(backup, OLD)
    for line in (backup / "SHA256SUMS.txt").read_text().splitlines():
        digest, name = line.split("  ")
        assert hashlib.sha256((backup / name).read_bytes()).hexdigest() == digest
    assert restore_run(live) == 3
    assert tree(live) == tree(run_dir(backup, OLD))
    assert not any("zip_code" in r or "tags" in r for r in records(live))


def test_copy_without_manifest_is_redacted(raw, tmp_path):
    copy = tmp_path / "restore_test"
    shutil.copytree(raw, copy, ignore=shutil.ignore_patterns("manifest.json"))
    execute_redaction([raw, copy], OLD_DUE, raw)
    assert records(run_dir(copy, OLD)) == records(run_dir(raw, OLD))


@pytest.mark.parametrize("damage", ["corrupt", "missing", "stray", "unreadable_manifest"])
def test_a_blocked_copy_stops_everything_before_any_change(raw, tmp_path, damage):
    copy = tmp_path / "copy"
    shutil.copytree(raw, copy)
    page = run_dir(copy, OLD) / "page_00002.json"
    if damage == "corrupt":
        page.write_bytes(page.read_bytes().replace(b"12345", b"54321"))
    elif damage == "missing":
        page.unlink()
    elif damage == "stray":  # could hold unredacted records
        (page.parent / "page_00002.json.tmp").write_bytes(page.read_bytes())
    else:
        (page.parent / "manifest.json").write_text("{")
    before = tree(raw), tree(copy)
    assert states(copy, OLD_DUE)[OLD] == "blocked"
    with pytest.raises(RetentionError, match="nothing was changed"):
        execute_redaction([raw, copy], OLD_DUE, raw)
    assert (tree(raw), tree(copy)) == before


def test_interrupted_redaction_is_refused_by_the_loader_and_then_completed(raw, tmp_path, monkeypatch, con, accepted):
    reference = tmp_path / "reference"
    shutil.copytree(raw, reference)
    execute_redaction([reference], OLD_DUE, reference)
    real, calls = redaction._write_page, []

    def crash_on_second(path, data):
        calls.append(path)
        if len(calls) == 2:
            path.with_name(path.name + ".tmp").write_bytes(b"half")
            raise OSError("power loss")
        real(path, data)

    monkeypatch.setattr(redaction, "_write_page", crash_on_second)
    with pytest.raises(OSError, match="power loss"):
        execute_redaction([raw], OLD_DUE, raw)
    log = [json.loads(line) for line in (raw / LOG_NAME).read_text().splitlines()]
    assert [e["result"] for e in log] == ["failed"]
    assert (run_dir(raw, OLD) / JOURNAL_NAME).exists()
    with pytest.raises(LoadError):
        load_snapshot(con, run_dir(raw, OLD), TEST_SCOPE, accepted)
    monkeypatch.setattr(redaction, "_write_page", real)
    execute_redaction([raw], OLD_DUE, raw)
    assert tree(raw) == tree(reference)


def test_repeated_redaction_changes_nothing(raw):
    execute_redaction([raw], OLD_DUE, raw)
    before = tree(raw)
    execute_redaction([raw], OLD_DUE, raw)
    assert tree(raw) == before


def test_wrong_copy_path_is_an_error(raw, tmp_path):
    before = tree(raw)
    with pytest.raises(RetentionError, match="no extraction runs"):
        execute_redaction([raw, tmp_path / "typo"], OLD_DUE, raw)
    assert tree(raw) == before


def test_cli(raw, tmp_path, monkeypatch, capsys):
    copy = tmp_path / "copy"
    shutil.copytree(raw, copy)
    monkeypatch.setenv("CFPB_RAW_DIR", str(raw))
    before = tree(raw)
    assert cli.main(["redact", "--copy", str(copy), "--as-of", "2026-12-15T20:57:08"]) == 0
    out = capsys.readouterr().out
    assert "DRY RUN" in out and f"{OLD} | 2026-12-15T20:57:08Z | due | 3" in out
    assert cli.main(["redact", "--execute", "--as-of", "2026-12-20"]) == 2
    assert tree(raw) == before
    monkeypatch.setattr(cli, "utc_now", lambda: OLD_DUE)
    assert cli.main(["redact", "--execute", "--copy", str(copy)]) == 0
    assert states(raw, OLD_DUE)[OLD] == states(copy, OLD_DUE)[OLD] == "redacted"
