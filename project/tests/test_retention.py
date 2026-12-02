"""Raw-zone retention: dry run, protection rules, verified gzip, idempotency, interruption, restore."""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
from datetime import datetime, timezone

import pytest

from cfpb_pipeline import cli
from cfpb_pipeline.retention import (LOG_NAME, RetentionError, compress_run, execute_plan, plan_retention,
                                     protected_from_db, restore_run)
from cfpb_pipeline.manifest import Manifest
from cfpb_pipeline.snapshot import LoadError, load_snapshot

from conftest import TEST_SCOPE, complaint, write_run

NOW = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
RECS = [complaint(i, day=1 + i) for i in range(5)]  # 3 pages of page_size 2


def tree(raw):
    return {p.relative_to(raw).as_posix(): p.read_bytes() for p in raw.rglob("*") if p.is_file()}


@pytest.fixture
def raw(tmp_path):
    raw = tmp_path / "raw"
    write_run(raw, "20261201T000000Z", RECS)                      # 30.5 days: delete pages
    write_run(raw, "20261205T000000Z", RECS, status="failed")     # 26.5 days, failed: delete pages
    write_run(raw, "20261210T000000Z", RECS)                      # 21.5 days, but latest load: protected
    write_run(raw, "20261222T000000Z", RECS)                      # 9.5 days: compress
    write_run(raw, "20261223T000000Z", RECS, status="partial")    # 8.5 days, partial: keep
    write_run(raw, "20261225T000000Z", RECS, window=("2026-11-02", "2026-11-08"))  # backfill, 6.5 d: compress
    write_run(raw, "20261231T000000Z", RECS)                      # 0.5 days, newest full: protected
    write_run(raw, "20261101T000000Z", RECS, status="running")    # stale "running": never touched
    return raw


def decisions(plans):
    return {p.run_id: p.decision for p in plans}


def test_plan_applies_policy_and_protection(raw):
    plans = plan_retention(raw, {"20261210T000000Z"}, NOW)
    assert decisions(plans) == {
        "20261101T000000Z": "keep",
        "20261201T000000Z": "delete_pages",
        "20261205T000000Z": "delete_pages",
        "20261210T000000Z": "keep",
        "20261222T000000Z": "compress",
        "20261223T000000Z": "keep",
        "20261225T000000Z": "compress",
        "20261231T000000Z": "keep",
    }
    reasons = {p.run_id: p.reason for p in plans}
    assert reasons["20261210T000000Z"] == "latest successful DuckDB load"
    assert reasons["20261231T000000Z"] == "newest successful full snapshot"
    assert "running" in reasons["20261101T000000Z"]


def test_dry_run_changes_nothing(raw):
    before = tree(raw)
    plan_retention(raw, {"20261210T000000Z"}, NOW)
    assert tree(raw) == before


def test_execute_compresses_verifies_and_keeps_manifests(raw, tmp_path):
    backup = tmp_path / "backup"
    shutil.copytree(raw, backup)  # the independent copy the deletion phase verifies against
    manifests_before = {p: p.read_bytes() for p in raw.rglob("manifest.json")}
    execute_plan(raw, plan_retention(raw, {"20261210T000000Z"}, NOW), NOW)  # phase 1: compress only
    old = next(raw.glob("*/run_id=20261201T000000Z"))
    assert len(list(old.glob("page_*.json"))) == 3  # the compress phase never deletes
    run = next(raw.glob("*/run_id=20261222T000000Z"))
    assert sorted(p.name for p in run.iterdir()) == [
        "manifest.json", "page_00001.json.gz", "page_00002.json.gz", "page_00003.json.gz"]
    m = Manifest.read(run / "manifest.json")
    for page in m.pages:  # gzip content == original bytes recorded in the manifest
        assert hashlib.sha256(gzip.decompress((run / (page.file + ".gz")).read_bytes())).hexdigest() == page.sha256
    # phase 2: delete only, after verifying the backup
    execute_plan(raw, plan_retention(raw, {"20261210T000000Z"}, NOW), NOW, action="delete", backup_dir=backup)
    assert [p.name for p in old.iterdir()] == ["manifest.json"]
    protected = next(raw.glob("*/run_id=20261210T000000Z"))
    assert len(list(protected.glob("page_*.json"))) == 3  # untouched
    stale_running = next(raw.glob("*/run_id=20261101T000000Z"))
    assert len(list(stale_running.glob("page_*.json"))) == 3
    assert {p: p.read_bytes() for p in raw.rglob("manifest.json")} == manifests_before
    log = [json.loads(line) for line in (raw / LOG_NAME).read_text().splitlines()]
    assert sorted(e["run_id"] for e in log if e["action"] in ("compress_run", "delete_run_pages")) == [
        "20261201T000000Z", "20261205T000000Z", "20261222T000000Z", "20261225T000000Z"]
    assert all(e["result"] in ("verified", "deleted", "success") for e in log)
    pages = [e for e in log if e["action"] == "compress_page"]
    assert len(pages) == 6 and all(e["sha256"] and e["original_bytes"] > 0 and e["compressed_bytes"] > 0
                                   for e in pages)


def test_execute_is_idempotent(raw, tmp_path):
    backup = tmp_path / "backup"
    shutil.copytree(raw, backup)
    execute_plan(raw, plan_retention(raw, {"20261210T000000Z"}, NOW), NOW)
    execute_plan(raw, plan_retention(raw, {"20261210T000000Z"}, NOW), NOW, action="delete", backup_dir=backup)
    after_first = tree(raw)
    second = plan_retention(raw, {"20261210T000000Z"}, NOW)
    assert all(p.decision == "keep" for p in second)
    execute_plan(raw, second, NOW)
    execute_plan(raw, second, NOW, action="delete", backup_dir=backup)
    assert tree(raw) == after_first


def test_interrupted_compression_is_recovered(raw):
    run = next(raw.glob("*/run_id=20261222T000000Z"))
    m = Manifest.read(run / "manifest.json")
    # page 1: crash before the rename (stray .tmp); page 2: crash after rename, before unlink;
    # page 3: a corrupt .gz next to the original
    (run / "page_00001.json.gz.tmp").write_bytes(b"partial garbage")
    (run / "page_00002.json.gz").write_bytes(gzip.compress((run / "page_00002.json").read_bytes()))
    (run / "page_00003.json.gz").write_bytes(b"not gzip at all")
    with pytest.raises(Exception):
        gzip.decompress((run / "page_00003.json.gz").read_bytes())
    try:
        compress_run(run, m)
    except (OSError, EOFError, gzip.BadGzipFile):
        pytest.fail("compress_run must handle a corrupt .gz itself")
    assert sorted(p.name for p in run.iterdir()) == [
        "manifest.json", "page_00001.json.gz", "page_00002.json.gz", "page_00003.json.gz"]


def test_compressed_run_is_refused_by_loader_until_restored(raw, con, accepted):
    run = next(raw.glob("*/run_id=20261222T000000Z"))
    original = {p.name: p.read_bytes() for p in run.glob("page_*.json")}
    compress_run(run, Manifest.read(run / "manifest.json"))
    with pytest.raises(LoadError, match="retention --restore 20261222T000000Z"):
        load_snapshot(con, run, TEST_SCOPE, accepted)
    assert restore_run(run) == 3
    assert {p.name: p.read_bytes() for p in run.glob("page_*.json")} == original  # exact bytes back
    assert load_snapshot(con, run, TEST_SCOPE, accepted).inserted == 5


def test_restore_detects_corruption(raw):
    run = next(raw.glob("*/run_id=20261222T000000Z"))
    compress_run(run, Manifest.read(run / "manifest.json"))
    (run / "page_00001.json.gz").write_bytes(gzip.compress(b"tampered"))
    with pytest.raises(RetentionError, match="does not reproduce"):
        restore_run(run)
    assert not (run / "page_00001.json").exists()


def test_invalid_policy_rejected(raw):
    with pytest.raises(RetentionError):
        plan_retention(raw, set(), NOW, keep_days=1, compress_after_days=1)


def test_protected_run_comes_from_latest_successful_load(tmp_path, accepted):
    import duckdb

    raw = tmp_path / "raw"
    db = tmp_path / "w.duckdb"
    con = duckdb.connect(str(db))
    load_snapshot(con, write_run(raw, "20261201T000000Z", RECS), TEST_SCOPE, accepted)
    load_snapshot(con, write_run(raw, "20261202T000000Z", RECS), TEST_SCOPE, accepted)
    con.close()
    assert protected_from_db(db) == {"20261202T000000Z"}
    assert protected_from_db(tmp_path / "missing.duckdb") == set()


def test_cli_retention_defaults_to_dry_run(tmp_path, monkeypatch, raw, capsys):
    monkeypatch.setenv("CFPB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("CFPB_DB_PATH", str(tmp_path / "none.duckdb"))
    target = tmp_path / "data" / "raw" / "cfpb"
    target.parent.mkdir(parents=True)
    raw.rename(target)
    before = tree(target)
    assert cli.main(["retention", "--as-of", "2026-12-31"]) == 0
    out = capsys.readouterr().out
    assert "DRY RUN" in out and "would delete:" in out and "would gzip:" in out
    # The header lists every protected run, including the newest full snapshot (audit finding:
    # it used to show only the run protected by the DuckDB load, here none).
    header = out.splitlines()[0]
    assert "protected: ['20261231T000000Z']" in header
    assert tree(target) == before
    assert cli.main(["retention", "--as-of", "2026-12-31", "--execute"]) == 2  # simulation only
    assert tree(target) == before
