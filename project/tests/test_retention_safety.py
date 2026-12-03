"""R10 production-safety matrix for retention, on isolated temporary raw zones only.

Covers: protected runs, corrupt / missing / unexpected files, a run without a manifest, an
already-compressed run, interrupted compression and restore, duplicate archives, deterministic
lossless gzip, that no run is ever deleted, idempotency, and that a failure never leaves a success
record behind.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
from datetime import datetime, timezone

import pytest

from cfpb_pipeline import cli
from cfpb_pipeline.manifest import Manifest
from cfpb_pipeline.retention import (LOG_NAME, RetentionError, compress_run, execute_plan, gzip_size,
                                     plan_retention, restore_run, summarize)

from conftest import complaint, write_run

NOW = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
RECS = [complaint(i, day=1 + i) for i in range(5)]  # 3 pages of page_size 2
LOADED = "20261210T000000Z"


def tree(raw):
    return {p.relative_to(raw).as_posix(): p.read_bytes() for p in raw.rglob("*") if p.is_file()}


def stat_tree(raw):
    return {p.relative_to(raw).as_posix(): (p.stat().st_size, p.stat().st_mtime_ns) for p in raw.rglob("*")}


def run_dir(raw, run_id):
    return next(raw.glob(f"*/run_id={run_id}"))


def log_entries(raw):
    path = raw / LOG_NAME
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


@pytest.fixture
def raw(tmp_path):
    """The Phase C dataset (ages as of NOW)."""
    raw = tmp_path / "raw"
    write_run(raw, "20261201T000000Z", RECS)                    # 30.5 d: compress, never delete
    write_run(raw, "20261203T000000Z", RECS)                    # 28.5 d: compress, never delete
    write_run(raw, LOADED, RECS)                                # latest successful load: protected
    write_run(raw, "20261220T000000Z", RECS)                    # 11.5 d: eligible for compression
    write_run(raw, "20261222T000000Z", RECS)                    # 9.5 d: eligible for compression
    already = write_run(raw, "20261224T000000Z", RECS)          # already compressed
    compress_run(already, Manifest.read(already / "manifest.json"))
    write_run(raw, "20261231T000000Z", RECS)                    # newest full snapshot: protected
    (raw / "extract_date=2026-12-26" / "run_id=20261226T000000Z").mkdir(parents=True)
    (raw / "extract_date=2026-12-26" / "run_id=20261226T000000Z" / "page_00001.json").write_bytes(b"{}")
    return raw


def plan(raw, **kw):
    return plan_retention(raw, {LOADED}, NOW, **kw)


def by_id(plans):
    return {p.run_id: p for p in plans}


# 1-3: dry run, protection, eligibility ------------------------------------------------------

def test_dry_run_changes_nothing_even_with_estimate(raw):
    before, stats = tree(raw), stat_tree(raw)
    plan(raw, estimate=True)
    assert tree(raw) == before and stat_tree(raw) == stats
    assert not (raw / LOG_NAME).exists()


def test_selection_and_protection(raw):
    p = by_id(plan(raw))
    assert {k: v.decision for k, v in p.items()} == {
        "20261201T000000Z": "compress",
        "20261203T000000Z": "compress",
        LOADED: "keep",
        "20261220T000000Z": "compress",
        "20261222T000000Z": "compress",
        "20261224T000000Z": "keep",
        "20261226T000000Z": "keep",       # no manifest
        "20261231T000000Z": "keep",
    }
    assert p[LOADED].protection == ["latest successful DuckDB load"]
    assert p["20261231T000000Z"].protection == ["newest successful full snapshot"]
    assert p["20261224T000000Z"].reason == "already compressed"
    assert p["20261226T000000Z"].invalid == ["manifest.json missing or unreadable"]
    s = summarize(list(p.values()), {LOADED})
    assert s["protected_runs"] == [LOADED, "20261231T000000Z"]


def test_protection_lists_every_reason(raw):
    p = by_id(plan_retention(raw, {"20261231T000000Z"}, NOW))
    assert p["20261231T000000Z"].protection == ["latest successful DuckDB load", "newest successful full snapshot"]


def test_estimate_equals_actual_compressed_size(raw):
    est = by_id(plan(raw, estimate=True))["20261220T000000Z"].bytes_after
    run = run_dir(raw, "20261220T000000Z")
    compress_run(run, Manifest.read(run / "manifest.json"))
    assert est == sum(p.stat().st_size for p in run.glob("*.gz"))


# 4: corrupt / incomplete / unexpected inputs are rejected safely --------------------------------

def test_corrupt_same_size_source_is_never_compressed(raw):
    run = run_dir(raw, "20261220T000000Z")
    page = run / "page_00002.json"
    data = bytearray(page.read_bytes())
    data[10] ^= 1  # same size: invisible to the cheap plan check, caught before compression
    page.write_bytes(bytes(data))
    with pytest.raises(RetentionError, match="source does not match"):
        execute_plan(raw, plan(raw), NOW)
    assert page.read_bytes() == bytes(data)
    assert not (run / "page_00002.json.gz").exists() and not list(run.glob("*.tmp"))
    entries = log_entries(raw)
    assert entries[-1]["result"] == "failed" and entries[-1]["run_id"] == "20261220T000000Z"
    assert not any(e.get("run_id") == "20261220T000000Z" and e["result"] == "success" for e in entries)


def test_invalid_files_block_everything_before_any_change(raw):
    run = run_dir(raw, "20261222T000000Z")
    (run / "page_00003.json").write_bytes(b"truncated")  # size differs -> plan marks it invalid
    (run / "notes.txt").write_text("unexpected")
    before = tree(raw)
    plans = plan(raw)
    assert set(by_id(plans)["20261222T000000Z"].invalid) == {
        "page_00003.json: size differs from manifest", "unexpected file notes.txt"}
    with pytest.raises(RetentionError, match="invalid files, nothing was changed"):
        execute_plan(raw, plans, NOW)
    assert tree(raw) == before  # the other eligible runs were not touched either


def test_manifest_page_name_path_traversal_is_refused(raw):
    run = run_dir(raw, "20261220T000000Z")
    m = Manifest.read(run / "manifest.json")
    m.pages[0].file = "../../escape.json"
    m.write(run)
    p = by_id(plan(raw))["20261220T000000Z"]
    assert any("is not page_NNNNN.json" in x for x in p.invalid)
    with pytest.raises(RetentionError):
        execute_plan(raw, plan(raw), NOW)
    with pytest.raises(RetentionError, match="refusing to touch"):
        compress_run(run, m)


def test_run_without_manifest_is_never_touched(raw):
    orphan = run_dir(raw, "20261226T000000Z")
    execute_plan(raw, plan(raw), NOW)
    assert [p.name for p in orphan.iterdir()] == ["page_00001.json"]


def test_interrupted_compression_artifact_is_recovered_by_execute(raw):
    run = run_dir(raw, "20261222T000000Z")
    (run / "page_00001.json.gz.tmp").write_bytes(b"half written")
    assert "stray temporary file page_00001.json.gz.tmp" in by_id(plan(raw))["20261222T000000Z"].invalid
    execute_plan(raw, plan(raw), NOW)
    assert sorted(p.name for p in run.iterdir()) == [
        "manifest.json", "page_00001.json.gz", "page_00002.json.gz", "page_00003.json.gz"]


# 5-7: lossless, deterministic, byte-identical restore -------------------------------------------

def test_compression_is_lossless_deterministic_and_restores_byte_for_byte(raw, tmp_path):
    run = run_dir(raw, "20261220T000000Z")
    twin = tmp_path / "twin"
    shutil.copytree(run, twin)
    original = {p.name: p.read_bytes() for p in run.glob("page_*.json")}
    compress_run(run, Manifest.read(run / "manifest.json"))
    compress_run(twin, Manifest.read(twin / "manifest.json"))
    gz = {p.name: p.read_bytes() for p in run.glob("*.gz")}
    assert gz == {p.name: p.read_bytes() for p in twin.glob("*.gz")}  # deterministic bytes
    assert all(b[4:8] == b"\x00\x00\x00\x00" for b in gz.values())     # gzip mtime field is 0
    for name, data in original.items():
        assert gzip.decompress(gz[name + ".gz"]) == data
    assert restore_run(run) == 3
    restored = {p.name: p.read_bytes() for p in run.glob("page_*.json")}
    assert restored == original
    m = Manifest.read(run / "manifest.json")
    assert {p.file: p.sha256 for p in m.pages} == {n: hashlib.sha256(d).hexdigest() for n, d in restored.items()}
    assert not list(run.glob("*.gz")) and not list(run.glob("*.tmp"))


def test_gzip_size_matches_written_file(raw):
    page = run_dir(raw, "20261220T000000Z") / "page_00001.json"
    expected = gzip_size(page)
    run = page.parent
    compress_run(run, Manifest.read(run / "manifest.json"))
    assert (run / "page_00001.json.gz").stat().st_size == expected


# 8: duplicate destinations / existing files are never overwritten --------------------------------

def test_existing_valid_archive_next_to_a_different_original_is_refused(raw):
    run = run_dir(raw, "20261220T000000Z")
    m = Manifest.read(run / "manifest.json")
    (run / "page_00001.json.gz").write_bytes(gzip.compress((run / "page_00001.json").read_bytes()))
    (run / "page_00001.json").write_bytes(b"x" * m.pages[0].bytes)  # original now differs
    gz_before = (run / "page_00001.json.gz").read_bytes()
    with pytest.raises(RetentionError, match="differs from the manifest"):
        compress_run(run, m)
    assert (run / "page_00001.json").read_bytes() == b"x" * m.pages[0].bytes
    assert (run / "page_00001.json.gz").read_bytes() == gz_before


def test_restore_never_overwrites_an_existing_original(raw):
    run = run_dir(raw, "20261220T000000Z")
    compress_run(run, Manifest.read(run / "manifest.json"))
    (run / "page_00002.json").write_bytes(b"someone else's file")
    with pytest.raises(RetentionError, match="not overwritten"):
        restore_run(run)
    assert (run / "page_00002.json").read_bytes() == b"someone else's file"
    assert (run / "page_00002.json.gz").exists()


def test_interrupted_restore_is_completed(raw):
    run = run_dir(raw, "20261220T000000Z")
    original = {p.name: p.read_bytes() for p in run.glob("page_*.json")}
    compress_run(run, Manifest.read(run / "manifest.json"))
    # crash after os.replace of page 1 (original back, .gz still there) and mid-write of page 2
    (run / "page_00001.json").write_bytes(original["page_00001.json"])
    (run / "page_00002.json.tmp").write_bytes(b"partial")
    assert restore_run(run) == 2
    assert {p.name: p.read_bytes() for p in run.glob("page_*.json")} == original
    assert sorted(p.name for p in run.iterdir()) == ["manifest.json", *sorted(original)]


def test_restore_of_missing_pages_fails_clearly(raw):
    run = run_dir(raw, "20261220T000000Z")
    for page in run.glob("page_*"):
        page.unlink()
    with pytest.raises(RetentionError, match="copy it back from a backup"):
        restore_run(run)


# 9-10: no run is ever deleted, and lost pages are reported ----------------------------------------

def test_no_page_is_ever_lost_however_old_the_run_is(raw):
    def contents():
        return {p.relative_to(raw).as_posix().removesuffix(".gz"):
                gzip.decompress(p.read_bytes()) if p.suffix == ".gz" else p.read_bytes() for p in raw.rglob("page_*")}

    before, later = contents(), datetime(2036, 1, 1, tzinfo=timezone.utc)
    execute_plan(raw, plan_retention(raw, {LOADED}, later), later)
    assert contents() == before


def test_run_that_lost_all_its_pages_is_reported(raw):
    for page in run_dir(raw, "20261220T000000Z").glob("page_*"):
        page.unlink()
    assert by_id(plan(raw))["20261220T000000Z"].invalid == [
        "page_00001.json: missing", "page_00002.json: missing", "page_00003.json: missing"]


# 11-12: idempotency and honest logging -----------------------------------------------------------

def test_full_cycle_is_idempotent_and_logged(raw):
    execute_plan(raw, plan(raw), NOW)
    after = tree(raw)
    again = plan(raw)
    assert [p.run_id for p in again if p.decision != "keep"] == []
    execute_plan(raw, again, NOW)
    assert tree(raw) == after
    assert {(e["action"], e["run_id"]) for e in log_entries(raw) if e["result"] == "success"} == {
        ("compress_run", r) for r in ("20261201T000000Z", "20261203T000000Z", "20261220T000000Z", "20261222T000000Z")}


# CLI gates --------------------------------------------------------------------------------------

@pytest.fixture
def cli_env(tmp_path, monkeypatch, raw):
    monkeypatch.setenv("CFPB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("CFPB_DB_PATH", str(tmp_path / "none.duckdb"))
    target = tmp_path / "data" / "raw" / "cfpb"
    target.parent.mkdir(parents=True)
    raw.rename(target)
    return target


def test_cli_has_no_delete_option(cli_env):
    before = tree(cli_env)
    with pytest.raises(SystemExit):
        cli.main(["retention", "--execute", "--delete"])
    assert tree(cli_env) == before


def test_cli_dry_run_reports_cutoff_protection_and_saving(cli_env, capsys):
    before = tree(cli_env)
    assert cli.main(["retention", "--as-of", "2026-12-31", "--estimate", "--json"]) == 0
    out = capsys.readouterr().out
    assert "cutoff: gzip runs started before 2026-12-30T00:00:00Z" in out
    assert "PROTECTED: newest successful full snapshot" in out
    assert "INVALID: manifest.json missing or unreadable" in out
    assert "estimated space saving:" in out
    summary = json.loads(out.strip().splitlines()[-1])
    assert summary["mode"] == "dry_run" and summary["bytes_saved_estimate"] > 0
    assert tree(cli_env) == before


def test_cli_execute_acts_only_on_the_selected_run(cli_env, monkeypatch, capsys):
    monkeypatch.setattr(cli, "utc_now", lambda: NOW)
    before = tree(cli_env)
    assert cli.main(["retention", "--execute", "--run-id", "20261222T000000Z", "--json"]) == 0
    after = tree(cli_env)
    changed = {k.split("/")[1] for k in set(before) ^ set(after) if "/" in k}
    assert changed == {"run_id=20261222T000000Z"}  # 20261220 / 20261203 were eligible too, not selected
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1])["mode"] == "execute"
    assert cli.main(["retention", "--execute", "--run-id", "20991231T000000Z"]) == 2
