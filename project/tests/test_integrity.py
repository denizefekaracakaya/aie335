"""`cfpb-pipeline check-raw`: the read-only raw-zone report that replaced the 14-day redaction (D31)."""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone

import pytest

from cfpb_pipeline import cli
from cfpb_pipeline.integrity import check_raw
from cfpb_pipeline.manifest import Manifest
from cfpb_pipeline.retention import compress_run

from conftest import complaint, write_run

NOW = datetime(2026, 12, 31, 12, 0, tzinfo=timezone.utc)
RECS = [complaint(i, day=1 + i) for i in range(5)]  # 3 pages of page_size 2
OLD, NEW = "20261230T180000Z", "20261231T060000Z"


def tree(root):
    return {p: p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file()}


@pytest.fixture
def raw(tmp_path):
    raw = tmp_path / "raw"
    write_run(raw, OLD, RECS)
    write_run(raw, NEW, RECS)
    return raw


@pytest.fixture
def copy(tmp_path, raw):
    dest = tmp_path / "backup"
    shutil.copytree(raw, dest)
    return dest


def page(root, run_id, n=2):
    return next(root.glob(f"*/run_id={run_id}")) / f"page_{n:05d}.json"


def test_intact_raw_zone_and_copy_pass_and_nothing_changes(raw, copy):
    before = tree(raw.parent)
    result = check_raw(raw, [copy], NOW)
    assert result["ok"], result["problems"]
    assert [r["pages_verified"] for r in result["roots"]] == [6, 6]
    assert result["ingestion"]["last_success"]["run_id"] == NEW
    assert result["ingestion"]["last_success"]["records"] == 5
    assert tree(raw.parent) == before


def test_a_changed_byte_in_a_copy_is_found(raw, copy):
    p = page(copy, OLD)
    p.write_bytes(p.read_bytes().replace(b"Fraud", b"Frauf"))
    result = check_raw(raw, [copy], NOW)
    assert not result["ok"]
    assert any(f"{OLD}: page_00002.json: does not match" in x for x in result["problems"])


def test_a_missing_page_and_a_stray_file_are_found(raw):
    page(raw, OLD).unlink()
    (page(raw, NEW).parent / "notes.txt").write_text("x")
    problems = check_raw(raw, [], NOW)["problems"]
    assert any("page_00002.json: missing" in p for p in problems)
    assert any("unexpected file notes.txt" in p for p in problems)


def test_compressed_pages_are_verified_through_the_gzip(raw):
    run = page(raw, OLD).parent
    compress_run(run, Manifest.read(run / "manifest.json"))
    assert check_raw(raw, [], NOW)["roots"][0]["pages_verified"] == 6
    gz = run / "page_00001.json.gz"
    gz.write_bytes(gz.read_bytes()[:-8])  # truncated archive
    assert not check_raw(raw, [], NOW)["ok"]


def test_copy_with_different_hashes_for_the_same_run_is_a_problem(raw, copy):
    """A copy that is internally consistent but holds different data than the raw zone."""
    run = page(copy, OLD).parent
    m = Manifest.read(run / "manifest.json")
    p = run / m.pages[0].file
    p.write_bytes(p.read_bytes().replace(b"Fraud", b"Frauf"))
    import hashlib
    m.pages[0].sha256 = hashlib.sha256(p.read_bytes()).hexdigest()
    m.write(run)
    problems = check_raw(raw, [copy], NOW)["problems"]
    assert problems == [f"copy {copy}: {OLD}: page hashes differ from the raw zone"]


def test_copy_without_manifests_is_checked_against_the_raw_zone(raw, tmp_path):
    """A restore test keeps only some pages: they are verified against the raw zone's manifest."""
    run = tmp_path / "restore_test" / page(raw, OLD).parent.relative_to(raw)
    run.mkdir(parents=True)
    shutil.copy2(page(raw, OLD, 1), run)
    result = check_raw(raw, [tmp_path / "restore_test"], NOW)
    assert result["ok"] and result["roots"][1]["pages_verified"] == 1
    assert any("1 of 3 pages present" in n for n in result["roots"][1]["notes"])
    (run / "page_00001.json").write_bytes(b"{}")
    assert not check_raw(raw, [tmp_path / "restore_test"], NOW)["ok"]


def test_runs_newer_than_a_copy_are_a_note_not_a_problem(raw, copy, tmp_path):
    write_run(raw, "20261231T110000Z", RECS)
    result = check_raw(raw, [copy], NOW)
    assert result["ok"]
    assert any("20261231T110000Z" in n for n in result["roots"][1]["notes"])


def test_unreachable_copy_is_a_note_unless_copies_are_required(raw, tmp_path):
    gone = tmp_path / "unplugged"
    assert check_raw(raw, [gone], NOW)["ok"]
    result = check_raw(raw, [gone], NOW, require_copies=True)
    assert result["problems"] == [f"copy NOT REACHABLE, not checked: {gone}"]


def test_stale_ingestion_is_a_problem(raw):
    assert check_raw(raw, [], NOW, max_age_hours=26)["ok"]  # newest run is 6 h old
    problems = check_raw(raw, [], NOW, max_age_hours=5)["problems"]
    assert problems == [f"ingestion is stale: the newest successful extraction {NEW} is 6.0 h old (limit 5 h)"]


def test_failed_and_stuck_runs_are_reported(raw):
    write_run(raw, "20261231T080000Z", RECS, status="failed")
    write_run(raw, "20261231T070000Z", RECS, status="running")  # 5 h ago: crashed
    result = check_raw(raw, [], NOW)
    assert result["ingestion"]["last_failure"]["run_id"] == "20261231T080000Z"
    assert any("20261231T070000Z: manifest still says running after 5 h" in p for p in result["problems"])
    write_run(raw, "20261231T113000Z", RECS, status="running")  # 30 min ago: in progress, not an error
    assert not any("20261231T113000Z" in p for p in check_raw(raw, [], NOW)["problems"])


def test_low_disk_space_is_a_problem(raw):
    assert any("GB free" in p for p in check_raw(raw, [], NOW, min_free_gb=1e9)["problems"])


@pytest.fixture
def cli_env(raw, copy, monkeypatch):
    monkeypatch.setenv("CFPB_RAW_DIR", str(raw))
    monkeypatch.setenv("CFPB_RAW_COPIES", f"{copy};{raw.parent / 'unplugged'}")
    monkeypatch.setattr(cli, "utc_now", lambda: NOW)
    return raw.parent


def test_cli_reports_and_exits_0_when_everything_is_intact(cli_env, capsys):
    before = tree(cli_env)
    assert cli.main(["check-raw", "--json"]) == 0
    out = capsys.readouterr().out
    assert ": OK" in out.splitlines()[0]
    assert f"{cli_env / 'unplugged'}: NOT REACHABLE, not checked" in out
    assert json.loads(out.strip().splitlines()[-1])["ok"] is True
    assert tree(cli_env) == before


def test_cli_exits_1_on_a_problem(cli_env, capsys):
    assert cli.main(["check-raw", "--require-copies"]) == 1
    assert "PROBLEM: copy NOT REACHABLE" in capsys.readouterr().out


def test_cli_appends_the_report_to_a_log_file(cli_env, tmp_path):
    log = tmp_path / "report.log"
    log.write_text("earlier report\n", encoding="utf-8")
    assert cli.main(["check-raw", "--log", str(log)]) == 0
    assert cli.main(["check-raw", "--require-copies", "--log", str(log)]) == 1
    text = log.read_text(encoding="utf-8")
    assert text.startswith("earlier report\n")
    assert text.count("==== check-raw OK") == 1 and text.count("==== check-raw FAILED (exit 1)") == 1
    assert "PROBLEM: copy NOT REACHABLE" in text


def test_the_withdrawn_redact_command_no_longer_exists(cli_env):
    with pytest.raises(SystemExit) as exc:
        cli.main(["redact", "--execute"])
    assert exc.value.code == 2
