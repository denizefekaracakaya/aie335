"""Content hash canonicalisation, R4 quality checks and CLI exit codes."""

from __future__ import annotations

import json
from datetime import date

import duckdb
import pytest

from cfpb_pipeline import cli
from cfpb_pipeline.database import HASH_FIELDS, content_hash, init_schema, stage_pages
from cfpb_pipeline.quality import CheckContext, run_checks

from conftest import TEST_SCOPE, complaint, make_page_body, write_run


# -- content hash ------------------------------------------------------------------------------------------
def test_hash_ignores_key_order_and_formatting(tmp_path):
    rec = complaint(1, company='Café "Quote" & Co\\x', sub_issue="Line\nbreak")
    reordered = dict(reversed(list(rec.items())))
    assert content_hash(rec) == content_hash(reordered)

    # The SQL hash computed while staging must equal the Python reference, whatever the raw formatting.
    pretty = json.dumps({"hits": {"total": {"value": 1}, "hits": [
        {"_source": reordered, "sort": [1, "1"]}]}}, indent=4, ensure_ascii=True).encode()
    compact = make_page_body([{"_source": rec, "sort": [1, "1"]}], 1)
    (tmp_path / "a.json").write_bytes(pretty)
    (tmp_path / "b.json").write_bytes(compact)
    con = duckdb.connect()
    for name in ("a.json", "b.json"):
        stage_pages(con, [tmp_path / name])
        assert con.execute("SELECT content_hash FROM stg_complaints").fetchone()[0] == content_hash(rec)


def test_hash_covers_kept_fields_only():
    rec = complaint(1)
    assert content_hash(rec) != content_hash({**rec, "company_response": "In progress"})
    assert content_hash(rec) != content_hash({**rec, "sub_issue": ""})  # null and empty differ
    assert content_hash(rec) == content_hash({**rec, "zip_code": "000XX", "tags": "Older American"})
    assert "zip_code" not in HASH_FIELDS and "tags" not in HASH_FIELDS


# -- individual checks -------------------------------------------------------------------------------------
def staged(tmp_path, records):
    path = write_run(tmp_path / "raw", "20261201T000000Z", records)
    con = duckdb.connect()
    stage_pages(con, sorted(path.glob("page_*.json")))
    return con


def ctx(accepted, expected=None):
    return CheckContext(window_start=date(2026, 11, 1), window_end=date(2026, 11, 8),
                        scope_start=TEST_SCOPE.start_date, accepted=accepted, expected_rows=expected)


def failed(results):
    return {r.name: r for r in results if not r.passed}


def test_all_checks_pass_on_clean_data(tmp_path, accepted):
    con = staged(tmp_path, [complaint(i, day=1 + i) for i in range(1, 8)])
    results = run_checks(con, "stg_complaints", "staging", ctx(accepted, expected=7))
    assert len(results) >= 10 and not failed(results)


@pytest.mark.parametrize(
    "record, check",
    [
        (complaint(None), "complaint_id_not_null"),
        (complaint("12a"), "complaint_id_numeric"),
        (complaint(9, date_received="yesterday"), "dates_valid"),
        (complaint(9, date_sent_to_company="2026-11-31T00:00:00.000Z"), "dates_valid"),
        (complaint(9, date_sent_to_company="2026-11-01T00:00:00.000Z"), "date_order"),
        (complaint(9, day=25), "date_received_in_window"),
        (complaint(9, issue=""), "required_fields_present"),
        (complaint(9, company_response="Closed"), "accepted_values"),
        (complaint(9, submitted_via="Carrier pigeon"), "accepted_values"),
        (complaint(9, state="XX"), "accepted_values"),
    ],
)
def test_each_check_detects_its_violation(tmp_path, accepted, record, check):
    con = staged(tmp_path, [complaint(1), record])
    bad = failed(run_checks(con, "stg_complaints", "staging", ctx(accepted)))
    assert check in bad, bad
    assert bad[check].failing_rows == 1 and "violate" in bad[check].detail


def test_null_state_and_sub_issue_are_allowed(tmp_path, accepted):
    con = staged(tmp_path, [complaint(1, state=None, sub_issue=None)])
    assert not failed(run_checks(con, "stg_complaints", "staging", ctx(accepted)))


def test_duplicate_and_count_mismatch_and_staleness(tmp_path, accepted):
    con = staged(tmp_path, [complaint(1, day=2), complaint(1, day=2), complaint(2, day=3)])
    bad = failed(run_checks(con, "stg_complaints", "staging", ctx(accepted, expected=5)))
    assert bad["complaint_id_unique"].failing_rows == 1
    assert "expected 5" in bad["manifest_count_consistency"].detail
    assert "older than 2026-11-05" in bad["freshness"].detail  # newest Nov 3, window ends Nov 8


# -- CLI: failures stop the pipeline with a non-zero exit code --------------------------------------
@pytest.fixture
def cli_env(tmp_path, monkeypatch):
    monkeypatch.setenv("CFPB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("CFPB_DB_PATH", str(tmp_path / "cli.duckdb"))
    scope_file = tmp_path / "scope.toml"
    scope_file.write_text('name = "test_scope"\nstart_date = "2026-11-01"\nproducts = ["Credit card", "Prepaid card"]\n')
    return tmp_path, ["--scope-file", str(scope_file)]


def test_cli_load_quality_and_failure_exit_codes(cli_env, capsys):
    tmp_path, base = cli_env
    raw = tmp_path / "data" / "raw" / "cfpb"
    write_run(raw, "20261201T000000Z", [complaint(i, day=i) for i in range(1, 9)])
    assert cli.main(base + ["db-init"]) == 0
    assert cli.main(base + ["load"]) == 0
    assert "inserted=8" in capsys.readouterr().out
    assert cli.main(base + ["quality"]) == 0
    assert cli.main(base + ["stats"]) == 0

    # Corrupt the database behind the pipeline's back: the quality command must fail with exit 1.
    con = duckdb.connect(str(tmp_path / "cli.duckdb"))
    con.execute("UPDATE core.complaints SET timely = 'Perhaps' WHERE complaint_id = '3'")
    con.close()
    assert cli.main(base + ["quality"]) == 1

    # An invalid newer snapshot: load exits 1 and the database keeps the 8 good rows.
    write_run(raw, "20261202T000000Z", [complaint(1, day=1), complaint(1, day=1)])
    assert cli.main(base + ["load"]) == 1
    con = duckdb.connect(str(tmp_path / "cli.duckdb"))
    assert con.execute("SELECT count(*) FROM core.complaints").fetchone()[0] == 8
    con.close()


def test_cli_bad_arguments_exit_2(cli_env):
    _, base = cli_env
    assert cli.main(base + ["load", "--since", "2026-10-01", "--run-id", "x"]) == 1  # unknown run -> LoadError
    assert cli.main(["--scope-file", "does-not-exist.toml", "stats"]) == 2


def test_init_schema_is_idempotent():
    con = duckdb.connect()
    init_schema(con)
    init_schema(con)
    tables = {r[0] for r in con.execute(
        "SELECT schema_name || '.' || table_name FROM duckdb_tables()").fetchall()}
    assert {"core.complaints", "ops.snapshot_runs", "ops.quality_results"} <= tables
