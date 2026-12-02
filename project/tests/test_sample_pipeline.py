"""Integration tests on the COMMITTED sample (data/samples/cfpb): the whole pipeline through the
CLI, offline, from an empty database. This is what GitHub Actions runs on every push."""

from __future__ import annotations

import json
import socket
from pathlib import Path

import duckdb
import pytest

from cfpb_pipeline import cli
from cfpb_pipeline.config import PROJECT_ROOT
from cfpb_pipeline.manifest import Manifest
from cfpb_pipeline.serving import QUERY_DIR, explain, query_files, run_query

SAMPLE_RAW = PROJECT_ROOT / "data" / "samples" / "cfpb"


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("CFPB_RAW_DIR", str(SAMPLE_RAW))
    monkeypatch.setenv("CFPB_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("CFPB_DB_PATH", str(tmp_path / "ci.duckdb"))
    return tmp_path


def run(*args) -> int:
    return cli.main(["--log-level", "WARNING", *args])


def test_network_is_blocked_in_tests():
    with pytest.raises(RuntimeError, match="network access is disabled"):
        socket.create_connection(("www.consumerfinance.gov", 443), timeout=1)


def test_sample_is_small_complete_and_minimised():
    runs = list(SAMPLE_RAW.glob("extract_date=*/run_id=*/manifest.json"))
    assert len(runs) == 1
    m = Manifest.read(runs[0])
    assert m.status == "success" and m.snapshot_type == "full" and m.scope_name == "payment_products_since_2025_12"
    assert 150 <= m.record_count <= 500
    size = sum(p.stat().st_size for p in runs[0].parent.iterdir())
    assert size < 500_000  # never the full 148 MB snapshot
    records = [h["_source"] for p in m.pages
               for h in json.loads((runs[0].parent / p.file).read_bytes())["hits"]["hits"]]
    assert len(records[0]) == 15  # the current 15-field source schema
    assert all(r["zip_code"] is None and r["tags"] is None for r in records)  # minimisation
    assert any(r["state"] is None for r in records) and any(r["sub_issue"] is None for r in records)
    assert {r["product"] for r in records} == {
        "Credit card", "Checking or savings account",
        "Money transfer, virtual currency, or money service", "Prepaid card"}
    assert len({r["company_response"] for r in records}) == 5
    assert {r["timely"] for r in records} == {"Yes", "No"}
    assert len({r["date_received"][:7] for r in records}) == 12


def test_full_pipeline_on_sample_from_empty_database(env, capsys):
    assert run("validate-manifest") == 0
    assert run("db-init") == 0
    assert run("load") == 0
    assert "inserted=" in capsys.readouterr().out
    assert run("quality") == 0
    assert run("export") == 0
    assert run("build-models", "--layer", "staging") == 0
    assert run("build-models", "--layer", "marts") == 0
    out = capsys.readouterr().out
    assert "tests_passed=1/1" in out and "tests_passed=17/17" in out
    assert run("validate-analytics") == 0
    assert "checks_passed=11/11" in capsys.readouterr().out
    for q in ("01", "02", "03"):
        assert run("query", q) == 0
    assert run("query", "01", "--explain") == 0
    assert run("retention", "--json") == 0  # dry run on the sample: nothing may change
    summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert summary["mode"] == "dry_run" and summary["invalid_files"] == {}
    # idempotent second pass
    assert run("load", "--reprocess") == 0
    assert "inserted=0 updated=0" in capsys.readouterr().out
    assert run("export") == 0
    assert capsys.readouterr().out.startswith("skipped")


def test_queries_reconcile_on_sample(env):
    for args in (["db-init"], ["load"], ["export"], ["build-models"]):
        assert run(*args) == 0
    con = duckdb.connect(str(env / "ci.duckdb"))
    fact = con.execute("SELECT count(*) FROM marts.fact_complaint").fetchone()[0]
    assert fact == con.execute("SELECT count(*) FROM core.complaints").fetchone()[0]
    files = {p.name[:2]: p for p in query_files(QUERY_DIR)}

    cols, rows = run_query(con, files["03"])
    d = [dict(zip(cols, r)) for r in rows]
    grand = [r for r in d if r["fraud_indicator_category"] == "ALL CATEGORIES"][0]
    assert grand["complaints"] == fact  # no join inflation
    assert grand["timely_response_rate_pct"] < 100  # the sample contains untimely complaints

    cols, rows = run_query(con, files["01"])
    d = [dict(zip(cols, r)) for r in rows]
    expected = con.execute(
        """SELECT count(*) FROM marts.fact_complaint JOIN marts.dim_product_issue USING (product_issue_key)
           WHERE fraud_indicator_category <> 'Other / not fraud-related'""").fetchone()[0]
    assert sum(r["complaints"] for r in d) == expected
    assert {r["month_status"] for r in d} == {"complete", "incomplete (publication lag)"}

    con.execute("SET VARIABLE min_complaints = 1")
    cols, rows = run_query(con, files["02"])
    d = [dict(zip(cols, r)) for r in rows]
    assert {r["entity_type"] for r in d} == {"company", "state"}
    assert all(r["rank_in_type"] <= 10 for r in d)

    plan = explain(con, files["01"])
    assert "HASH_GROUP_BY" in plan and "SEQ_SCAN" in plan
    con.close()


def test_failure_exit_codes_on_sample(env, tmp_path):
    assert run("build-models") == 1  # nothing exported yet
    assert run("query", "99") == 1  # unknown query
    assert run("load", "--since", "2024-01-01") == 1  # outside the snapshot window
    assert run("--scope-file", str(tmp_path / "missing.toml"), "load") == 2


def test_filesystem_error_is_a_clean_pipeline_failure(env, caplog):
    """Export blocked by a FILE where the versions directory should be: exit 1, logged, no traceback."""
    assert run("load") == 0
    blocked = env / "data" / "parquet" / "complaints"
    blocked.mkdir(parents=True)
    (blocked / "versions").write_text("not a directory")
    assert run("export") == 1
    assert "pipeline failed (filesystem)" in caplog.text
