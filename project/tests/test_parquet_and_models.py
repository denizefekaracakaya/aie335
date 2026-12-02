"""R7 Parquet export and R8 SQL models, on offline fixture snapshots (full pipeline from a clean DB)."""

from __future__ import annotations

import json
from datetime import date

import duckdb
import pytest

from cfpb_pipeline import parquet as pq
from cfpb_pipeline.config import Scope
from cfpb_pipeline.models import ModelError, build_models
from cfpb_pipeline.parquet import ExportError, current_export, dataset_root, export_parquet, parquet_glob
from cfpb_pipeline.quality import AcceptedValues
from cfpb_pipeline.snapshot import load_snapshot

from conftest import complaint, write_run

SCOPE = Scope(name="test_scope", start_date=date(2026, 10, 1), products=("Credit card", "Prepaid card"))
WINDOW = ("2026-10-01", "2026-11-08")


def oct_(cid, day, **kw):
    return complaint(cid, date_received=f"2026-10-{day:02d}T09:00:00.000Z",
                     date_sent_to_company=f"2026-10-{day + 2:02d}T09:00:00.000Z", **kw)


# Covers two months, a NULL state, a NULL sub_issue, and every fraud-indicator rule.
RECORDS = [
    oct_(1, 3, issue="Fraud or scam"),
    oct_(2, 15, issue="Unauthorized transactions or other transaction problem", state=None),
    oct_(3, 28, issue="Problem with a lender or other company charging your account",
         sub_issue="Transaction was not authorized", company="OTHER BANK"),
    complaint(4, day=2, issue="Problem with a purchase shown on your statement",
              sub_issue="Card was charged for something you did not purchase with the card"),
    complaint(5, day=4, issue="Problem with fraud alerts or security freezes", product="Prepaid card",
              sub_product="Gift card", state="PR"),
    complaint(6, day=5, issue="Improper use of your report",
              sub_issue="Credit inquiries on your report that you don't recognize"),
    complaint(7, day=6, issue="Problem with a purchase shown on your statement",
              sub_issue="Credit card company isn't resolving a dispute about a purchase on your statement"),
    complaint(8, day=7, issue="Managing an account", sub_issue="Deposits and withdrawals",
              company_response="Closed with monetary relief", timely="No"),
]


@pytest.fixture
def accepted_v():
    return AcceptedValues.load(SCOPE.products)


@pytest.fixture
def pipeline(tmp_path, con, accepted_v):
    """Clean database -> load fixture snapshot -> return a function that adds more snapshots."""
    data_dir = tmp_path / "data"
    raw = data_dir / "raw" / "cfpb"

    def load(run_id, records):
        load_snapshot(con, write_run(raw, run_id, records, window=WINDOW), SCOPE, accepted_v)

    load("20261201T000000Z", RECORDS)
    return data_dir, load


def table_fp(con, table):
    cols = [r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()]
    return con.execute(
        f"SELECT count(*), sha256(string_agg(CAST(({', '.join(cols)}) AS VARCHAR), '|' ORDER BY ALL)) FROM {table}"
    ).fetchone()


# -- R7 -----------------------------------------------------------------------------------------------------
def test_export_publishes_month_partitions_with_manifest(pipeline, con):
    data_dir, _ = pipeline
    result = export_parquet(con, data_dir)
    root = dataset_root(data_dir)
    assert result.status == "published" and result.records == 8 and result.partitions == 2
    assert (root / "CURRENT").read_text().strip() == result.export_id
    assert sorted(p.name for p in result.path.iterdir() if p.is_dir()) == [
        "received_month=2026-10", "received_month=2026-11"]
    manifest = json.loads(result.manifest_path.read_text())
    assert manifest["record_count"] == 8 and manifest["partition_column"] == "received_month"
    assert [f["records"] for f in manifest["files"]] == [3, 5]
    assert all(len(f["sha256"]) == 64 and f["bytes"] > 0 for f in manifest["files"])
    assert manifest["source_run_id"] == "20261201T000000Z"
    rel = f"read_parquet('{parquet_glob(result.path)}', hive_partitioning = true)"
    types = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {rel}").fetchall()}
    assert types["date_received"] == "TIMESTAMP" and types["complaint_id"] == "VARCHAR"
    assert "zip_code" not in types and "tags" not in types
    assert con.execute(f"SELECT count(*) FROM {rel} WHERE strftime(date_received, '%Y-%m') <> received_month"
                       ).fetchone()[0] == 0


def test_reexport_of_unchanged_data_is_skipped(pipeline, con):
    data_dir, _ = pipeline
    first = export_parquet(con, data_dir)
    second = export_parquet(con, data_dir)
    assert second.status == "skipped" and second.export_id == first.export_id
    versions = [p for p in (dataset_root(data_dir) / "versions").iterdir()]
    assert len(versions) == 1  # no second copy, no appended rows
    n = con.execute(f"SELECT count(*) FROM read_parquet('{parquet_glob(first.path)}')").fetchone()[0]
    assert n == 8


def test_forced_reexport_is_byte_identical(pipeline, con):
    data_dir, _ = pipeline
    a = json.loads(export_parquet(con, data_dir).manifest_path.read_text())
    b = json.loads(export_parquet(con, data_dir, force=True).manifest_path.read_text())
    assert [f["sha256"] for f in a["files"]] == [f["sha256"] for f in b["files"]]


def test_changed_data_publishes_new_version_and_prunes_old(pipeline, con):
    data_dir, load = pipeline
    v1 = export_parquet(con, data_dir)
    load("20261202T000000Z", RECORDS + [complaint(9, day=8)])
    v2 = export_parquet(con, data_dir)
    assert v2.status == "published" and v2.records == 9 and v2.export_id != v1.export_id
    load("20261203T000000Z", RECORDS + [complaint(9, day=8), complaint(10, day=8)])
    v3 = export_parquet(con, data_dir, keep_versions=2)
    names = sorted(p.name for p in (dataset_root(data_dir) / "versions").iterdir())
    assert names == sorted([v2.export_id, v3.export_id])  # oldest pruned only after v3 was published
    assert current_export(dataset_root(data_dir)) == v3.path


def test_interrupted_export_keeps_previous_dataset(pipeline, con):
    data_dir, load = pipeline
    v1 = export_parquet(con, data_dir)
    before = {f.name: f.read_bytes() for f in v1.path.rglob("*.parquet")}
    load("20261202T000000Z", RECORDS + [complaint(9, day=8)])
    with pytest.raises(RuntimeError, match="simulated crash"):
        export_parquet(con, data_dir, _fail_after_partitions=1)
    root = dataset_root(data_dir)
    assert current_export(root) == v1.path
    assert {f.name: f.read_bytes() for f in v1.path.rglob("*.parquet")} == before
    assert len(list((root / "versions").glob("_tmp-*"))) == 1  # unpublished work area only
    recovered = export_parquet(con, data_dir)
    assert recovered.status == "published" and recovered.records == 9
    assert not list((root / "versions").glob("_tmp-*"))


def test_failed_validation_is_never_published(pipeline, con, monkeypatch):
    data_dir, load = pipeline
    v1 = export_parquet(con, data_dir)
    load("20261202T000000Z", RECORDS + [complaint(9, day=8)])
    monkeypatch.setattr(pq, "_validate", lambda *a, **k: ["9 Parquet rows != 10 rows (simulated)"])
    with pytest.raises(ExportError, match="failed validation"):
        export_parquet(con, data_dir)
    assert current_export(dataset_root(data_dir)) == v1.path


def test_export_requires_a_successful_load(tmp_path):
    con = duckdb.connect()
    from cfpb_pipeline.database import init_schema
    init_schema(con)
    with pytest.raises(ExportError, match="no successful load"):
        export_parquet(con, tmp_path)


# -- R8 -----------------------------------------------------------------------------------------------------
def test_models_build_from_clean_database_and_pass_all_tests(pipeline, con):
    data_dir, _ = pipeline
    export_parquet(con, data_dir)
    built = build_models(con, data_dir)
    assert all(t.passed for t in built.tests) and len(built.tests) == 18
    assert built.row_counts["marts.fact_complaint"] == 8
    assert built.row_counts["marts.dim_company"] == 2
    assert built.row_counts["marts.dim_geography"] == 3  # CA, PR + 'Not provided'
    assert built.row_counts["marts.dim_product_issue"] == 8
    # dim_date covers Oct 3 .. Nov 7 continuously (sent dates included)
    assert built.row_counts["marts.dim_date"] == (date(2026, 11, 7) - date(2026, 10, 3)).days + 1


def test_fact_grain_keys_and_optional_fields(pipeline, con):
    data_dir, _ = pipeline
    export_parquet(con, data_dir)
    build_models(con, data_dir)
    rows = dict(con.execute(
        """SELECT f.complaint_id, (g.state_code, g.state_name, p.sub_issue, p.fraud_indicator_category,
                  p.is_fraud_related, f.days_to_company, f.is_timely_response, f.has_monetary_relief)
           FROM marts.fact_complaint f
           JOIN marts.dim_geography g USING (geography_key)
           JOIN marts.dim_product_issue p USING (product_issue_key)""").fetchall())
    assert rows["2"][:2] == (None, "Not provided")  # NULL state -> key 0 member
    assert rows["5"][:2] == ("PR", "Puerto Rico")
    assert rows["1"][2:5] == (None, "Fraud or scam", True)  # NULL sub_issue kept as NULL, not invented
    assert rows["3"][3:5] == ("Unauthorized transaction", True)
    assert rows["4"][3:5] == ("Unauthorized transaction", True)
    assert rows["6"][3:5] == ("Identity theft or account security", True)
    assert rows["7"][3:5] == ("Purchase dispute", False)
    assert rows["8"][3:] == ("Other / not fraud-related", False, 0, False, True)
    assert rows["1"][5] == 2  # Oct 3 -> Oct 5
    assert con.execute("SELECT count(*), count(DISTINCT complaint_id) FROM marts.fact_complaint").fetchone() == (8, 8)


def test_rebuild_is_deterministic_and_never_duplicates(pipeline, con):
    data_dir, _ = pipeline
    export_parquet(con, data_dir)
    build_models(con, data_dir)
    tables = ["marts.fact_complaint", "marts.dim_date", "marts.dim_company", "marts.dim_product_issue",
              "marts.dim_geography"]
    first = {t: table_fp(con, t) for t in tables}
    build_models(con, data_dir)
    assert {t: table_fp(con, t) for t in tables} == first
    assert first["marts.fact_complaint"][0] == 8


def test_stale_export_fails_build_and_keeps_previous_marts(pipeline, con):
    data_dir, load = pipeline
    export_parquet(con, data_dir)
    build_models(con, data_dir)
    before = table_fp(con, "marts.fact_complaint")
    load("20261202T000000Z", RECORDS + [complaint(9, day=8)])  # core changed, export not refreshed
    with pytest.raises(ModelError, match="stale export"):
        build_models(con, data_dir)
    assert table_fp(con, "marts.fact_complaint") == before  # nothing was rebuilt


def test_sql_test_03_also_catches_a_stale_export(pipeline, con, monkeypatch):
    """Defence in depth: even without the fingerprint pre-check, model test 03 fails and rolls back."""
    from cfpb_pipeline import models

    data_dir, load = pipeline
    export_parquet(con, data_dir)
    build_models(con, data_dir)
    before = table_fp(con, "marts.fact_complaint")
    load("20261202T000000Z", RECORDS + [complaint(9, day=8)])
    monkeypatch.setattr(models, "_check_export_is_current", lambda *a: None)
    with pytest.raises(ModelError, match="03_staging_reconciles_with_core"):
        build_models(con, data_dir)
    assert table_fp(con, "marts.fact_complaint") == before
    failed = con.execute("SELECT count(*) FROM ops.quality_results WHERE stage = 'models' AND NOT passed").fetchone()[0]
    assert failed == 1


def test_layered_build_staging_then_marts(pipeline, con):
    data_dir, _ = pipeline
    export_parquet(con, data_dir)
    staging = build_models(con, data_dir, layer="staging")
    assert list(staging.row_counts) == ["staging.stg_complaints"]
    assert [t.name for t in staging.tests] == ["03_staging_reconciles_with_core"]
    marts = build_models(con, data_dir, layer="marts")
    assert "marts.fact_complaint" in marts.row_counts and len(marts.tests) == 17
    assert all(t.passed for t in marts.tests)


def test_marts_layer_requires_staging(pipeline, con):
    data_dir, _ = pipeline
    export_parquet(con, data_dir)
    with pytest.raises(ModelError, match="build the staging layer first"):
        build_models(con, data_dir, layer="marts")


def test_model_test_detects_broken_foreign_key(pipeline, con, tmp_path):
    """Mutation check: a fact model that drops the company join must fail the FK test."""
    import shutil
    from cfpb_pipeline.models import SQL_DIR

    data_dir, _ = pipeline
    export_parquet(con, data_dir)
    sql = tmp_path / "sql"
    shutil.copytree(SQL_DIR, sql)
    fact = sql / "marts" / "fact_complaint.sql"
    fact.write_text(fact.read_text().replace("ON c.company_name = s.company_name", "ON FALSE"))
    with pytest.raises(ModelError, match="06_fk_company_key_resolves"):
        build_models(con, data_dir, sql_dir=sql)


def test_build_requires_published_export(pipeline, con):
    data_dir, _ = pipeline
    with pytest.raises(ModelError, match="no published Parquet export"):
        build_models(con, data_dir)
