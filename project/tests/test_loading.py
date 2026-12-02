"""R3 acceptance tests A-F: full-snapshot load, idempotency, new/changed records, failure
recovery, backfill. Offline fixtures only (raw pages + manifests written like the extractor)."""

from __future__ import annotations

import json
from datetime import date

import pytest

from cfpb_pipeline.database import content_hash
from cfpb_pipeline.quality import QualityError
from cfpb_pipeline.snapshot import LoadError, find_run, load_snapshot

from conftest import TEST_SCOPE, complaint, write_run

BASE = [complaint(100 + i, day=1 + i) for i in range(6)]  # 6 complaints, received Nov 1..6


def core_rows(con):
    return con.execute("SELECT * FROM core.complaints ORDER BY complaint_id").fetchall()


def runs(con, status=None):
    sql = "SELECT run_id, status, inserted, updated, unchanged, absent_from_snapshot FROM ops.snapshot_runs"
    rows = con.execute(sql + " ORDER BY started_at").fetchall()
    return [r for r in rows if status is None or r[1] == status]


def load(con, path, accepted, **kw):
    return load_snapshot(con, path, TEST_SCOPE, accepted, **kw)


# -- Test A: initial load -------------------------------------------------------------------------------
def test_a_initial_load(tmp_path, con, accepted):
    path = write_run(tmp_path / "raw", "20261201T000000Z", BASE)
    result = load(con, path, accepted)
    assert (result.status, result.inserted, result.updated, result.unchanged) == ("success", 6, 0, 0)
    assert con.execute("SELECT count(*), count(DISTINCT complaint_id) FROM core.complaints").fetchone() == (6, 6)
    # dropped fields never reach core
    cols = [c[0] for c in con.execute("DESCRIBE core.complaints").fetchall()]
    assert "zip_code" not in cols and "tags" not in cols and "company_public_response" not in cols
    assert runs(con) == [("20261201T000000Z", "success", 6, 0, 0, 0)]


# -- Test B: idempotency --------------------------------------------------------------------------------
def test_b_identical_snapshot_changes_nothing(tmp_path, con, accepted):
    path = write_run(tmp_path / "raw", "20261201T000000Z", BASE)
    load(con, path, accepted)
    before = core_rows(con)

    skipped = load(con, path, accepted)  # same run again without --reprocess
    assert skipped.status == "skipped"

    again = load(con, path, accepted, reprocess=True)
    assert (again.inserted, again.updated, again.unchanged) == (0, 0, 6)
    # A different extraction run with identical content: still nothing written
    path2 = write_run(tmp_path / "raw", "20261202T000000Z", list(reversed(BASE)), page_size=4)
    third = load(con, path2, accepted)
    assert (third.inserted, third.updated, third.unchanged) == (0, 0, 6)
    assert core_rows(con) == before  # byte-for-byte the same rows, incl. operational columns
    assert con.execute("SELECT count(*) - count(DISTINCT complaint_id) FROM core.complaints").fetchone()[0] == 0


# -- Test C: new record ------------------------------------------------------------------------------------
def test_c_new_record_is_inserted_once(tmp_path, con, accepted):
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", BASE), accepted)
    result = load(con, write_run(tmp_path / "raw", "20261202T000000Z", BASE + [complaint(999, day=7)]), accepted)
    assert (result.inserted, result.updated, result.unchanged) == (1, 0, 6)
    assert con.execute("SELECT count(*) FROM core.complaints").fetchone()[0] == 7
    assert con.execute(
        "SELECT first_loaded_run_id FROM core.complaints WHERE complaint_id = '999'").fetchone()[0] == "20261202T000000Z"


# -- Test D: changed record ----------------------------------------------------------------------------
def test_d_changed_record_is_updated_not_duplicated(tmp_path, con, accepted):
    first = [complaint(100, company_response="In progress")] + BASE[1:]
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", first), accepted)
    old_hash = con.execute("SELECT content_hash FROM core.complaints WHERE complaint_id='100'").fetchone()[0]

    second = [complaint(100, company_response="Closed with monetary relief")] + BASE[1:]
    result = load(con, write_run(tmp_path / "raw", "20261202T000000Z", second), accepted)
    assert (result.inserted, result.updated, result.unchanged) == (0, 1, 5)
    row = con.execute(
        """SELECT count(*), any_value(company_response), any_value(content_hash),
                  any_value(first_loaded_run_id), any_value(last_changed_run_id)
           FROM core.complaints WHERE complaint_id = '100'""").fetchone()
    assert row[0] == 1 and row[1] == "Closed with monetary relief"
    assert row[2] != old_hash and row[2] == content_hash(second[0])
    assert row[3:] == ("20261201T000000Z", "20261202T000000Z")
    # unchanged rows keep their original last_changed_run_id: no unnecessary updates
    assert con.execute("SELECT count(*) FROM core.complaints WHERE last_changed_run_id = '20261201T000000Z'"
                       ).fetchone()[0] == 5


def test_change_in_dropped_field_only_is_not_an_update(tmp_path, con, accepted):
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", BASE), accepted)
    second = [complaint(100, day=1, zip_code="999XX", tags="Servicemember")] + BASE[1:]
    result = load(con, write_run(tmp_path / "raw", "20261202T000000Z", second), accepted)
    assert result.updated == 0  # zip_code/tags are not modelled, so they are not part of the hash


# -- Test E: failure recovery ----------------------------------------------------------------------------
@pytest.mark.parametrize(
    "bad_records, expected_check",
    [
        (BASE[:5] + [complaint(101, day=2)], "complaint_id_unique"),  # duplicate business key
        (BASE[:5] + [complaint(None, day=2)], "complaint_id_not_null"),
        (BASE[:5] + [complaint(555, date_received="2026-13-45T00:00:00.000Z")], "dates_valid"),
        (BASE[:5] + [complaint(555, timely="Maybe")], "accepted_values"),
        (BASE[:5] + [complaint(555, product="Mortgage")], "accepted_values"),
        (BASE[:5] + [complaint(555, day=20)], "date_received_in_window"),  # outside 11-01..11-08
        (BASE[:5] + [complaint(555, company=None)], "required_fields_present"),
    ],
)
def test_e_invalid_snapshot_is_rolled_back(tmp_path, con, accepted, bad_records, expected_check):
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", BASE), accepted)
    before = core_rows(con)

    bad = write_run(tmp_path / "raw", "20261202T000000Z",
                    [complaint(100, company_response="In progress")] + bad_records[1:])  # also has a real change
    with pytest.raises(QualityError) as info:
        load(con, bad, accepted)
    assert expected_check in str(info.value)

    assert core_rows(con) == before  # previous successful dataset intact, the real change NOT applied
    assert runs(con, "success") == [("20261201T000000Z", "success", 6, 0, 0, 0)]
    failed = runs(con, "failed")
    assert len(failed) == 1 and failed[0][0] == "20261202T000000Z"
    stored = con.execute("SELECT check_name FROM ops.quality_results WHERE NOT passed").fetchall()
    assert (expected_check,) in stored


def test_e_crash_mid_merge_rolls_back(tmp_path, con, accepted):
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", BASE), accepted)
    before = core_rows(con)
    changed = [complaint(100, company_response="In progress")] + BASE[1:] + [complaint(777, day=8)]
    with pytest.raises(RuntimeError, match="simulated crash"):
        load(con, write_run(tmp_path / "raw", "20261202T000000Z", changed), accepted, _fail_after_update=True)
    assert core_rows(con) == before  # the UPDATE that already ran was rolled back too
    assert [r[1] for r in runs(con)] == ["success", "failed"]


def test_e_tampered_raw_file_is_refused_before_loading(tmp_path, con, accepted):
    path = write_run(tmp_path / "raw", "20261201T000000Z", BASE)
    page = path / "page_00001.json"
    page.write_bytes(page.read_bytes().replace(b"EXAMPLE BANK", b"EXAMPLE BANQ"))
    with pytest.raises(LoadError, match="sha256 does not match"):
        load(con, path, accepted)
    assert con.execute("SELECT count(*) FROM core.complaints").fetchone()[0] == 0


@pytest.mark.parametrize("status", ["failed", "partial", "running"])
def test_e_unsuccessful_runs_are_not_loadable(tmp_path, con, accepted, status):
    path = write_run(tmp_path / "raw", "20261201T000000Z", BASE, status=status)
    with pytest.raises(LoadError, match="only 'success' runs are loadable"):
        load(con, path, accepted)


def test_e_manifest_count_mismatch_is_refused(tmp_path, con, accepted):
    path = write_run(tmp_path / "raw", "20261201T000000Z", BASE)
    data = json.loads((path / "manifest.json").read_text())
    data["record_count"] = data["expected_count"] = 7
    (path / "manifest.json").write_text(json.dumps(data))
    with pytest.raises(LoadError, match="do not add up"):
        load(con, path, accepted)


def test_older_run_cannot_overwrite_newer_data(tmp_path, con, accepted):
    old = write_run(tmp_path / "raw", "20261201T000000Z", BASE)
    new = write_run(tmp_path / "raw", "20261202T000000Z", BASE)
    load(con, new, accepted)
    with pytest.raises(LoadError, match="older than the already loaded run"):
        load(con, old, accepted)


# -- Test F: backfill --------------------------------------------------------------------------------------
def test_f_since_loads_only_the_date_scoped_records(tmp_path, con, accepted):
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", BASE), accepted)  # Nov 1..6
    changed = [complaint(100 + i, day=1 + i, company_response="In progress") for i in range(6)]
    path = write_run(tmp_path / "raw", "20261202T000000Z", changed)
    result = load(con, path, accepted, since=date(2026, 11, 4))
    assert result.staged_rows == 3 and result.updated == 3 and result.inserted == 0  # Nov 4, 5, 6 only
    responses = dict(con.execute("SELECT complaint_id, company_response FROM core.complaints").fetchall())
    assert [responses[str(100 + i)] for i in range(6)] == ["Closed with explanation"] * 3 + ["In progress"] * 3
    assert con.execute("SELECT count(*) - count(DISTINCT complaint_id) FROM core.complaints").fetchone()[0] == 0
    assert result.window_start == date(2026, 11, 4)


def test_f_backfill_extraction_run_and_absent_records_are_kept(tmp_path, con, accepted):
    load(con, write_run(tmp_path / "raw", "20261201T000000Z", BASE), accepted)
    # API backfill run for Nov 4..12 in which complaint 105 (Nov 6) no longer appears
    backfill = write_run(tmp_path / "raw", "20261202T000000Z", BASE[3:5] + [complaint(888, day=9)],
                         window=("2026-11-04", "2026-11-12"))
    result = load(con, backfill, accepted)
    assert (result.inserted, result.updated, result.unchanged, result.absent_from_snapshot) == (1, 0, 2, 1)
    assert con.execute("SELECT count(*) FROM core.complaints WHERE complaint_id = '105'").fetchone()[0] == 1
    assert con.execute("SELECT count(*) FROM core.complaints").fetchone()[0] == 7


def test_since_outside_window_is_rejected(tmp_path, con, accepted):
    path = write_run(tmp_path / "raw", "20261201T000000Z", BASE)
    with pytest.raises(LoadError, match="outside the snapshot window"):
        load(con, path, accepted, since=date(2026, 10, 1))


def test_find_run_picks_newest_successful(tmp_path):
    raw = tmp_path / "raw"
    write_run(raw, "20261201T000000Z", BASE)
    write_run(raw, "20261202T000000Z", BASE, status="failed")
    assert find_run(raw, None).name == "run_id=20261201T000000Z"
    with pytest.raises(LoadError, match="no extraction run"):
        find_run(raw, "19990101T000000Z")
