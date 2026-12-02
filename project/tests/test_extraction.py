"""Unit tests for snapshot extraction: pagination, raw preservation, manifest, count checks."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone

import pytest

from cfpb_pipeline.api_client import CfpbClient
from cfpb_pipeline.config import ConfigError, Scope, resolve_window
from cfpb_pipeline.extraction import ExtractionError, build_query_params, extract_snapshot
from cfpb_pipeline.manifest import Manifest

from conftest import FakeSession, make_hit, make_page_body, make_response

SCOPE = Scope(name="test_scope", start_date=date(2026, 11, 1), products=("Credit card", "Prepaid card"))
SINCE, UNTIL = date(2026, 11, 1), date(2026, 11, 30)
NOW = datetime(2026, 12, 1, 8, 30, 0, tzinfo=timezone.utc)


def run(settings, fake_clock, bodies, **kwargs):
    session = FakeSession([make_response(200, b) for b in bodies])
    client = CfpbClient(settings, session=session, sleep=fake_clock.sleep, clock=fake_clock.clock, jitter=lambda: 0.0)
    result = extract_snapshot(settings, SCOPE, kwargs.pop("since", SINCE), UNTIL, client=client, now=lambda: NOW, **kwargs)
    return result, session


def five_record_pages(total: int = 5) -> list[bytes]:
    hits = [make_hit(100 + i, 1_000 + i, f"2026-11-0{i + 1}T00:00:00.000Z") for i in range(5)]
    return [make_page_body(hits[0:2], total), make_page_body(hits[2:4], total), make_page_body(hits[4:5], total)]


def test_paginates_with_search_after_cursor(settings, fake_clock):
    result, session = run(settings, fake_clock, five_record_pages())
    cursors = [dict(c["params"]).get("search_after") for c in session.calls]
    assert cursors == [None, "1001_101", "1003_103"]  # last hit's sort values of the previous page
    first = session.calls[0]["params"]
    assert ("product", "Credit card") in first and ("product", "Prepaid card") in first
    assert ("sort", "created_date_asc") in first and ("size", "2") in first
    assert result.manifest.status == "success"


def test_raw_pages_are_byte_identical_and_checksummed(settings, fake_clock):
    bodies = five_record_pages()
    result, _ = run(settings, fake_clock, bodies)
    for body, page in zip(bodies, result.manifest.pages):
        saved = (result.run_path / page.file).read_bytes()
        assert saved == body
        assert page.sha256 == hashlib.sha256(body).hexdigest()
        assert page.bytes == len(body)
    assert not list(result.run_path.glob("*.tmp"))  # atomic rename left no temporary files


def test_manifest_is_complete(settings, fake_clock):
    result, _ = run(settings, fake_clock, five_record_pages())
    on_disk = Manifest.read(result.manifest_path)
    assert on_disk.run_id == "20261201T083000Z"
    assert result.run_path.parent.name == "extract_date=2026-12-01"
    assert on_disk.status == "success" and on_disk.count_match is True
    assert on_disk.expected_count == on_disk.record_count == on_disk.unique_complaint_ids == 5
    assert on_disk.page_count == 3 and on_disk.request_count == 3
    assert on_disk.snapshot_type == "full"
    assert on_disk.window_start == "2026-11-01" and on_disk.window_end == "2026-11-30"
    assert on_disk.min_date_received == "2026-11-01T00:00:00.000Z"
    assert on_disk.max_date_received == "2026-11-05T00:00:00.000Z"
    assert on_disk.source_meta == {"license": "CC0", "last_updated": "2026-11-30T12:00:00-05:00"}
    assert on_disk.finished_at is not None and on_disk.error is None


def test_exactly_full_last_page_stops_on_empty_page(settings, fake_clock):
    hits = [make_hit(1, 1), make_hit(2, 2)]
    result, session = run(settings, fake_clock, [make_page_body(hits, 2), make_page_body([], 2)])
    assert len(session.calls) == 2
    assert result.manifest.page_count == 1  # the empty response is not stored as a page
    assert result.manifest.status == "success"


def test_count_mismatch_fails_run_and_marks_manifest(settings, fake_clock):
    with pytest.raises(ExtractionError, match="count mismatch"):
        run(settings, fake_clock, five_record_pages(total=6)[:2] + [make_page_body([], 6)])
    manifest = Manifest.read(next(settings.raw_dir.rglob("manifest.json")))
    assert manifest.status == "failed" and "count mismatch" in manifest.error


def test_total_changing_during_run_fails(settings, fake_clock):
    pages = five_record_pages()
    hits = [make_hit(104, 1004)]
    pages[2] = make_page_body(hits, total=6)  # index refreshed between page 1 and page 3
    with pytest.raises(ExtractionError, match="source total changed"):
        run(settings, fake_clock, pages)


def test_duplicate_complaint_across_pages_fails(settings, fake_clock):
    page1 = make_page_body([make_hit(1, 1), make_hit(2, 2)], 4)
    page2 = make_page_body([make_hit(2, 3), make_hit(3, 4)], 4)
    with pytest.raises(ExtractionError, match="seen twice"):
        run(settings, fake_clock, [page1, page2])


def test_zero_total_is_refused(settings, fake_clock):
    with pytest.raises(ExtractionError, match="0 complaints"):
        run(settings, fake_clock, [make_page_body([], 0)])


def test_api_failure_is_recorded_in_manifest(settings, fake_clock):
    session = FakeSession([make_response(200, five_record_pages()[0]), make_response(404, "not found")])
    client = CfpbClient(settings, session=session, sleep=fake_clock.sleep, clock=fake_clock.clock)
    with pytest.raises(ExtractionError, match="HTTP 404"):
        extract_snapshot(settings, SCOPE, SINCE, UNTIL, client=client, now=lambda: NOW)
    manifest = Manifest.read(next(settings.raw_dir.rglob("manifest.json")))
    assert manifest.status == "failed" and manifest.page_count == 1  # page 1 stays traceable


def test_max_pages_marks_run_partial(settings, fake_clock):
    result, session = run(settings, fake_clock, five_record_pages()[:1], max_pages=1)
    assert result.manifest.status == "partial" and len(session.calls) == 1


def test_backfill_is_labelled(settings, fake_clock):
    result, _ = run(settings, fake_clock, five_record_pages(), since=date(2026, 11, 15))
    assert result.manifest.snapshot_type == "backfill"
    assert ["date_received_min", "2026-11-15"] in result.manifest.query_params


def test_raw_manifest_contains_no_secret_like_fields(settings, fake_clock):
    result, _ = run(settings, fake_clock, five_record_pages())
    text = result.manifest_path.read_text().lower()
    for word in ("api_key", "token", "password", "authorization"):
        assert word not in text


def test_query_params_shape():
    params = build_query_params(SCOPE, SINCE, UNTIL, 1000)
    assert params[:5] == [
        ("size", "1000"), ("sort", "created_date_asc"), ("no_aggs", "true"),
        ("date_received_min", "2026-11-01"), ("date_received_max", "2026-11-30"),
    ]
    assert [v for k, v in params if k == "product"] == ["Credit card", "Prepaid card"]


def test_resolve_window_defaults_and_validation():
    assert resolve_window(SCOPE, None, None, now=NOW) == (date(2026, 11, 1), date(2026, 11, 30))
    with pytest.raises(ConfigError, match="before the scope start"):
        resolve_window(SCOPE, date(2026, 10, 31), None, now=NOW)
    with pytest.raises(ConfigError, match="before --since"):
        resolve_window(SCOPE, date(2026, 11, 20), date(2026, 11, 10), now=NOW)


def test_scope_file_in_repo_is_valid():
    scope = Scope.load()
    assert scope.start_date == date(2025, 12, 1)
    assert "Credit card" in scope.products and len(scope.products) == 4
    json.dumps(scope.products)  # plain strings
