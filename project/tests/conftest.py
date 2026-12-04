"""Shared test helpers: a scripted fake HTTP session (no network) and synthetic API pages."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

import pytest
import requests
from requests.structures import CaseInsensitiveDict

from cfpb_pipeline.config import Settings


def make_response(status: int = 200, body: bytes | str = b"", headers: dict[str, str] | None = None) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response._content = body.encode() if isinstance(body, str) else body
    response.headers = CaseInsensitiveDict(headers or {"Content-Type": "application/json"})
    response.url = "https://example.test/api"
    return response


def make_hit(complaint_id: int, epoch_ms: int, date: str = "2026-11-20T10:00:00.000Z") -> dict[str, Any]:
    return {
        "_index": "complaint-public-v1",
        "_id": str(complaint_id),
        "_score": None,
        "_source": {
            "complaint_id": str(complaint_id),
            "date_received": date,
            "product": "Credit card",
            "issue": "Fraud or scam",
            "zip_code": "12345",
        },
        "sort": [epoch_ms, str(complaint_id)],
    }


def make_page_body(hits: list[dict[str, Any]], total: int) -> bytes:
    """Compact JSON with a deliberately unusual key order: the raw zone must keep it byte for byte."""
    payload = {
        "took": 7,
        "hits": {"total": {"value": total, "relation": "eq"}, "max_score": None, "hits": hits},
        "_meta": {"license": "CC0", "last_updated": "2026-11-30T12:00:00-05:00", "break_points": {"2": [1, "x"]}},
    }
    return json.dumps(payload, separators=(",", ":")).encode()


@dataclass
class FakeSession:
    """Returns scripted responses (or raises scripted exceptions) and records every call."""

    script: list[requests.Response | Exception]
    calls: list[dict[str, Any]] = field(default_factory=list)

    def get(self, url: str, *, params: Any, timeout: Any, headers: Any) -> requests.Response:
        self.calls.append({"url": url, "params": list(params), "timeout": timeout, "headers": headers})
        if not self.script:
            raise AssertionError("FakeSession: more requests than scripted")
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class FakeClock:
    """Deterministic monotonic clock; sleep() advances it and records the duration."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        api_url="https://example.test/api",
        data_dir=tmp_path / "data",
        page_size=2,
        min_request_interval_s=1.0,
        connect_timeout_s=5.0,
        read_timeout_s=30.0,
        max_retries=3,
        backoff_base_s=2.0,
        backoff_max_s=60.0,
    )


@pytest.fixture
def fake_clock() -> FakeClock:
    return FakeClock()


# -- raw snapshot fixtures for loader / quality tests -------------------------------------------------
import hashlib as _hashlib
from datetime import date as _date
from pathlib import Path as _Path

from cfpb_pipeline.config import Scope
from cfpb_pipeline.manifest import Manifest, PageRecord
from cfpb_pipeline.quality import AcceptedValues

TEST_SCOPE = Scope(name="test_scope", start_date=_date(2026, 11, 1), products=("Credit card", "Prepaid card"))


def complaint(cid: int | str | None, day: int = 5, **overrides: Any) -> dict[str, Any]:
    """A valid _source record as the CFPB API publishes it (15 fields)."""
    record = {
        "product": "Credit card",
        "date_sent_to_company": f"2026-11-{day:02d}T12:00:00.000Z",
        "issue": "Fraud or scam",
        "sub_product": "General-purpose credit card or charge card",
        "zip_code": "12345",
        "tags": None,
        "complaint_id": None if cid is None else str(cid),
        "timely": "Yes",
        "company_response": "Closed with explanation",
        "submitted_via": "Web",
        "company": "EXAMPLE BANK, N.A.",
        "date_received": f"2026-11-{day:02d}T08:00:00.000Z",
        "state": "CA",
        "company_public_response": None,
        "sub_issue": None,
    }
    record.update(overrides)
    return record


def write_run(
    raw_dir: _Path,
    run_id: str,
    records: list[dict[str, Any]],
    *,
    page_size: int = 2,
    window: tuple[str, str] = ("2026-11-01", "2026-11-08"),
    scope_name: str = "test_scope",
    status: str = "success",
) -> _Path:
    """Write raw pages + a consistent manifest exactly as extract_snapshot would."""
    path = raw_dir / f"extract_date={run_id[:4]}-{run_id[4:6]}-{run_id[6:8]}" / f"run_id={run_id}"
    path.mkdir(parents=True)
    pages = []
    chunks = [records[i:i + page_size] for i in range(0, len(records), page_size)] or [[]]
    for n, chunk in enumerate(chunks, start=1):
        hits = [{"_index": "complaint-public-v1", "_id": r.get("complaint_id"), "_score": None,
                 "_source": r, "sort": [n * 1000 + i, str(r.get("complaint_id"))]} for i, r in enumerate(chunk)]
        body = make_page_body(hits, total=len(records))
        name = f"page_{n:05d}.json"
        (path / name).write_bytes(body)
        pages.append(PageRecord(page=n, file=name, records=len(chunk), bytes=len(body),
                                sha256=_hashlib.sha256(body).hexdigest(), http_status=200, attempts=1,
                                elapsed_s=0.1, search_after=None, first_complaint_id=None,
                                last_complaint_id=None, total_reported=len(records)))
    Manifest(
        run_id=run_id, scope_name=scope_name,
        snapshot_type="full" if window[0] == "2026-11-01" else "backfill",
        window_start=window[0], window_end=window[1], endpoint="https://example.test/api",
        query_params=[], page_size=page_size, started_at="2026-12-01T00:00:00Z", status=status,
        finished_at="2026-12-01T00:01:00Z", expected_count=len(records), expected_count_final=len(records),
        record_count=len(records), unique_complaint_ids=len({r.get("complaint_id") for r in records}),
        count_match=True, page_count=len(pages), request_count=len(pages), pages=pages,
        source_meta={"license": "CC0", "last_updated": "2026-11-30T12:00:00-05:00"},
    ).write(path)
    return path


@pytest.fixture
def accepted() -> AcceptedValues:
    return AcceptedValues.load(TEST_SCOPE.products)


@pytest.fixture
def con(tmp_path):
    import duckdb

    connection = duckdb.connect(str(tmp_path / "test.duckdb"))
    yield connection
    connection.close()


# -- offline guarantee ---------------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    """Every test runs offline: any attempt to open a network connection fails the test."""
    import socket

    def refuse(*args, **kwargs):
        raise RuntimeError("network access is disabled in the test suite (tests must not call the CFPB API)")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)


@pytest.fixture(autouse=True)
def _hermetic_settings(monkeypatch):
    """Tests never see the developer's .env or CI-level CFPB_* variables unless they set them."""
    import os

    import cfpb_pipeline.config as config

    for name in list(os.environ):
        if name.startswith("CFPB_"):
            monkeypatch.delenv(name)
    monkeypatch.setattr(config, "load_dotenv", lambda path: None)


def mark_redacted(raw_dir: _Path) -> None:
    """Pretend every successful run was already redacted: only then may retention compress it."""
    for path in raw_dir.glob("*/run_id=*/manifest.json"):
        m = Manifest.read(path)
        if m.status == "success":
            m.redaction = {"fields": ["zip_code", "tags"]}
            m.write(path.parent)
