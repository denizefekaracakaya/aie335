"""Extraction manifest: the traceable record of one extraction run.

The manifest is rewritten (atomically) after every page, so an interrupted run still leaves
an accurate record with status "running" or "failed". Downstream steps only accept a manifest
whose status is "success". It never contains secrets (the API has none).
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from .raw_storage import atomic_write_bytes

MANIFEST_NAME = "manifest.json"
MANIFEST_VERSION = 1

# Run statuses
RUNNING = "running"
SUCCESS = "success"  # complete and verified: loadable
PARTIAL = "partial"  # stopped early on purpose (--max-pages): never loadable
FAILED = "failed"


@dataclass
class PageRecord:
    page: int
    file: str  # relative to the run directory
    records: int
    bytes: int
    sha256: str
    http_status: int
    attempts: int
    elapsed_s: float
    search_after: str | None  # cursor sent with this request (None for the first page)
    first_complaint_id: str | None
    last_complaint_id: str | None
    total_reported: int  # hits.total.value in this response


@dataclass
class Manifest:
    run_id: str
    scope_name: str
    snapshot_type: str  # "full" (whole scope) or "backfill" (--since later than scope start)
    window_start: str  # inclusive date_received lower bound
    window_end: str  # inclusive date_received upper bound
    endpoint: str
    query_params: list[list[str]]  # exact parameters sent (minus the per-page cursor)
    page_size: int
    started_at: str
    status: str = RUNNING
    finished_at: str | None = None
    manifest_version: int = MANIFEST_VERSION
    expected_count: int | None = None  # hits.total.value of the first page
    expected_count_final: int | None = None  # hits.total.value of the last page
    record_count: int = 0
    unique_complaint_ids: int = 0
    count_match: bool | None = None
    page_count: int = 0
    request_count: int = 0  # HTTP attempts including retries
    total_bytes: int = 0
    min_date_received: str | None = None
    max_date_received: str | None = None
    source_meta: dict[str, Any] = field(default_factory=dict)
    pages: list[PageRecord] = field(default_factory=list)
    error: str | None = None
    # Kept only so manifests written under the withdrawn 14-day redaction (D30, see D31) stay readable;
    # nothing sets it any more.
    redaction: dict[str, Any] | None = None

    def to_json_bytes(self) -> bytes:
        return (json.dumps(asdict(self), indent=2, ensure_ascii=False) + "\n").encode("utf-8")

    def write(self, directory: Path) -> Path:
        path = directory / MANIFEST_NAME
        atomic_write_bytes(path, self.to_json_bytes(), overwrite=True)
        return path

    @classmethod
    def read(cls, path: Path) -> "Manifest":
        data = json.loads(path.read_text(encoding="utf-8"))
        pages = [PageRecord(**p) for p in data.pop("pages", [])]
        return cls(**data, pages=pages)
