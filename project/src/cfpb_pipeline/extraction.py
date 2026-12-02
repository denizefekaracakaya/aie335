"""Snapshot extraction (R2): page through the whole scope window and land it in the raw zone.

Pagination uses the API's `search_after` cursor with `sort=created_date_asc`. Offset paging
(`frm`) cannot be used for a full snapshot: the live API rejects frm > 10,000 (measured).
Each hit carries `sort = [date_received_epoch_ms, complaint_id]`; the cursor for the next page
is the last hit's values joined by "_". Because complaint_id breaks ties, the order is total
and no record can fall between two pages.

A run succeeds only if
  * hits.total.value was the same on the first and the last page (the index did not change
    during the run), and
  * the number of records saved == that total, and every complaint_id is unique.
Anything else marks the manifest "failed" and raises ExtractionError (non-zero exit code).
"""

from __future__ import annotations

import logging
import math
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Callable

from .api_client import CfpbClient
from .config import Scope, Settings
from .manifest import FAILED, PARTIAL, SUCCESS, Manifest, PageRecord
from .raw_storage import atomic_write_bytes, page_filename, run_dir, sha256_bytes

log = logging.getLogger(__name__)

# _meta keys copied into the manifest (break_points is a large cursor table and is omitted).
SOURCE_META_KEYS = (
    "license",
    "last_updated",
    "last_indexed",
    "total_record_count",
    "is_data_stale",
    "has_data_issue",
)


class ExtractionError(RuntimeError):
    """The extraction run did not produce a complete, verified snapshot."""


@dataclass(frozen=True)
class ExtractionResult:
    manifest: Manifest
    run_path: Path
    manifest_path: Path


def build_query_params(scope: Scope, since: date, until: date, page_size: int) -> list[tuple[str, str]]:
    """Query parameters shared by every page of a run (the cursor is added per page)."""
    params: list[tuple[str, str]] = [
        ("size", str(page_size)),
        ("sort", "created_date_asc"),
        ("no_aggs", "true"),  # aggregations are not needed and slow the response
        ("date_received_min", since.isoformat()),
        ("date_received_max", until.isoformat()),
    ]
    params.extend(("product", product) for product in scope.products)
    return params


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def make_run_id(now: datetime) -> str:
    return now.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def extract_snapshot(
    settings: Settings,
    scope: Scope,
    since: date,
    until: date,
    *,
    client: CfpbClient | None = None,
    max_pages: int | None = None,
    now: Callable[[], datetime] = _utc_now,
) -> ExtractionResult:
    """Extract every complaint in `scope` received between `since` and `until` (inclusive)."""
    client = client or CfpbClient(settings)
    started = now()
    run_id = make_run_id(started)
    path = run_dir(settings.raw_dir, started.date().isoformat(), run_id)
    if path.exists():
        raise ExtractionError(f"run directory already exists: {path}")
    path.mkdir(parents=True)

    base_params = build_query_params(scope, since, until, settings.page_size)
    manifest = Manifest(
        run_id=run_id,
        scope_name=scope.name,
        snapshot_type="full" if since == scope.start_date else "backfill",
        window_start=since.isoformat(),
        window_end=until.isoformat(),
        endpoint=settings.api_url,
        query_params=[list(p) for p in base_params],
        page_size=settings.page_size,
        started_at=_iso(started),
    )
    manifest_path = manifest.write(path)
    log.info(
        "extract %s: %s snapshot of scope %r, date_received %s..%s -> %s",
        run_id, manifest.snapshot_type, scope.name, since, until, path,
    )

    seen_ids: set[str] = set()
    cursor: str | None = None
    try:
        while True:
            page_no = manifest.page_count + 1
            params = base_params + ([("search_after", cursor)] if cursor else [])
            requests_before = client.request_count
            page = client.get_page(params)
            manifest.request_count += client.request_count - requests_before

            if page.total_relation != "eq":
                raise ExtractionError(f"page {page_no}: total is not exact (relation={page.total_relation!r})")
            if page_no == 1:
                manifest.expected_count = page.total
                manifest.source_meta = {k: page.meta[k] for k in SOURCE_META_KEYS if k in page.meta}
                if page.total == 0:
                    raise ExtractionError(
                        "the API reports 0 complaints for this scope; check the product names in "
                        "configs/scope.toml (unknown names silently match nothing)"
                    )
                if manifest.source_meta.get("is_data_stale") or manifest.source_meta.get("has_data_issue"):
                    log.warning("source _meta flags a data problem: %s", manifest.source_meta)
            manifest.expected_count_final = page.total

            hits = page.hits
            if not hits:
                # The previous page was exactly full and this request found nothing more.
                break

            page_ids = [str(h["_source"]["complaint_id"]) for h in hits]
            duplicates = seen_ids.intersection(page_ids) | {i for i, n in Counter(page_ids).items() if n > 1}
            if duplicates:
                raise ExtractionError(f"page {page_no}: complaint_id seen twice: {sorted(duplicates)[:5]}")
            seen_ids.update(page_ids)

            name = page_filename(page_no)
            atomic_write_bytes(path / name, page.body)  # exact bytes from the API
            dates = [str(h["_source"].get("date_received") or "") for h in hits]
            dates = [d for d in dates if d]
            if dates:
                lo, hi = min(dates), max(dates)
                manifest.min_date_received = min(filter(None, [manifest.min_date_received, lo]))
                manifest.max_date_received = max(filter(None, [manifest.max_date_received, hi]))

            manifest.pages.append(
                PageRecord(
                    page=page_no,
                    file=name,
                    records=len(hits),
                    bytes=len(page.body),
                    sha256=sha256_bytes(page.body),
                    http_status=page.status_code,
                    attempts=page.attempts,
                    elapsed_s=page.elapsed_s,
                    search_after=cursor,
                    first_complaint_id=page_ids[0],
                    last_complaint_id=page_ids[-1],
                    total_reported=page.total,
                )
            )
            manifest.page_count = page_no
            manifest.record_count += len(hits)
            manifest.unique_complaint_ids = len(seen_ids)
            manifest.total_bytes += len(page.body)
            manifest.write(path)

            expected_pages = math.ceil((manifest.expected_count or 0) / settings.page_size)
            log.info(
                "extract %s: page %d/%d saved, %d records (%d/%d so far), %.1f s, attempts=%d",
                run_id, page_no, expected_pages, len(hits), manifest.record_count,
                manifest.expected_count, page.elapsed_s, page.attempts,
            )

            next_cursor = "_".join(str(v) for v in hits[-1]["sort"])
            if next_cursor == cursor:
                raise ExtractionError(f"page {page_no}: cursor did not advance ({cursor})")
            cursor = next_cursor

            if len(hits) < settings.page_size:
                break  # short page = last page
            if max_pages is not None and page_no >= max_pages:
                manifest.status = PARTIAL
                break
            if page_no > expected_pages + 2:
                raise ExtractionError(
                    f"read {page_no} pages but the total {manifest.expected_count} needs only {expected_pages}"
                )

        manifest.count_match = (
            manifest.record_count == manifest.expected_count == manifest.expected_count_final
            and manifest.unique_complaint_ids == manifest.record_count
        )
        if manifest.status == PARTIAL:
            log.warning("extract %s: stopped after %d pages (--max-pages); run is PARTIAL and not loadable",
                        run_id, manifest.page_count)
        elif manifest.expected_count != manifest.expected_count_final:
            raise ExtractionError(
                f"source total changed during extraction ({manifest.expected_count} -> "
                f"{manifest.expected_count_final}); the CFPB index was probably refreshed. Rerun the extraction."
            )
        elif not manifest.count_match:
            raise ExtractionError(
                f"count mismatch: saved {manifest.record_count} records "
                f"({manifest.unique_complaint_ids} unique) but the API reported {manifest.expected_count}"
            )
        else:
            manifest.status = SUCCESS
    except Exception as exc:
        manifest.status = FAILED
        manifest.error = f"{type(exc).__name__}: {exc}"
        manifest.finished_at = _iso(now())
        manifest.write(path)
        log.error("extract %s FAILED: %s (manifest: %s)", run_id, manifest.error, manifest_path)
        if isinstance(exc, ExtractionError):
            raise
        raise ExtractionError(manifest.error) from exc

    manifest.finished_at = _iso(now())
    manifest.write(path)
    log.info(
        "extract %s: %s - %d records in %d pages (%d requests, %.1f MB), expected %s",
        run_id, manifest.status.upper(), manifest.record_count, manifest.page_count,
        manifest.request_count, manifest.total_bytes / 1e6, manifest.expected_count,
    )
    return ExtractionResult(manifest=manifest, run_path=path, manifest_path=manifest_path)
