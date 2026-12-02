"""HTTP client for the CFPB Consumer Complaint Database search API.

Responsibilities: timeouts, a minimum interval between requests, retries with exponential
backoff on 429/5xx/network errors (honouring Retry-After), and validation that a response is
a usable search result. It returns the response body bytes UNCHANGED so the raw zone can store
exactly what the API sent.
"""

from __future__ import annotations

import json
import logging
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Callable, Mapping, Protocol, Sequence

import requests

from .config import Settings

log = logging.getLogger(__name__)

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class ApiError(RuntimeError):
    """A request failed permanently (non-retryable status, or retries exhausted)."""


class InvalidResponseError(ApiError):
    """The API answered 200 but the body is not a usable search result."""


class _Session(Protocol):
    def get(self, url: str, *, params: Any, timeout: Any, headers: Any) -> requests.Response: ...


@dataclass(frozen=True)
class ApiPage:
    """One successful API response."""

    body: bytes  # exact response body, never re-serialised
    data: dict[str, Any]  # parsed copy, used only for control flow and the manifest
    status_code: int
    url: str
    attempts: int  # 1 = succeeded first time
    elapsed_s: float

    @property
    def hits(self) -> list[dict[str, Any]]:
        return self.data["hits"]["hits"]

    @property
    def total(self) -> int:
        return int(self.data["hits"]["total"]["value"])

    @property
    def total_relation(self) -> str:
        return str(self.data["hits"]["total"].get("relation", "eq"))

    @property
    def meta(self) -> dict[str, Any]:
        return self.data.get("_meta") or {}


def parse_retry_after(value: str | None, now: datetime | None = None) -> float | None:
    """Return the wait in seconds from a Retry-After header (delta-seconds or HTTP-date)."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    now = now or datetime.now(timezone.utc)
    return max(0.0, (when - now).total_seconds())


def validate_search_body(data: Any) -> None:
    """Raise InvalidResponseError unless `data` has the search-result shape the extractor relies on."""
    if not isinstance(data, dict):
        raise InvalidResponseError("response JSON is not an object")
    hits = data.get("hits")
    if not isinstance(hits, dict):
        raise InvalidResponseError("response has no 'hits' object")
    total = hits.get("total")
    if not isinstance(total, dict) or not isinstance(total.get("value"), int):
        raise InvalidResponseError("response has no integer 'hits.total.value'")
    if not isinstance(hits.get("hits"), list):
        raise InvalidResponseError("response has no 'hits.hits' list")
    for i, hit in enumerate(hits["hits"]):
        source = hit.get("_source") if isinstance(hit, dict) else None
        if not isinstance(source, dict) or not source.get("complaint_id"):
            raise InvalidResponseError(f"hit {i} has no '_source.complaint_id'")
        sort = hit.get("sort")
        if not isinstance(sort, list) or len(sort) != 2:
            raise InvalidResponseError(f"hit {i} has no two-part 'sort' cursor value")


class CfpbClient:
    """Polite, retrying GET client. `session`, `sleep` and `clock` are injectable for tests."""

    def __init__(
        self,
        settings: Settings,
        session: _Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        jitter: Callable[[], float] = random.random,
    ) -> None:
        self.settings = settings
        self.session: _Session = session or requests.Session()
        self._sleep = sleep
        self._clock = clock
        self._jitter = jitter
        self._last_request_at: float | None = None
        self.request_count = 0  # every HTTP attempt, including retries

    # -- politeness ---------------------------------------------------------------------------
    def _throttle(self) -> None:
        if self._last_request_at is None:
            return
        wait = self.settings.min_request_interval_s - (self._clock() - self._last_request_at)
        if wait > 0:
            self._sleep(wait)

    def _backoff(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return min(retry_after, self.settings.retry_after_max_s)
        delay = self.settings.backoff_base_s * (2 ** (attempt - 1))
        delay += self._jitter() * self.settings.backoff_base_s  # spread out synchronised retries
        return min(delay, self.settings.backoff_max_s)

    # -- request ------------------------------------------------------------------------------
    def get_page(self, params: Mapping[str, Any] | Sequence[tuple[str, Any]]) -> ApiPage:
        """GET the search endpoint with `params`; retry transient failures; validate the body."""
        max_attempts = self.settings.max_retries + 1
        timeout = (self.settings.connect_timeout_s, self.settings.read_timeout_s)
        headers = {"Accept": "application/json", "User-Agent": self.settings.user_agent}
        last_problem = "no attempt made"

        for attempt in range(1, max_attempts + 1):
            self._throttle()
            started = self._clock()
            self._last_request_at = started
            self.request_count += 1
            retry_after: float | None = None
            try:
                response = self.session.get(
                    self.settings.api_url, params=params, timeout=timeout, headers=headers
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_problem = f"{type(exc).__name__}: {exc}"
            else:
                status = response.status_code
                if status == 200:
                    try:
                        data = json.loads(response.content)
                    except ValueError as exc:
                        # A truncated transfer is transient: retry it.
                        last_problem = f"HTTP 200 but body is not valid JSON ({exc})"
                    else:
                        validate_search_body(data)  # wrong shape is permanent: no retry
                        return ApiPage(
                            body=response.content,
                            data=data,
                            status_code=status,
                            url=response.url or self.settings.api_url,
                            attempts=attempt,
                            elapsed_s=round(self._clock() - started, 3),
                        )
                elif status in RETRYABLE_STATUS:
                    retry_after = parse_retry_after(response.headers.get("Retry-After"))
                    last_problem = f"HTTP {status}"
                else:
                    snippet = response.text[:300].replace("\n", " ")
                    hint = (
                        " (a 403 from the CDN usually means the User-Agent was blocked; see Settings.user_agent)"
                        if status == 403
                        else ""
                    )
                    raise ApiError(
                        f"HTTP {status}{hint} from {self.settings.api_url} is not retryable; "
                        f"params={params!r}; body starts: {snippet!r}"
                    )

            if attempt < max_attempts:
                delay = self._backoff(attempt, retry_after)
                log.warning(
                    "request attempt %d/%d failed (%s); retrying in %.1f s",
                    attempt, max_attempts, last_problem, delay,
                )
                self._sleep(delay)

        raise ApiError(f"giving up after {max_attempts} attempts; last problem: {last_problem}")
