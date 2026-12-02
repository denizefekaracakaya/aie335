"""Unit tests for the HTTP client: timeouts, retries, Retry-After, throttling, validation."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
import requests

from cfpb_pipeline.api_client import (
    ApiError,
    CfpbClient,
    InvalidResponseError,
    parse_retry_after,
)

from conftest import FakeSession, make_hit, make_page_body, make_response

OK_BODY = make_page_body([make_hit(1, 100)], total=1)


def client_for(settings, fake_clock, script):
    session = FakeSession(list(script))
    client = CfpbClient(settings, session=session, sleep=fake_clock.sleep, clock=fake_clock.clock, jitter=lambda: 0.0)
    return client, session


def test_success_returns_exact_body_and_sends_timeouts(settings, fake_clock):
    client, session = client_for(settings, fake_clock, [make_response(200, OK_BODY)])
    page = client.get_page([("size", "2")])
    assert page.body == OK_BODY  # bytes untouched
    assert page.total == 1 and page.attempts == 1
    assert session.calls[0]["timeout"] == (5.0, 30.0)  # (connect, read)
    assert "python-requests/" in session.calls[0]["headers"]["User-Agent"]


def test_429_honours_retry_after_seconds(settings, fake_clock):
    client, _ = client_for(
        settings, fake_clock,
        [make_response(429, "slow down", {"Retry-After": "7"}), make_response(200, OK_BODY)],
    )
    page = client.get_page([])
    assert page.attempts == 2
    assert 7.0 in fake_clock.sleeps
    assert client.request_count == 2


def test_5xx_uses_exponential_backoff(settings, fake_clock):
    client, _ = client_for(
        settings, fake_clock,
        [make_response(503), make_response(502), make_response(500), make_response(200, OK_BODY)],
    )
    page = client.get_page([])
    assert page.attempts == 4
    backoffs = [s for s in fake_clock.sleeps if s >= 2.0]
    assert backoffs == [2.0, 4.0, 8.0]  # base 2 s, doubling (jitter disabled)


def test_gives_up_after_max_retries_with_clear_message(settings, fake_clock):
    client, session = client_for(settings, fake_clock, [make_response(503)] * 4)
    with pytest.raises(ApiError, match=r"giving up after 4 attempts; last problem: HTTP 503"):
        client.get_page([])
    assert len(session.calls) == 4  # 1 try + max_retries=3


def test_timeouts_and_connection_errors_are_retried(settings, fake_clock):
    client, _ = client_for(
        settings, fake_clock,
        [requests.ReadTimeout("read timed out"), requests.ConnectionError("reset"), make_response(200, OK_BODY)],
    )
    assert client.get_page([]).attempts == 3


def test_non_retryable_4xx_fails_immediately(settings, fake_clock):
    client, session = client_for(settings, fake_clock, [make_response(400, '{"frm": ["too large"]}')])
    with pytest.raises(ApiError, match="HTTP 400"):
        client.get_page([("frm", "20000")])
    assert len(session.calls) == 1


def test_403_error_explains_user_agent_block(settings, fake_clock):
    client, _ = client_for(settings, fake_clock, [make_response(403, "<HTML>Access Denied</HTML>")])
    with pytest.raises(ApiError, match="User-Agent"):
        client.get_page([])


def test_invalid_json_is_retried_then_fails(settings, fake_clock):
    client, _ = client_for(settings, fake_clock, [make_response(200, b'{"hits": {"tot')] * 4)
    with pytest.raises(ApiError, match="not valid JSON"):
        client.get_page([])


@pytest.mark.parametrize(
    "body, message",
    [
        (b"[]", "not an object"),
        (b'{"error": "There was an error calling OpenSearch"}', "no 'hits' object"),
        (b'{"hits": {"total": {"value": "5"}, "hits": []}}', "integer 'hits.total.value'"),
        (b'{"hits": {"total": {"value": 1}, "hits": [{"_source": {}}]}}', "complaint_id"),
        (b'{"hits": {"total": {"value": 1}, "hits": [{"_source": {"complaint_id": "1"}}]}}', "sort"),
    ],
)
def test_wrong_shape_is_rejected_without_retry(settings, fake_clock, body, message):
    client, session = client_for(settings, fake_clock, [make_response(200, body)])
    with pytest.raises(InvalidResponseError, match=message):
        client.get_page([])
    assert len(session.calls) == 1


def test_requests_are_spaced_by_min_interval(settings, fake_clock):
    client, _ = client_for(settings, fake_clock, [make_response(200, OK_BODY)] * 2)
    client.get_page([])
    fake_clock.now += 0.25  # caller does 0.25 s of work between requests
    client.get_page([])
    assert fake_clock.sleeps == [pytest.approx(0.75)]


def test_parse_retry_after_formats():
    now = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    assert parse_retry_after("120") == 120.0
    assert parse_retry_after("Tue, 01 Dec 2026 12:00:30 GMT", now=now) == 30.0
    assert parse_retry_after("garbage") is None
    assert parse_retry_after(None) is None
