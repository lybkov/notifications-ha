import asyncio
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
import json
import logging
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest

from custom_components.my_notifications.api import (
    MyAuthError,
    MyConnectionError,
    MyNotificationsClient,
    MyValidationError,
    NotificationQueue,
    RateLimiter,
    build_payload,
    normalize_api_url,
    parse_retry_after,
    validate_api_url,
    validate_notification_url,
)


def _mock_response(status: int, headers: dict[str, str] | None = None):
    resp = MagicMock()
    resp.status = status
    resp.headers = headers or {}
    cm = AsyncMock()
    cm.__aenter__.return_value = resp
    cm.__aexit__.return_value = False
    return cm


def test_validate_api_url_https_only():
    assert (
        validate_api_url("  https://my.lybkov.ru/api/v1/notifications  ")
        == "https://my.lybkov.ru/api/v1/notifications"
    )
    with pytest.raises(ValueError):
        validate_api_url("http://my.lybkov.ru/api/v1/notifications")
    with pytest.raises(ValueError):
        validate_api_url("ftp://example.com/api")
    with pytest.raises(ValueError):
        validate_api_url("https://user:pass@example.com/api")
    with pytest.raises(ValueError):
        validate_api_url("not-a-url")


def test_validate_notification_url():
    assert validate_notification_url("https://ha.local:8123/lovelace") == "https://ha.local:8123/lovelace"
    assert validate_notification_url("/lovelace/0") == "/lovelace/0"
    assert validate_notification_url("//evil.com") is None
    assert validate_notification_url("https://user@ha.local") is None
    assert validate_notification_url("/../secret") is None
    assert validate_notification_url("") is None
    assert validate_notification_url(None) is None


def test_build_payload_limits():
    payload = build_payload(
        title="T" * 300,
        message="M" * 5000,
        level="unknown_level",
        url="javascript:alert(1)",
        notification_id="I" * 300,
    )
    assert len(payload["id"]) == 255
    assert len(payload["title"]) == 255
    assert len(payload["message"]) == 4000
    assert payload["level"] == "info"
    assert payload["url"] is None

    big = build_payload(title="T", message="Ж" * 4000)
    assert len(json.dumps(big, ensure_ascii=False).encode("utf-8")) <= 65536


async def test_client_send_no_redirects_and_errors():
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.return_value = _mock_response(201)
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret_token"
    )
    payload = build_payload(title="Hi", message="Body", notification_id="id-1")
    assert await client.async_send_once(payload) == 201
    call_kwargs = session.post.call_args.kwargs
    assert session.post.call_args.args[0] == "https://my.lybkov.ru/api/v1/notifications"
    assert call_kwargs["headers"]["Authorization"] == "Bearer my_ntf_secret_token"
    assert call_kwargs["timeout"].total == 5
    assert call_kwargs["allow_redirects"] is False

    session.post.return_value = _mock_response(302, {"Location": "https://evil.example"})
    with pytest.raises(MyConnectionError):
        await client.async_send_once(payload)

    session.post.return_value = _mock_response(401)
    with pytest.raises(MyAuthError) as exc_info:
        await client.async_send_with_retry(payload)
    assert "my_ntf_secret_token" not in str(exc_info.value)

    session.post.return_value = _mock_response(422)
    with pytest.raises(MyValidationError):
        await client.async_send_with_retry(payload)


async def test_client_retries_preserve_id_and_respect_retry_after():
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.side_effect = [
        _mock_response(429, {"Retry-After": "2"}),
        _mock_response(503),
        _mock_response(200),
    ]
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret"
    )
    payload = build_payload(title="Hi", message="Body", notification_id="fixed-id-1")

    with patch("custom_components.my_notifications.api.asyncio.sleep", new_callable=AsyncMock) as sleep_mock:
        await client.async_send_with_retry(payload)

    assert session.post.call_count == 3
    for call in session.post.call_args_list:
        assert call.kwargs["json"]["id"] == "fixed-id-1"
    assert sleep_mock.call_args_list[0].args[0] == 2
    assert sleep_mock.call_args_list[1].args[0] == pytest.approx(2.0, abs=0.1)


async def test_client_network_timeout_exhausts_3_attempts():
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.side_effect = TimeoutError()
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret"
    )
    payload = build_payload(title="Hi", message="Body", notification_id="fixed-id-2")

    with patch("custom_components.my_notifications.api.asyncio.sleep", new_callable=AsyncMock):
        with pytest.raises(MyConnectionError):
            await client.async_send_with_retry(payload)

    assert session.post.call_count == 3


async def test_shared_rate_limiter_across_retries_and_test():
    limiter = RateLimiter(max_requests=2, window_seconds=60.0)
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.side_effect = [
        _mock_response(500),
        _mock_response(200),
        _mock_response(201),
    ]
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret", rate_limiter=limiter
    )
    with patch("custom_components.my_notifications.api.asyncio.sleep", new_callable=AsyncMock) as sleep_mock:
        await client.async_send_with_retry(build_payload(title="A", message="B"))
        await client.async_test_connection()

    assert session.post.call_count == 3
    assert any(call.args[0] > 1 for call in sleep_mock.call_args_list)


async def test_priority_queue_ordering_and_overflow(caplog):
    sent: list[str] = []
    client = MagicMock(spec=MyNotificationsClient)

    async def _fake_send(payload):
        sent.append(payload["id"])

    client.async_send_with_retry = AsyncMock(side_effect=_fake_send)
    queue = NotificationQueue(client, maxsize=2)

    with caplog.at_level(logging.WARNING):
        assert queue.enqueue(build_payload(title="I1", message="m", level="info", notification_id="info-1"))
        assert queue.enqueue(build_payload(title="I2", message="m", level="info", notification_id="info-2"))
        assert queue.enqueue(build_payload(title="C1", message="m", level="critical", notification_id="crit-1"))
        assert queue.enqueue(build_payload(title="C2", message="m", level="critical", notification_id="crit-2"))
        assert queue.enqueue(build_payload(title="I3", message="m", level="info", notification_id="info-3")) is False

    assert "dropped" in caplog.text.lower()
    assert queue.pending_count == 2

    queue.start()
    await asyncio.sleep(0.05)
    assert sent == ["crit-1", "crit-2"]
    await queue.async_stop()
    assert queue.enqueue(build_payload(title="C", message="D")) is False


def test_parse_retry_after_seconds_and_http_date():
    assert parse_retry_after("300") == 300.0
    assert parse_retry_after("0") == 0.0
    future = datetime.now(UTC) + timedelta(seconds=180)
    http_date = format_datetime(future, usegmt=True)
    parsed = parse_retry_after(http_date)
    assert 175.0 <= parsed <= 185.0
    assert normalize_api_url("HTTPS://My.Lybkov.RU/api/v1/notifications/") == "https://my.lybkov.ru/api/v1/notifications"


async def test_queue_pause_resume_and_cancel_inflight_retry():
    delivered: list[str] = []
    started = asyncio.Event()
    client = MagicMock(spec=MyNotificationsClient)

    async def _slow_retry(payload):
        started.set()
        await asyncio.sleep(10)
        delivered.append(payload["id"])

    client.async_send_with_retry = AsyncMock(side_effect=_slow_retry)
    queue = NotificationQueue(client)
    queue.set_paused(True)
    queue.start()
    queue.enqueue(build_payload(title="A", message="B", notification_id="p-1"))
    await asyncio.sleep(0.03)
    assert not started.is_set()
    assert queue.pending_count == 1

    queue.set_paused(False)
    await asyncio.wait_for(started.wait(), timeout=1.0)
    assert queue.in_flight is True

    await queue.async_stop()
    assert queue.in_flight is False
    assert queue.pending_count == 1
    assert delivered == []


async def test_inflight_capacity_and_no_loss_on_cancel():
    started = asyncio.Event()
    client = MagicMock(spec=MyNotificationsClient)

    async def _slow_retry(payload):
        started.set()
        await asyncio.sleep(10)

    client.async_send_with_retry = AsyncMock(side_effect=_slow_retry)
    queue = NotificationQueue(client, maxsize=2)
    queue.start()

    assert queue.enqueue(build_payload(title="Active", message="m", level="info", notification_id="active-1"))
    await asyncio.wait_for(started.wait(), timeout=1.0)
    assert queue.in_flight is True

    assert queue.enqueue(build_payload(title="Queued", message="m", level="info", notification_id="q-1"))
    assert queue.enqueue(build_payload(title="Overflow", message="m", level="info", notification_id="q-2")) is False

    await queue.async_stop()
    assert queue.pending_count == 2
    ids = {item.payload["id"] for item in queue._heap}
    assert ids == {"active-1", "q-1"}


async def test_attempts_preserved_across_stop_and_resume():
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.side_effect = [
        _mock_response(503),
        _mock_response(503),
        _mock_response(200),
    ]
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret"
    )
    queue = NotificationQueue(client, maxsize=5)
    sleep_started = asyncio.Event()
    real_sleep = asyncio.sleep

    async def _fake_sleep(sec):
        if session.post.call_count == 2:
            sleep_started.set()
            await real_sleep(10)

    with patch("custom_components.my_notifications.api.asyncio.sleep", side_effect=_fake_sleep):
        queue.start()
        queue.enqueue(build_payload(title="T", message="M", notification_id="keep-id"))
        await asyncio.wait_for(sleep_started.wait(), timeout=1.0)
        await queue.async_stop()

        assert queue.pending_count == 1
        assert queue._heap[0].attempts == 2
        assert queue._heap[0].payload["id"] == "keep-id"

    with patch("custom_components.my_notifications.api.asyncio.sleep", new_callable=AsyncMock):
        queue.start()
        await real_sleep(0.05)
        await queue.async_stop()

    assert session.post.call_count == 3
    assert queue.pending_count == 0


async def test_retry_after_respected_after_last_attempt_exhausted():
    limiter = RateLimiter()
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.side_effect = [
        _mock_response(429, {"Retry-After": "1"}),
        _mock_response(429, {"Retry-After": "1"}),
        _mock_response(429, {"Retry-After": "5"}),
        _mock_response(201),
    ]
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret", rate_limiter=limiter
    )
    sleep_calls: list[float] = []

    async def _record_sleep(sec):
        sleep_calls.append(sec)
        limiter._blocked_until = 0.0

    with patch("custom_components.my_notifications.api.asyncio.sleep", side_effect=_record_sleep):
        with pytest.raises(Exception):
            await client.async_send_with_retry(build_payload(title="1", message="m"))
        assert limiter.blocked_until > 0
        await client.async_test_connection()

    assert any(4.5 <= s <= 5.5 for s in sleep_calls)
    assert session.post.call_count == 4


def test_normalize_api_url_port_443_and_path_case():
    assert (
        normalize_api_url("https://My.Lybkov.RU:443/api/v1/Notifications/?a=B")
        == "https://my.lybkov.ru/api/v1/Notifications?a=B"
    )
    assert (
        normalize_api_url("https://my.lybkov.ru/api/v1/Notifications?a=B")
        == "https://my.lybkov.ru/api/v1/Notifications?a=B"
    )
    assert normalize_api_url("https://my.lybkov.ru/api/v1/notifications") != normalize_api_url(
        "https://my.lybkov.ru/api/v1/Notifications"
    )
    assert (
        normalize_api_url("https://my.lybkov.ru:8443/api/v1/notifications")
        == "https://my.lybkov.ru:8443/api/v1/notifications"
    )


async def test_cancelled_limiter_wait_does_not_consume_attempt():
    limiter = RateLimiter()
    limiter.block_for(30.0)
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post.return_value = _mock_response(200)
    client = MyNotificationsClient(
        session, "https://my.lybkov.ru/api/v1/notifications", "my_ntf_secret", rate_limiter=limiter
    )
    queue = NotificationQueue(client, maxsize=5)
    waiting = asyncio.Event()
    real_sleep = asyncio.sleep

    async def _fake_sleep(sec):
        waiting.set()
        await real_sleep(10)

    with patch("custom_components.my_notifications.api.asyncio.sleep", side_effect=_fake_sleep):
        queue.start()
        queue.enqueue(build_payload(title="T", message="M", notification_id="no-attempt-1"))
        await asyncio.wait_for(waiting.wait(), timeout=1.0)
        await queue.async_stop()

    assert session.post.call_count == 0
    assert queue.pending_count == 1
    assert queue._heap[0].attempts == 0



