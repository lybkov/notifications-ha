import asyncio
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import heapq
import logging
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import aiohttp

from .const import (
    LEVEL_CRITICAL,
    LEVEL_ERROR,
    LEVEL_INFO,
    LEVEL_SUCCESS,
    LEVEL_WARNING,
    MAX_ATTEMPTS,
    MAX_ID_LENGTH,
    MAX_MESSAGE_LENGTH,
    MAX_PAYLOAD_BYTES,
    MAX_TITLE_LENGTH,
    MAX_URL_LENGTH,
    QUEUE_MAX_SIZE,
    RATE_LIMIT_PER_MINUTE,
    RATE_LIMIT_WINDOW_SECONDS,
    REQUEST_TIMEOUT,
    VALID_LEVELS,
)

_LOGGER = logging.getLogger(__name__)
_ACTIVE_QUEUE_ITEM: ContextVar["_QueueItem | None"] = ContextVar("_ACTIVE_QUEUE_ITEM", default=None)

_LEVEL_PRIORITY: dict[str, int] = {
    LEVEL_CRITICAL: 4,
    LEVEL_ERROR: 3,
    LEVEL_WARNING: 2,
    LEVEL_SUCCESS: 1,
    LEVEL_INFO: 0,
}


class MyApiError(Exception):
    pass


class MyAuthError(MyApiError):
    pass


class MyValidationError(MyApiError):
    pass


class MyRateLimitError(MyApiError):
    def __init__(self, message: str, retry_after: float = 60.0) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class MyConnectionError(MyApiError):
    pass


def validate_api_url(url: str) -> str:
    cleaned = url.strip()
    if not cleaned or len(cleaned) > MAX_URL_LENGTH:
        raise ValueError("Invalid API URL")
    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in cleaned):
        raise ValueError("Invalid API URL")
    parsed = urlsplit(cleaned)
    if parsed.scheme.lower() != "https" or not parsed.netloc or not parsed.hostname:
        raise ValueError("HTTPS URL required")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ValueError("Invalid API URL")
    port = parsed.port
    if port is not None and not (1 <= port <= 65535):
        raise ValueError("Invalid API URL")
    return cleaned


def normalize_api_url(url: str) -> str:
    cleaned = validate_api_url(url)
    parsed = urlsplit(cleaned)
    host = (parsed.hostname or "").lower()
    if ":" in host:
        host = f"[{host}]"
    port = parsed.port
    netloc = host if port in (None, 443) else f"{host}:{port}"
    path = parsed.path.rstrip("/")
    base = f"{parsed.scheme.lower()}://{netloc}{path}"
    if parsed.query:
        return f"{base}?{parsed.query}"
    return base


def validate_notification_url(url: str | None) -> str | None:
    if url is None:
        return None
    cleaned = url.strip()
    if not cleaned or len(cleaned) > MAX_URL_LENGTH:
        return None
    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in cleaned):
        return None
    if cleaned.startswith(("//", "/\\", "\\")):
        return None
    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return None
    if parsed.scheme:
        if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
            return None
        if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
            return None
        try:
            port = parsed.port
        except ValueError:
            return None
        if port is not None and not (1 <= port <= 65535):
            return None
        return cleaned
    if parsed.netloc or not cleaned.startswith("/") or "\\" in cleaned:
        return None
    if ".." in parsed.path.split("/"):
        return None
    return cleaned


def _truncate_text(value: str, max_len: int) -> str:
    cleaned = value.strip()
    if len(cleaned) <= max_len:
        return cleaned
    return f"{cleaned[: max_len - 1]}…"


def build_payload(
    *,
    title: str,
    message: str,
    level: str = LEVEL_INFO,
    url: str | None = None,
    notification_id: str | None = None,
) -> dict[str, Any]:
    norm_id = (notification_id or "").strip()
    if not norm_id:
        norm_id = f"ha-{uuid4().hex}"
    norm_id = norm_id[:MAX_ID_LENGTH]

    norm_title = _truncate_text(title, MAX_TITLE_LENGTH) or "Home Assistant"
    norm_message = _truncate_text(message, MAX_MESSAGE_LENGTH) or norm_title
    norm_level = level if level in VALID_LEVELS else LEVEL_INFO
    norm_url = validate_notification_url(url)

    payload: dict[str, Any] = {
        "id": norm_id,
        "title": norm_title,
        "message": norm_message,
        "level": norm_level,
        "url": norm_url,
    }

    encoded = aiohttp.payload.JsonPayload(payload)._value
    while len(encoded) > MAX_PAYLOAD_BYTES and len(payload["message"]) > 1:
        excess = len(encoded) - MAX_PAYLOAD_BYTES
        cut = max(1, excess // 4 + 16)
        payload["message"] = _truncate_text(payload["message"][:-cut], MAX_MESSAGE_LENGTH)
        encoded = aiohttp.payload.JsonPayload(payload)._value

    return payload


def parse_retry_after(header_value: str | None) -> float:
    if not header_value:
        return 60.0
    raw = header_value.strip()
    try:
        return max(0.0, float(int(raw)))
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return 60.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return max(0.0, (dt - datetime.now(UTC)).total_seconds())


class RateLimiter:
    def __init__(
        self,
        max_requests: int = RATE_LIMIT_PER_MINUTE,
        window_seconds: float = RATE_LIMIT_WINDOW_SECONDS,
    ) -> None:
        self._max_requests = max_requests
        self._window_seconds = window_seconds
        self._timestamps: deque[float] = deque()
        self._blocked_until: float = 0.0
        self._lock = asyncio.Lock()

    @property
    def blocked_until(self) -> float:
        return self._blocked_until

    def block_for(self, seconds: float) -> None:
        if seconds > 0:
            target = time.monotonic() + seconds
            if target > self._blocked_until:
                self._blocked_until = target

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        async with self._lock:
            now = time.monotonic()
            if self._blocked_until > now:
                await asyncio.sleep(self._blocked_until - now)
                now = time.monotonic()
            while self._timestamps and now - self._timestamps[0] >= self._window_seconds:
                self._timestamps.popleft()
            if len(self._timestamps) >= self._max_requests:
                wait_for = self._window_seconds - (now - self._timestamps[0])
                if wait_for > 0:
                    await asyncio.sleep(wait_for)
                    now = time.monotonic()
                while self._timestamps and now - self._timestamps[0] >= self._window_seconds:
                    self._timestamps.popleft()
                if len(self._timestamps) >= self._max_requests:
                    self._timestamps.popleft()
            self._timestamps.append(time.monotonic())
            yield

    async def acquire(self) -> None:
        async with self.slot():
            return


class MyNotificationsClient:
    def __init__(
        self,
        session: aiohttp.ClientSession,
        api_url: str,
        api_token: str,
        rate_limiter: RateLimiter | None = None,
    ) -> None:
        self._session = session
        self._api_url = validate_api_url(api_url)
        self._api_token = api_token.strip()
        self._rate_limiter = rate_limiter or RateLimiter()

    @property
    def rate_limiter(self) -> RateLimiter:
        return self._rate_limiter

    async def async_send_once(self, payload: dict[str, Any]) -> int:
        headers = {
            "Authorization": f"Bearer {self._api_token}",
            "Content-Type": "application/json",
        }
        timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)
        async with self._rate_limiter.slot():
            if (entry := _ACTIVE_QUEUE_ITEM.get()) is not None:
                entry.attempts += 1
            try:
                async with self._session.post(
                    self._api_url,
                    json=payload,
                    headers=headers,
                    timeout=timeout,
                    allow_redirects=False,
                ) as response:
                    status = response.status
                    if status in (200, 201):
                        return status
                    if status in (301, 302, 303, 307, 308):
                        raise MyConnectionError(f"Redirects are not allowed (HTTP {status})")
                    if status in (401, 403):
                        raise MyAuthError(f"Authentication failed with status {status}")
                    if status in (400, 413, 422):
                        raise MyValidationError(f"Validation failed with status {status}")
                    if status == 429:
                        retry_after = parse_retry_after(response.headers.get("Retry-After"))
                        self._rate_limiter.block_for(retry_after)
                        raise MyRateLimitError("Rate limit exceeded", retry_after=retry_after)
                    raise MyConnectionError(f"Unexpected HTTP status {status}")
            except (TimeoutError, aiohttp.ClientError) as err:
                raise MyConnectionError(f"Request failed: {type(err).__name__}") from err

    async def async_send_with_retry(
        self,
        payload: dict[str, Any],
    ) -> None:
        entry = _ACTIVE_QUEUE_ITEM.get()
        start_attempt = entry.attempts if entry is not None else 0
        for attempt in range(start_attempt + 1, MAX_ATTEMPTS + 1):
            try:
                await self.async_send_once(payload)
                return
            except (MyAuthError, MyValidationError):
                raise
            except MyRateLimitError as err:
                if attempt >= MAX_ATTEMPTS:
                    raise
                await asyncio.sleep(err.retry_after)
            except MyConnectionError:
                if attempt >= MAX_ATTEMPTS:
                    raise
                await asyncio.sleep(attempt)

    async def async_test_connection(
        self,
        *,
        title: str = "Home Assistant",
        message: str = "My Notifications connected",
        level: str = LEVEL_INFO,
        url: str | None = None,
    ) -> int:
        payload = build_payload(
            title=title,
            message=message,
            level=level,
            url=url,
            notification_id=f"ha-test-{uuid4().hex[:12]}",
        )
        return await self.async_send_once(payload)


@dataclass
class _QueueItem:
    prio: int
    seq: int
    payload: dict[str, Any]
    attempts: int = 0

    def __lt__(self, other: "_QueueItem") -> bool:
        return (self.prio, self.seq) < (other.prio, other.seq)


class NotificationQueue:
    def __init__(
        self,
        client: MyNotificationsClient,
        maxsize: int = QUEUE_MAX_SIZE,
    ) -> None:
        self._client = client
        self._maxsize = maxsize
        self._heap: list[_QueueItem] = []
        self._seq = 0
        self._wakeup = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._stopped = False
        self._paused = False
        self._in_flight_item: _QueueItem | None = None

    @property
    def pending_count(self) -> int:
        return len(self._heap)

    @property
    def in_flight(self) -> bool:
        return self._in_flight_item is not None

    @property
    def has_pending_or_inflight(self) -> bool:
        return bool(self._heap) or self._in_flight_item is not None

    def set_client(self, client: MyNotificationsClient) -> None:
        self._client = client

    def set_paused(self, paused: bool) -> None:
        self._paused = paused
        if not paused and self._heap:
            self._wakeup.set()

    def clear(self) -> int:
        count = len(self._heap)
        self._heap.clear()
        return count

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stopped = False
            self._task = asyncio.create_task(self._worker())
            if self._heap and not self._paused:
                self._wakeup.set()

    async def async_stop(self) -> None:
        self._stopped = True
        self._wakeup.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def enqueue(self, payload: dict[str, Any]) -> bool:
        if self._stopped:
            return False
        prio = -_LEVEL_PRIORITY.get(str(payload.get("level", LEVEL_INFO)), 0)
        occupied = len(self._heap) + (1 if self._in_flight_item is not None else 0)
        if occupied >= self._maxsize:
            if not self._heap:
                _LOGGER.warning(
                    "Notification queue full; dropped notification %s",
                    payload.get("id"),
                )
                return False
            worst = max(self._heap, key=lambda item: (item.prio, -item.seq))
            if prio < worst.prio:
                self._heap.remove(worst)
                heapq.heapify(self._heap)
                _LOGGER.warning(
                    "Notification queue full; dropped %s to prioritize %s",
                    worst.payload.get("id"),
                    payload.get("id"),
                )
            else:
                _LOGGER.warning(
                    "Notification queue full; dropped notification %s",
                    payload.get("id"),
                )
                return False

        self._seq += 1
        heapq.heappush(self._heap, _QueueItem(prio=prio, seq=self._seq, payload=payload))
        if not self._paused:
            self._wakeup.set()
        return True

    async def _worker(self) -> None:
        while not self._stopped:
            if self._paused or not self._heap:
                self._wakeup.clear()
                if not self._paused and self._heap:
                    continue
                await self._wakeup.wait()
                continue

            item = heapq.heappop(self._heap)
            if item.attempts >= MAX_ATTEMPTS:
                continue
            self._in_flight_item = item
            token = _ACTIVE_QUEUE_ITEM.set(item)
            try:
                await self._client.async_send_with_retry(item.payload)
            except asyncio.CancelledError:
                if item.attempts < MAX_ATTEMPTS:
                    heapq.heappush(self._heap, item)
                raise
            except MyAuthError as err:
                _LOGGER.error("My Notifications authentication error: %s", err)
            except MyValidationError as err:
                _LOGGER.error("My Notifications validation error for %s: %s", item.payload.get("id"), err)
            except MyApiError as err:
                _LOGGER.warning("Failed to deliver notification %s: %s", item.payload.get("id"), err)
            except Exception:
                _LOGGER.exception("Unexpected error delivering notification %s", item.payload.get("id"))
            finally:
                _ACTIVE_QUEUE_ITEM.reset(token)
                self._in_flight_item = None
