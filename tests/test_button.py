import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from homeassistant.components.button import DOMAIN as BUTTON_DOMAIN, SERVICE_PRESS
from homeassistant.const import ATTR_ENTITY_ID
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.my_notifications.api import build_payload
from custom_components.my_notifications.const import (
    CONF_API_TOKEN,
    CONF_API_URL,
    CONF_BATTERY_THRESHOLD,
    CONF_ENABLED,
    CONF_ENABLED_TYPES,
    CONF_TRACKED_DEVICES,
    CONF_TRACKED_ENTITIES,
    CONF_UNAVAILABLE_DELAY,
    DOMAIN,
)


def _mock_response(status: int, headers: dict[str, str] | None = None):
    resp = MagicMock()
    resp.status = status
    resp.headers = headers or {}
    cm = AsyncMock()
    cm.__aenter__.return_value = resp
    cm.__aexit__.return_value = False
    return cm


async def test_test_button_press_when_disabled_and_payload_format(hass: HomeAssistant):
    hass.config.language = "ru"
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="https://my.lybkov.ru/api/v1/notifications",
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_secret_token",
        },
        options={
            CONF_ENABLED: False,
            CONF_ENABLED_TYPES: [],
            CONF_TRACKED_DEVICES: [],
            CONF_TRACKED_ENTITIES: [],
            CONF_BATTERY_THRESHOLD: 20,
            CONF_UNAVAILABLE_DELAY: 5,
        },
    )
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    ent_reg = er.async_get(hass)
    button_entity = next(
        e.entity_id
        for e in ent_reg.entities.values()
        if e.config_entry_id == entry.entry_id and e.domain == BUTTON_DOMAIN
    )

    queue = hass.data[DOMAIN][entry.entry_id]["queue"]
    queue.enqueue(build_payload(title="Paused", message="Body", notification_id="paused-1"))

    session = MagicMock()
    session.post.return_value = _mock_response(201)

    with (
        patch(
            "custom_components.my_notifications.button.async_get_clientsession",
            return_value=session,
        ),
        patch(
            "custom_components.my_notifications.button.persistent_notification.async_create"
        ) as mock_pn,
    ):
        await hass.services.async_call(
            BUTTON_DOMAIN,
            SERVICE_PRESS,
            {ATTR_ENTITY_ID: button_entity},
            blocking=True,
        )

    assert session.post.call_count == 1
    sent_payload = session.post.call_args.kwargs["json"]
    assert sent_payload["id"].startswith("ha-test-")
    assert sent_payload["title"] == "Home Assistant"
    assert sent_payload["message"] == "Тестовое уведомление. Интеграция с My работает."
    assert sent_payload["level"] == "success"
    assert sent_payload["url"] is None
    assert queue.pending_count == 1
    mock_pn.assert_called_once()

    await hass.config_entries.async_remove(entry.entry_id)


async def test_test_button_rapid_press_guard_and_errors(hass: HomeAssistant):
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="https://my.lybkov.ru/api/v1/notifications",
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_super_secret",
        },
        options={
            CONF_ENABLED: True,
            CONF_ENABLED_TYPES: [],
            CONF_TRACKED_DEVICES: [],
            CONF_TRACKED_ENTITIES: [],
            CONF_BATTERY_THRESHOLD: 20,
            CONF_UNAVAILABLE_DELAY: 5,
        },
    )
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    ent_reg = er.async_get(hass)
    button_entity = next(
        e.entity_id
        for e in ent_reg.entities.values()
        if e.config_entry_id == entry.entry_id and e.domain == BUTTON_DOMAIN
    )

    entered = asyncio.Event()
    release = asyncio.Event()

    async def _slow_post(*args, **kwargs):
        entered.set()
        await release.wait()
        return _mock_response(201).__aenter__.return_value

    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=_slow_post)
    cm.__aexit__ = AsyncMock(return_value=False)
    session = MagicMock()
    session.post.return_value = cm

    with patch(
        "custom_components.my_notifications.button.async_get_clientsession",
        return_value=session,
    ):
        t1 = hass.async_create_task(
            hass.services.async_call(
                BUTTON_DOMAIN, SERVICE_PRESS, {ATTR_ENTITY_ID: button_entity}, blocking=True
            )
        )
        await asyncio.wait_for(entered.wait(), timeout=1.0)
        await hass.services.async_call(
            BUTTON_DOMAIN, SERVICE_PRESS, {ATTR_ENTITY_ID: button_entity}, blocking=True
        )
        release.set()
        await t1

    assert session.post.call_count == 1

    session.post.return_value = _mock_response(401)
    with patch(
        "custom_components.my_notifications.button.async_get_clientsession",
        return_value=session,
    ):
        with pytest.raises(HomeAssistantError) as exc_info:
            await hass.services.async_call(
                BUTTON_DOMAIN, SERVICE_PRESS, {ATTR_ENTITY_ID: button_entity}, blocking=True
            )
    assert "my_ntf_super_secret" not in str(exc_info.value)

    await hass.config_entries.async_remove(entry.entry_id)


async def test_retry_after_persists_across_reload_for_button(hass: HomeAssistant):
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="https://my.lybkov.ru/api/v1/notifications",
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_secret",
        },
        options={
            CONF_ENABLED: True,
            CONF_ENABLED_TYPES: [],
            CONF_TRACKED_DEVICES: [],
            CONF_TRACKED_ENTITIES: [],
            CONF_BATTERY_THRESHOLD: 20,
            CONF_UNAVAILABLE_DELAY: 5,
        },
    )
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    rate_limiter = hass.data[DOMAIN][entry.entry_id]["rate_limiter"]
    rate_limiter.block_for(12.0)

    await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()

    assert hass.data[DOMAIN][entry.entry_id]["rate_limiter"] is rate_limiter
    assert rate_limiter.blocked_until > 0

    ent_reg = er.async_get(hass)
    button_entity = next(
        e.entity_id
        for e in ent_reg.entities.values()
        if e.config_entry_id == entry.entry_id and e.domain == BUTTON_DOMAIN
    )
    session = MagicMock()
    session.post.return_value = _mock_response(201)

    with (
        patch("custom_components.my_notifications.button.async_get_clientsession", return_value=session),
        patch("custom_components.my_notifications.api.asyncio.sleep", new_callable=AsyncMock) as sleep_mock,
    ):
        await hass.services.async_call(
            BUTTON_DOMAIN, SERVICE_PRESS, {ATTR_ENTITY_ID: button_entity}, blocking=True
        )

    assert any(10.0 <= call.args[0] <= 12.5 for call in sleep_mock.call_args_list)
    await hass.config_entries.async_remove(entry.entry_id)


async def test_concurrent_queue_and_button_respect_retry_after(hass: HomeAssistant):
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="https://my.lybkov.ru/api/v1/notifications",
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_secret",
        },
        options={
            CONF_ENABLED: True,
            CONF_ENABLED_TYPES: [],
            CONF_TRACKED_DEVICES: [],
            CONF_TRACKED_ENTITIES: [],
            CONF_BATTERY_THRESHOLD: 20,
            CONF_UNAVAILABLE_DELAY: 5,
        },
    )
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    ent_reg = er.async_get(hass)
    button_entity = next(
        e.entity_id
        for e in ent_reg.entities.values()
        if e.config_entry_id == entry.entry_id and e.domain == BUTTON_DOMAIN
    )

    entered_post = asyncio.Event()
    release_post = asyncio.Event()
    real_sleep = asyncio.sleep

    async def _post_side_effect(*args, **kwargs):
        if not entered_post.is_set():
            entered_post.set()
            await release_post.wait()
            return _mock_response(429, {"Retry-After": "5"}).__aenter__.return_value
        return _mock_response(201).__aenter__.return_value

    cm = MagicMock()
    cm.__aenter__ = AsyncMock(side_effect=_post_side_effect)
    cm.__aexit__ = AsyncMock(return_value=False)
    session = MagicMock()
    session.post.return_value = cm

    queue = hass.data[DOMAIN][entry.entry_id]["queue"]
    queue._client._session = session
    sleep_calls: list[float] = []
    rate_limiter = hass.data[DOMAIN][entry.entry_id]["rate_limiter"]

    async def _record_sleep(sec):
        sleep_calls.append(sec)
        rate_limiter._blocked_until = 0.0
        await real_sleep(0)

    with (
        patch("custom_components.my_notifications.button.async_get_clientsession", return_value=session),
        patch("custom_components.my_notifications.api.asyncio.sleep", side_effect=_record_sleep),
    ):
        queue.enqueue(build_payload(title="Q", message="M", notification_id="q-race-1"))
        await asyncio.wait_for(entered_post.wait(), timeout=1.0)
        btn_task = hass.async_create_task(
            hass.services.async_call(
                BUTTON_DOMAIN, SERVICE_PRESS, {ATTR_ENTITY_ID: button_entity}, blocking=True
            )
        )
        await real_sleep(0.02)
        assert session.post.call_count == 1
        release_post.set()
        await btn_task

    assert any(4.5 <= s <= 5.5 for s in sleep_calls)
    await hass.config_entries.async_remove(entry.entry_id)


