import asyncio
from datetime import timedelta
import logging
from unittest.mock import patch

from homeassistant.const import EVENT_HOMEASSISTANT_STARTED, STATE_OFF, STATE_ON, STATE_UNAVAILABLE
from homeassistant.core import CoreState, HomeAssistant
from homeassistant.helpers import device_registry as dr, entity_registry as er
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import MockConfigEntry, async_fire_time_changed

from custom_components.my_notifications.const import (
    ALL_NOTIFICATION_TYPES,
    CONF_API_TOKEN,
    CONF_API_URL,
    CONF_BATTERY_THRESHOLD,
    CONF_ENABLED,
    CONF_ENABLED_TYPES,
    CONF_TRACKED_DEVICES,
    CONF_TRACKED_ENTITIES,
    CONF_UNAVAILABLE_DELAY,
    DOMAIN,
    SERVICE_SEND_NOTIFICATION,
    TYPE_AUTOMATION_ERROR,
    TYPE_DEVICE_AVAILABLE,
    TYPE_DEVICE_UNAVAILABLE,
    TYPE_HA_STARTED,
    TYPE_LOW_BATTERY,
    TYPE_WATER_LEAK,
)


async def _setup_integration(
    hass: HomeAssistant,
    *,
    enabled: bool = True,
    enabled_types: list[str] | None = None,
    tracked_devices: list[str] | None = None,
    tracked_entities: list[str] | None = None,
    battery_threshold: int = 20,
    unavailable_delay: int = 5,
):
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_secret",
        },
        options={
            CONF_ENABLED: enabled,
            CONF_ENABLED_TYPES: enabled_types if enabled_types is not None else [],
            CONF_TRACKED_DEVICES: tracked_devices if tracked_devices is not None else [],
            CONF_TRACKED_ENTITIES: tracked_entities if tracked_entities is not None else [],
            CONF_BATTERY_THRESHOLD: battery_threshold,
            CONF_UNAVAILABLE_DELAY: unavailable_delay,
        },
    )
    entry.add_to_hass(hass)
    sent: list[dict] = []

    async def _fake_send(self, payload):
        sent.append(payload)

    patcher = patch(
        "custom_components.my_notifications.api.MyNotificationsClient.async_send_with_retry",
        new=_fake_send,
    )
    patcher.start()
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    return entry, sent, patcher


async def test_no_initial_load_notifications_and_all_types_disabled_by_default(hass: HomeAssistant):
    hass.states.async_set("binary_sensor.leak_1", STATE_ON, {"device_class": "moisture"})
    entry, sent, patcher = await _setup_integration(hass, enabled=True, enabled_types=[])
    try:
        hass.states.async_set("binary_sensor.leak_2", STATE_ON, {"device_class": "moisture"})
        await hass.async_block_till_done()
        await asyncio.sleep(0.02)
        assert sent == []
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_critical_sensors_update_alarm_backup_and_unchanged_dedup(hass: HomeAssistant):
    hass.states.async_set("binary_sensor.bath_leak", STATE_OFF, {"device_class": "moisture", "friendly_name": "Вода в ванной"})
    hass.states.async_set("binary_sensor.hall_smoke", STATE_OFF, {"device_class": "smoke", "friendly_name": "Дым в коридоре"})
    hass.states.async_set("binary_sensor.kitchen_gas", STATE_OFF, {"device_class": "gas", "friendly_name": "Газ на кухне"})
    hass.states.async_set("alarm_control_panel.home", "armed_away", {"friendly_name": "Охрана дома"})
    hass.states.async_set("update.core", STATE_OFF, {"friendly_name": "HA Core", "latest_version": "2026.3.0"})
    hass.states.async_set("event.backup_automatic_backup_event", "2026-12-06T00:00:00+00:00", {"event_type": "in_progress"})

    entry, sent, patcher = await _setup_integration(
        hass,
        enabled=True,
        enabled_types=list(ALL_NOTIFICATION_TYPES),
    )
    try:
        hass.states.async_set("binary_sensor.bath_leak", STATE_ON, {"device_class": "moisture", "friendly_name": "Вода в ванной"})
        hass.states.async_set("binary_sensor.bath_leak", STATE_ON, {"device_class": "moisture", "friendly_name": "Вода в ванной", "extra": 1}, force_update=True)
        hass.states.async_set("binary_sensor.hall_smoke", STATE_ON, {"device_class": "smoke", "friendly_name": "Дым в коридоре"})
        hass.states.async_set("binary_sensor.kitchen_gas", STATE_ON, {"device_class": "gas", "friendly_name": "Газ на кухне"})
        hass.states.async_set("alarm_control_panel.home", "triggered", {"friendly_name": "Охрана дома"})
        hass.states.async_set("update.core", STATE_ON, {"friendly_name": "HA Core", "latest_version": "2026.3.0"})
        hass.states.async_set("event.backup_automatic_backup_event", "2026-12-06T01:00:00+00:00", {"event_type": "completed"})
        hass.states.async_set("event.backup_automatic_backup_event", "2026-12-06T02:00:00+00:00", {"event_type": "failed", "failed_reason": "disk full"})

        await hass.async_block_till_done()
        await asyncio.sleep(0.05)

        levels = [p["level"] for p in sent]
        assert levels == ["critical", "critical", "critical", "critical", "error", "success", "info"]
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_multi_entity_device_unavailable_deduplication(hass: HomeAssistant):
    dev_reg = dr.async_get(hass)
    ent_reg = er.async_get(hass)
    cfg = MockConfigEntry(domain="test")
    cfg.add_to_hass(hass)
    dev = dev_reg.async_get_or_create(
        config_entry_id=cfg.entry_id,
        identifiers={("test", "multi1")},
        name="Кухня датчик",
    )
    e1 = ent_reg.async_get_or_create("sensor", "test", "temp", config_entry=cfg, device_id=dev.id)
    e2 = ent_reg.async_get_or_create("sensor", "test", "hum", config_entry=cfg, device_id=dev.id)
    hass.states.async_set(e1.entity_id, "22")
    hass.states.async_set(e2.entity_id, "45")

    entry, sent, patcher = await _setup_integration(
        hass,
        enabled=True,
        enabled_types=[TYPE_DEVICE_UNAVAILABLE, TYPE_DEVICE_AVAILABLE],
        unavailable_delay=5,
    )
    try:
        hass.states.async_set(e1.entity_id, STATE_UNAVAILABLE)
        hass.states.async_set(e2.entity_id, STATE_UNAVAILABLE)
        await hass.async_block_till_done()

        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=6))
        await hass.async_block_till_done()
        await asyncio.sleep(0.03)
        assert len(sent) == 1
        assert sent[0]["level"] == "warning"
        assert "Кухня датчик" in sent[0]["message"]

        hass.states.async_set(e1.entity_id, "23")
        await hass.async_block_till_done()
        await asyncio.sleep(0.03)
        assert len(sent) == 1

        hass.states.async_set(e2.entity_id, "46")
        await hass.async_block_till_done()
        await asyncio.sleep(0.03)
        assert len(sent) == 2
        assert sent[1]["level"] == "success"
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_battery_dedup(hass: HomeAssistant):
    hass.states.async_set("sensor.door_battery", "25", {"device_class": "battery", "friendly_name": "Датчик двери"})
    entry, sent, patcher = await _setup_integration(
        hass,
        enabled=True,
        enabled_types=[TYPE_LOW_BATTERY],
        battery_threshold=20,
    )
    try:
        hass.states.async_set("sensor.door_battery", "20", {"device_class": "battery", "friendly_name": "Датчик двери"})
        hass.states.async_set("sensor.door_battery", "18", {"device_class": "battery", "friendly_name": "Датчик двери"})
        await hass.async_block_till_done()
        await asyncio.sleep(0.03)
        assert len(sent) == 1

        hass.states.async_set("sensor.door_battery", "50", {"device_class": "battery", "friendly_name": "Датчик двери"})
        hass.states.async_set("sensor.door_battery", "15", {"device_class": "battery", "friendly_name": "Датчик двери"})
        await hass.async_block_till_done()
        await asyncio.sleep(0.03)
        assert len(sent) == 2
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_automation_error_filtering_and_sanitization(hass: HomeAssistant):
    hass.set_state(CoreState.starting)
    hass.states.async_set("automation.morning_light", STATE_ON, {"friendly_name": "Утренний свет"})
    hass.states.async_set("automation.ignored", STATE_ON, {"friendly_name": "Другая"})
    entry, sent, patcher = await _setup_integration(
        hass,
        enabled=True,
        enabled_types=[TYPE_HA_STARTED, TYPE_AUTOMATION_ERROR],
        tracked_entities=["automation.morning_light"],
    )
    try:
        hass.bus.async_fire(EVENT_HOMEASSISTANT_STARTED)
        auto_logger = logging.getLogger("homeassistant.components.automation")
        auto_logger.error("Error while executing automation automation.ignored: secret_token=abc")
        auto_logger.error("Error while executing automation automation.morning_light: secret_token=xyz")
        await hass.async_block_till_done()
        await asyncio.sleep(0.05)

        assert len(sent) == 2
        assert {p["level"] for p in sent} == {"info", "error"}
        err_msg = next(p["message"] for p in sent if p["level"] == "error")
        assert "Утренний свет" in err_msg
        assert "secret_token" not in err_msg
        assert "xyz" not in err_msg
    finally:
        hass.set_state(CoreState.running)
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_queue_preserved_on_settings_reload(hass: HomeAssistant):
    entry, sent, patcher = await _setup_integration(
        hass, enabled=True, enabled_types=[TYPE_WATER_LEAK]
    )
    try:
        queue = hass.data[DOMAIN][entry.entry_id]["queue"]
        hass.config_entries.async_update_entry(
            entry,
            options={**entry.options, CONF_BATTERY_THRESHOLD: 10},
        )
        await hass.async_block_till_done()
        assert hass.data[DOMAIN][entry.entry_id]["queue"] is queue
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_service_send_notification_and_global_switch(hass: HomeAssistant):
    entry, sent, patcher = await _setup_integration(
        hass, enabled=True, enabled_types=[]
    )
    try:
        await hass.services.async_call(
            DOMAIN,
            SERVICE_SEND_NOTIFICATION,
            {
                "title": "Уборка завершена",
                "message": "Робот-пылесос завершил уборку",
                "level": "success",
            },
            blocking=True,
        )
        await asyncio.sleep(0.03)
        assert len(sent) == 1
        assert sent[0]["title"] == "Уборка завершена"
        assert sent[0]["level"] == "success"
        assert sent[0]["id"].startswith("ha-")

        hass.config_entries.async_update_entry(
            entry, options={**entry.options, CONF_ENABLED: False}
        )
        await hass.async_block_till_done()
        await hass.services.async_call(
            DOMAIN,
            SERVICE_SEND_NOTIFICATION,
            {"title": "Ignored", "message": "Should not send", "level": "info"},
            blocking=True,
        )
        await asyncio.sleep(0.03)
        assert len(sent) == 1
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_timer_recalculation_and_exclusion_on_reload(hass: HomeAssistant):
    dev_reg = dr.async_get(hass)
    ent_reg = er.async_get(hass)
    cfg = MockConfigEntry(domain="test")
    cfg.add_to_hass(hass)
    dev1 = dev_reg.async_get_or_create(config_entry_id=cfg.entry_id, identifiers={("test", "d1")}, name="Датчик 1")
    dev2 = dev_reg.async_get_or_create(config_entry_id=cfg.entry_id, identifiers={("test", "d2")}, name="Датчик 2")
    e1 = ent_reg.async_get_or_create("sensor", "test", "s1", config_entry=cfg, device_id=dev1.id)
    e2 = ent_reg.async_get_or_create("sensor", "test", "s2", config_entry=cfg, device_id=dev2.id)
    hass.states.async_set(e1.entity_id, "10")
    hass.states.async_set(e2.entity_id, "10")

    t0 = dt_util.utcnow()
    current_time = t0

    entry, sent, patcher = await _setup_integration(
        hass,
        enabled=True,
        enabled_types=[TYPE_DEVICE_UNAVAILABLE],
        unavailable_delay=5,
    )
    try:
        with patch("custom_components.my_notifications.events.dt_util.utcnow", side_effect=lambda: current_time):
            hass.states.async_set(e1.entity_id, STATE_UNAVAILABLE)
            hass.states.async_set(e2.entity_id, STATE_UNAVAILABLE)
            await hass.async_block_till_done()

            current_time = t0 + timedelta(minutes=3)
            async_fire_time_changed(hass, current_time)
            await hass.async_block_till_done()
            assert len(sent) == 0

            hass.config_entries.async_update_entry(
                entry,
                options={
                    **entry.options,
                    CONF_UNAVAILABLE_DELAY: 4,
                    CONF_TRACKED_DEVICES: [dev1.id],
                },
            )
            await hass.async_block_till_done()
            assert len(sent) == 0

            current_time = t0 + timedelta(minutes=4, seconds=5)
            async_fire_time_changed(hass, current_time)
            await hass.async_block_till_done()
            await asyncio.sleep(0.03)
            assert len(sent) == 1
            assert "Датчик 1" in sent[0]["message"]
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()


async def test_disable_pauses_queue_and_enable_resumes(hass: HomeAssistant):
    entry, sent, patcher = await _setup_integration(
        hass, enabled=False, enabled_types=[]
    )
    try:
        queue = hass.data[DOMAIN][entry.entry_id]["queue"]
        from custom_components.my_notifications.api import build_payload

        queue.enqueue(build_payload(title="Queued", message="Body", notification_id="q-1"))
        await asyncio.sleep(0.03)
        assert sent == []
        assert queue.pending_count == 1

        hass.config_entries.async_update_entry(
            entry, options={**entry.options, CONF_ENABLED: True}
        )
        await hass.async_block_till_done()
        await asyncio.sleep(0.05)
        assert len(sent) == 1
        assert sent[0]["id"] == "q-1"
    finally:
        await hass.config_entries.async_remove(entry.entry_id)
        patcher.stop()

