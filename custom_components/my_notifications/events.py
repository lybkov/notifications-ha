from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import logging
import re
from typing import Any

from homeassistant.components.alarm_control_panel import AlarmControlPanelState
from homeassistant.components.binary_sensor import BinarySensorDeviceClass
from homeassistant.components.sensor import SensorDeviceClass
from homeassistant.const import (
    ATTR_DEVICE_CLASS,
    ATTR_FRIENDLY_NAME,
    EVENT_HOMEASSISTANT_STARTED,
    EVENT_STATE_CHANGED,
    STATE_ON,
    STATE_UNAVAILABLE,
    STATE_UNKNOWN,
)
from homeassistant.core import CALLBACK_TYPE, CoreState, Event, HomeAssistant, State, callback
from homeassistant.helpers import device_registry as dr, entity_registry as er
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.network import NoURLAvailableError, get_url
from homeassistant.util import dt as dt_util

from .api import NotificationQueue, build_payload, validate_notification_url
from .const import (
    CONF_BATTERY_THRESHOLD,
    CONF_ENABLED,
    CONF_ENABLED_TYPES,
    CONF_TRACKED_DEVICES,
    CONF_TRACKED_ENTITIES,
    CONF_UNAVAILABLE_DELAY,
    DEFAULT_BATTERY_THRESHOLD,
    DEFAULT_ENABLED,
    DEFAULT_UNAVAILABLE_DELAY,
    NOTIFICATION_TYPE_LEVELS,
    TYPE_ALARM_TRIGGERED,
    TYPE_AUTOMATION_ERROR,
    TYPE_BACKUP_ERROR,
    TYPE_BACKUP_SUCCESS,
    TYPE_DEVICE_AVAILABLE,
    TYPE_DEVICE_UNAVAILABLE,
    TYPE_GAS_DETECTED,
    TYPE_HA_STARTED,
    TYPE_LOW_BATTERY,
    TYPE_SMOKE_DETECTED,
    TYPE_UPDATE_AVAILABLE,
    TYPE_WATER_LEAK,
)

_AUTOMATION_ENTITY_RE = re.compile(r"(automation\.[a-zA-Z0-9_]+)")

_TEXTS: dict[str, dict[str, tuple[str, str]]] = {
    "ru": {
        TYPE_HA_STARTED: ("Home Assistant запущен", "Система Home Assistant успешно запущена."),
        TYPE_AUTOMATION_ERROR: (
            "Ошибка автоматизации",
            "Ошибка выполнения автоматизации «{name}». Подробности в журнале Home Assistant.",
        ),
        TYPE_DEVICE_UNAVAILABLE: ("Устройство недоступно", "Устройство «{name}» недоступно более {delay} мин."),
        TYPE_DEVICE_AVAILABLE: ("Устройство снова доступно", "Устройство «{name}» снова в сети."),
        TYPE_LOW_BATTERY: ("Низкий заряд батареи", "Устройство «{name}»: заряд батареи {value}% (порог {threshold}%)."),
        TYPE_UPDATE_AVAILABLE: ("Доступно обновление", "Доступно обновление для «{name}»{detail}."),
        TYPE_BACKUP_SUCCESS: ("Резервное копирование завершено", "Резервное копирование Home Assistant успешно выполнено."),
        TYPE_BACKUP_ERROR: ("Ошибка резервного копирования", "Резервное копирование завершилось с ошибкой{detail}."),
        TYPE_WATER_LEAK: ("Обнаружена протечка", "Датчик «{name}» обнаружил протечку воды!"),
        TYPE_SMOKE_DETECTED: ("Обнаружен дым", "Датчик «{name}» обнаружил дым!"),
        TYPE_GAS_DETECTED: ("Обнаружен газ", "Датчик «{name}» обнаружил утечку газа!"),
        TYPE_ALARM_TRIGGERED: ("Сработала сигнализация", "Сигнализация «{name}» перешла в состояние тревоги!"),
    },
    "en": {
        TYPE_HA_STARTED: ("Home Assistant started", "Home Assistant has started successfully."),
        TYPE_AUTOMATION_ERROR: (
            "Automation error",
            "Execution error in automation '{name}'. Check Home Assistant logs for details.",
        ),
        TYPE_DEVICE_UNAVAILABLE: ("Device unavailable", "Device '{name}' has been unavailable for {delay} min."),
        TYPE_DEVICE_AVAILABLE: ("Device available again", "Device '{name}' is back online."),
        TYPE_LOW_BATTERY: ("Low battery", "Device '{name}': battery level is {value}% (threshold {threshold}%)."),
        TYPE_UPDATE_AVAILABLE: ("Update available", "An update is available for '{name}'{detail}."),
        TYPE_BACKUP_SUCCESS: ("Backup succeeded", "Home Assistant backup completed successfully."),
        TYPE_BACKUP_ERROR: ("Backup failed", "Home Assistant backup failed{detail}."),
        TYPE_WATER_LEAK: ("Water leak detected", "Sensor '{name}' detected a water leak!"),
        TYPE_SMOKE_DETECTED: ("Smoke detected", "Sensor '{name}' detected smoke!"),
        TYPE_GAS_DETECTED: ("Gas detected", "Sensor '{name}' detected gas!"),
        TYPE_ALARM_TRIGGERED: ("Alarm triggered", "Alarm '{name}' has been triggered!"),
    },
}


@dataclass
class DeviceTrackerState:
    unavailable_since: dict[str, datetime] = field(default_factory=dict)
    unavailable_entities: dict[str, set[str]] = field(default_factory=dict)
    unavailable_names: dict[str, str] = field(default_factory=dict)
    notified_unavailable: set[str] = field(default_factory=set)
    notified_low_battery: set[str] = field(default_factory=set)


class _AutomationErrorLogHandler(logging.Handler):
    def __init__(self, on_error: Callable[[str | None], None]) -> None:
        super().__init__(level=logging.ERROR)
        self._on_error = on_error

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = record.getMessage()
        except Exception:
            msg = str(record.msg)
        match = _AUTOMATION_ENTITY_RE.search(msg)
        entity_id = match.group(1) if match else None
        self._on_error(entity_id)


class MyNotificationsEventManager:
    def __init__(
        self,
        hass: HomeAssistant,
        queue: NotificationQueue,
        options: dict[str, Any],
        tracker_state: DeviceTrackerState | None = None,
    ) -> None:
        self._hass = hass
        self._queue = queue
        self._enabled: bool = options.get(CONF_ENABLED, DEFAULT_ENABLED)
        self._enabled_types: set[str] = set(options.get(CONF_ENABLED_TYPES, []))
        self._tracked_devices: set[str] = set(options.get(CONF_TRACKED_DEVICES, []))
        self._tracked_entities: set[str] = set(options.get(CONF_TRACKED_ENTITIES, []))
        self._battery_threshold: int = int(
            options.get(CONF_BATTERY_THRESHOLD, DEFAULT_BATTERY_THRESHOLD)
        )
        self._unavailable_delay: int = int(
            options.get(CONF_UNAVAILABLE_DELAY, DEFAULT_UNAVAILABLE_DELAY)
        )
        self._state = tracker_state or DeviceTrackerState()
        self._unsubs: list[CALLBACK_TYPE] = []
        self._ha_started_unsub: CALLBACK_TYPE | None = None
        self._unavailable_timers: dict[str, CALLBACK_TYPE] = {}
        self._log_handler: _AutomationErrorLogHandler | None = None

    def start(self) -> None:
        if not self._enabled or not self._enabled_types:
            return

        if (
            TYPE_HA_STARTED in self._enabled_types
            and self._hass.state != CoreState.running
        ):
            self._ha_started_unsub = self._hass.bus.async_listen_once(
                EVENT_HOMEASSISTANT_STARTED, self._handle_ha_started
            )

        if TYPE_AUTOMATION_ERROR in self._enabled_types:
            self._log_handler = _AutomationErrorLogHandler(self._schedule_automation_error)
            logging.getLogger("homeassistant.components.automation").addHandler(
                self._log_handler
            )

        state_types = self._enabled_types - {TYPE_HA_STARTED, TYPE_AUTOMATION_ERROR}
        if state_types:
            self._unsubs.append(
                self._hass.bus.async_listen(
                    EVENT_STATE_CHANGED, self._handle_state_changed
                )
            )
            self._reconcile_unavailable_state()

    def stop(self) -> None:
        if self._ha_started_unsub is not None:
            self._ha_started_unsub()
            self._ha_started_unsub = None
        for unsub in self._unsubs:
            unsub()
        self._unsubs.clear()

        for cancel in self._unavailable_timers.values():
            cancel()
        self._unavailable_timers.clear()

        if self._log_handler is not None:
            logging.getLogger("homeassistant.components.automation").removeHandler(
                self._log_handler
            )
            self._log_handler = None

    def _reconcile_unavailable_state(self) -> None:
        for avail_key in list(self._state.unavailable_since.keys()):
            entities = self._state.unavailable_entities.get(avail_key, set())
            tracked = {eid for eid in entities if self._is_tracked(eid)}
            if not tracked:
                self._state.unavailable_since.pop(avail_key, None)
                self._state.unavailable_entities.pop(avail_key, None)
                self._state.unavailable_names.pop(avail_key, None)
                self._state.notified_unavailable.discard(avail_key)
                continue
            self._state.unavailable_entities[avail_key] = tracked

            if (
                TYPE_DEVICE_UNAVAILABLE in self._enabled_types
                and avail_key not in self._state.notified_unavailable
            ):
                started_at = self._state.unavailable_since[avail_key]
                elapsed = (dt_util.utcnow() - started_at).total_seconds()
                remaining = max(0.0, self._unavailable_delay * 60 - elapsed)
                target_name = self._state.unavailable_names.get(avail_key, avail_key)
                if remaining <= 0:
                    self._state.notified_unavailable.add(avail_key)
                    self._emit(
                        TYPE_DEVICE_UNAVAILABLE,
                        name=target_name,
                        delay=self._unavailable_delay,
                    )
                else:
                    self._schedule_unavailable_timer(
                        avail_key, target_name, remaining
                    )

    def _schedule_unavailable_timer(
        self, avail_key: str, target_name: str, delay_seconds: float
    ) -> None:
        @callback
        def _on_delay(_now: Any) -> None:
            self._unavailable_timers.pop(avail_key, None)
            if self._state.unavailable_entities.get(avail_key):
                self._state.notified_unavailable.add(avail_key)
                self._emit(
                    TYPE_DEVICE_UNAVAILABLE,
                    name=target_name,
                    delay=self._unavailable_delay,
                )

        self._unavailable_timers[avail_key] = async_call_later(
            self._hass,
            timedelta(seconds=delay_seconds),
            _on_delay,
        )

    def _lang(self) -> str:
        return "ru" if (self._hass.config.language or "").startswith("ru") else "en"

    def _ha_url(self) -> str | None:
        try:
            return validate_notification_url(get_url(self._hass))
        except NoURLAvailableError:
            return None

    def _entity_name(self, entity_id: str, state: State | None = None) -> str:
        ent_reg = er.async_get(self._hass)
        entry = ent_reg.async_get(entity_id)
        if entry and entry.device_id:
            dev_reg = dr.async_get(self._hass)
            device = dev_reg.async_get(entry.device_id)
            if device:
                device_name = device.name_by_user or device.name
                if device_name:
                    if state and (friendly := state.attributes.get(ATTR_FRIENDLY_NAME)):
                        if device_name.lower() in str(friendly).lower():
                            return str(friendly)
                        return f"{device_name} ({friendly})"
                    return device_name
        if state and (friendly := state.attributes.get(ATTR_FRIENDLY_NAME)):
            return str(friendly)
        if entry and (entry.name or entry.original_name):
            return entry.name or entry.original_name or entity_id
        return entity_id

    def _availability_target(
        self, entity_id: str, state: State | None
    ) -> tuple[str, str]:
        entry = er.async_get(self._hass).async_get(entity_id)
        if entry and entry.device_id:
            device = dr.async_get(self._hass).async_get(entry.device_id)
            if device and (device_name := device.name_by_user or device.name):
                return f"device:{entry.device_id}", device_name
            return f"device:{entry.device_id}", self._entity_name(entity_id, state)
        return f"entity:{entity_id}", self._entity_name(entity_id, state)

    def _is_tracked(self, entity_id: str) -> bool:
        if not self._tracked_devices and not self._tracked_entities:
            return True
        if entity_id in self._tracked_entities:
            return True
        if self._tracked_devices:
            entry = er.async_get(self._hass).async_get(entity_id)
            if entry and entry.device_id in self._tracked_devices:
                return True
        return False

    def _emit(self, notif_type: str, **fmt: Any) -> None:
        if not self._enabled or notif_type not in self._enabled_types:
            return
        lang = self._lang()
        title_tpl, msg_tpl = _TEXTS[lang][notif_type]
        self._queue.enqueue(
            build_payload(
                title=title_tpl.format(**fmt),
                message=msg_tpl.format(**fmt),
                level=NOTIFICATION_TYPE_LEVELS[notif_type],
                url=self._ha_url(),
            )
        )

    @callback
    def _handle_ha_started(self, _event: Event) -> None:
        self._ha_started_unsub = None
        self._emit(TYPE_HA_STARTED)

    def _schedule_automation_error(self, entity_id: str | None) -> None:
        self._hass.loop.call_soon_threadsafe(self._handle_automation_error, entity_id)

    @callback
    def _handle_automation_error(self, entity_id: str | None) -> None:
        if entity_id is not None:
            if not self._is_tracked(entity_id):
                return
            state = self._hass.states.get(entity_id)
            name = self._entity_name(entity_id, state)
        else:
            if self._tracked_devices or self._tracked_entities:
                return
            name = "Home Assistant"
        self._emit(TYPE_AUTOMATION_ERROR, name=name)

    @callback
    def _handle_state_changed(self, event: Event) -> None:
        new_state: State | None = event.data.get("new_state")
        old_state: State | None = event.data.get("old_state")
        if new_state is None or old_state is None:
            return

        entity_id = new_state.entity_id

        if new_state.domain == "event" and "backup" in entity_id:
            if new_state.state != old_state.state:
                event_type = new_state.attributes.get("event_type")
                if event_type == "completed":
                    self._emit(TYPE_BACKUP_SUCCESS)
                elif event_type == "failed":
                    reason = new_state.attributes.get("failed_reason")
                    detail = f": {reason}" if reason else ""
                    self._emit(TYPE_BACKUP_ERROR, detail=detail)
            return

        if new_state.state == old_state.state:
            return

        if not self._is_tracked(entity_id):
            return

        self._process_availability(entity_id, old_state, new_state)

        if new_state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN):
            return

        self._process_battery(entity_id, old_state, new_state)
        self._process_update(entity_id, old_state, new_state)
        self._process_binary_sensor(entity_id, old_state, new_state)
        self._process_alarm(entity_id, old_state, new_state)

    def _process_availability(
        self, entity_id: str, old_state: State, new_state: State
    ) -> None:
        want_unavail = TYPE_DEVICE_UNAVAILABLE in self._enabled_types
        want_avail = TYPE_DEVICE_AVAILABLE in self._enabled_types
        if not want_unavail and not want_avail:
            return

        is_unavail = new_state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN)
        was_unavail = old_state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN)
        avail_key, target_name = self._availability_target(entity_id, old_state)

        if is_unavail and not was_unavail:
            self._state.unavailable_entities.setdefault(avail_key, set()).add(entity_id)
            self._state.unavailable_names[avail_key] = target_name
            self._state.unavailable_since.setdefault(avail_key, dt_util.utcnow())
            if (
                avail_key in self._unavailable_timers
                or avail_key in self._state.notified_unavailable
            ):
                return
            if self._unavailable_delay <= 0:
                self._state.notified_unavailable.add(avail_key)
                self._emit(TYPE_DEVICE_UNAVAILABLE, name=target_name, delay=0)
            else:
                self._schedule_unavailable_timer(
                    avail_key, target_name, self._unavailable_delay * 60
                )
        elif not is_unavail:
            unavail_set = self._state.unavailable_entities.get(avail_key)
            if unavail_set is not None:
                unavail_set.discard(entity_id)
                if unavail_set:
                    return
                self._state.unavailable_entities.pop(avail_key, None)
            self._state.unavailable_since.pop(avail_key, None)
            self._state.unavailable_names.pop(avail_key, None)
            if cancel := self._unavailable_timers.pop(avail_key, None):
                cancel()
            if avail_key in self._state.notified_unavailable:
                self._state.notified_unavailable.discard(avail_key)
                if want_avail:
                    _, avail_name = self._availability_target(entity_id, new_state)
                    self._emit(TYPE_DEVICE_AVAILABLE, name=avail_name)

    def _process_battery(
        self, entity_id: str, old_state: State, new_state: State
    ) -> None:
        if TYPE_LOW_BATTERY not in self._enabled_types:
            return
        if new_state.attributes.get(ATTR_DEVICE_CLASS) != SensorDeviceClass.BATTERY:
            return
        try:
            new_val = float(new_state.state)
        except (TypeError, ValueError):
            return

        if new_val <= self._battery_threshold:
            if entity_id in self._state.notified_low_battery:
                return
            try:
                old_val = float(old_state.state)
                if old_val <= self._battery_threshold:
                    return
            except (TypeError, ValueError):
                pass
            self._state.notified_low_battery.add(entity_id)
            self._emit(
                TYPE_LOW_BATTERY,
                name=self._entity_name(entity_id, new_state),
                value=int(new_val) if new_val.is_integer() else round(new_val, 1),
                threshold=self._battery_threshold,
            )
        else:
            self._state.notified_low_battery.discard(entity_id)

    def _process_update(
        self, entity_id: str, old_state: State, new_state: State
    ) -> None:
        if TYPE_UPDATE_AVAILABLE not in self._enabled_types:
            return
        if new_state.domain != "update":
            return
        if new_state.state == STATE_ON and old_state.state != STATE_ON:
            latest = new_state.attributes.get("latest_version")
            detail = f" ({latest})" if latest else ""
            self._emit(
                TYPE_UPDATE_AVAILABLE,
                name=self._entity_name(entity_id, new_state),
                detail=detail,
            )

    def _process_binary_sensor(
        self, entity_id: str, old_state: State, new_state: State
    ) -> None:
        if new_state.domain != "binary_sensor":
            return
        if new_state.state != STATE_ON or old_state.state == STATE_ON:
            return
        device_class = new_state.attributes.get(ATTR_DEVICE_CLASS)
        if device_class == BinarySensorDeviceClass.MOISTURE:
            notif_type = TYPE_WATER_LEAK
        elif device_class == BinarySensorDeviceClass.SMOKE:
            notif_type = TYPE_SMOKE_DETECTED
        elif device_class == BinarySensorDeviceClass.GAS:
            notif_type = TYPE_GAS_DETECTED
        else:
            return
        self._emit(notif_type, name=self._entity_name(entity_id, new_state))

    def _process_alarm(
        self, entity_id: str, old_state: State, new_state: State
    ) -> None:
        if TYPE_ALARM_TRIGGERED not in self._enabled_types:
            return
        if new_state.domain != "alarm_control_panel":
            return
        if (
            new_state.state == AlarmControlPanelState.TRIGGERED
            and old_state.state != AlarmControlPanelState.TRIGGERED
        ):
            self._emit(TYPE_ALARM_TRIGGERED, name=self._entity_name(entity_id, new_state))
