import asyncio
from uuid import uuid4

from homeassistant.components import persistent_notification
from homeassistant.components.button import ButtonEntity
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import MyNotificationsConfigEntry, _active_credentials
from .api import (
    MyApiError,
    MyAuthError,
    MyConnectionError,
    MyNotificationsClient,
    MyRateLimitError,
    MyValidationError,
    build_payload,
)
from .const import DOMAIN, LEVEL_SUCCESS


async def async_setup_entry(
    hass: HomeAssistant,
    entry: MyNotificationsConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities([MyNotificationsTestButton(entry)])


class MyNotificationsTestButton(ButtonEntity):
    _attr_has_entity_name = True
    _attr_translation_key = "test_notification"
    _attr_entity_category = EntityCategory.CONFIG

    def __init__(self, entry: MyNotificationsConfigEntry) -> None:
        self._entry = entry
        self._attr_unique_id = f"{entry.entry_id}_test_notification"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, entry.entry_id)},
            name="My Notifications",
            entry_type=DeviceEntryType.SERVICE,
        )
        self._lock = asyncio.Lock()

    async def async_press(self) -> None:
        if self._lock.locked():
            return

        async with self._lock:
            api_url, api_token = _active_credentials(self._entry)
            store = self.hass.data.get(DOMAIN, {}).get(self._entry.entry_id)
            rate_limiter = store["rate_limiter"] if store is not None else None
            client = MyNotificationsClient(
                async_get_clientsession(self.hass),
                api_url,
                api_token,
                rate_limiter=rate_limiter,
            )
            is_ru = (self.hass.config.language or "").startswith("ru")
            msg = (
                "Тестовое уведомление. Интеграция с My работает."
                if is_ru
                else "Test notification. My integration is working."
            )
            payload = build_payload(
                title="Home Assistant",
                message=msg,
                level=LEVEL_SUCCESS,
                url=None,
                notification_id=f"ha-test-{uuid4().hex}",
            )

            try:
                await client.async_send_once(payload)
            except MyAuthError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="test_invalid_auth",
                ) from err
            except MyRateLimitError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="test_rate_limited",
                ) from err
            except MyValidationError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="test_validation_error",
                ) from err
            except MyConnectionError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="test_cannot_connect",
                ) from err
            except MyApiError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="test_unknown",
                ) from err

            confirm_title = (
                "My Notifications: тест выполнен"
                if is_ru
                else "My Notifications: test sent"
            )
            confirm_msg = (
                "Тестовое уведомление принято сервисом My."
                if is_ru
                else "Test notification was accepted by My."
            )
            persistent_notification.async_create(
                self.hass,
                confirm_msg,
                title=confirm_title,
                notification_id=f"{DOMAIN}_test_{self._entry.entry_id}",
            )
