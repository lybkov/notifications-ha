from dataclasses import dataclass

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.network import NoURLAvailableError, get_url
import voluptuous as vol

from .api import (
    MyNotificationsClient,
    NotificationQueue,
    RateLimiter,
    build_payload,
    validate_notification_url,
)
from .const import (
    ATTR_ID,
    ATTR_LEVEL,
    ATTR_MESSAGE,
    ATTR_TITLE,
    ATTR_URL,
    CONF_API_TOKEN,
    CONF_API_URL,
    CONF_ENABLED,
    DEFAULT_ENABLED,
    DOMAIN,
    LEVEL_INFO,
    SERVICE_SEND_NOTIFICATION,
    VALID_LEVELS,
)
from .events import DeviceTrackerState, MyNotificationsEventManager

PLATFORMS = [Platform.BUTTON]

SERVICE_SCHEMA = vol.Schema(
    {
        vol.Required(ATTR_TITLE): cv.string,
        vol.Required(ATTR_MESSAGE): cv.string,
        vol.Optional(ATTR_LEVEL, default=LEVEL_INFO): vol.In(VALID_LEVELS),
        vol.Optional(ATTR_URL): vol.Any(None, cv.string),
        vol.Optional(ATTR_ID): vol.Any(None, cv.string),
    }
)


@dataclass
class MyNotificationsRuntime:
    queue: NotificationQueue
    events: MyNotificationsEventManager
    enabled: bool


type MyNotificationsConfigEntry = ConfigEntry[MyNotificationsRuntime]


def _default_ha_url(hass: HomeAssistant) -> str | None:
    try:
        return validate_notification_url(get_url(hass))
    except NoURLAvailableError:
        return None


def _active_credentials(entry: MyNotificationsConfigEntry) -> tuple[str, str]:
    api_url = entry.options.get(CONF_API_URL) or entry.data[CONF_API_URL]
    api_token = entry.options.get(CONF_API_TOKEN) or entry.data[CONF_API_TOKEN]
    return api_url, api_token


async def async_setup_entry(
    hass: HomeAssistant, entry: MyNotificationsConfigEntry
) -> bool:
    api_url, api_token = _active_credentials(entry)
    enabled = bool(entry.options.get(CONF_ENABLED, DEFAULT_ENABLED))
    domain_data = hass.data.setdefault(DOMAIN, {})
    entry_store = domain_data.get(entry.entry_id)

    if entry_store is None:
        rate_limiter = RateLimiter()
        client = MyNotificationsClient(
            async_get_clientsession(hass),
            api_url,
            api_token,
            rate_limiter=rate_limiter,
        )
        queue = NotificationQueue(client)
        tracker_state = DeviceTrackerState()
        domain_data[entry.entry_id] = {
            "queue": queue,
            "rate_limiter": rate_limiter,
            "tracker_state": tracker_state,
        }
    else:
        rate_limiter = entry_store["rate_limiter"]
        queue = entry_store["queue"]
        tracker_state = entry_store["tracker_state"]
        client = MyNotificationsClient(
            async_get_clientsession(hass),
            api_url,
            api_token,
            rate_limiter=rate_limiter,
        )
        queue.set_client(client)

    queue.set_paused(not enabled)
    queue.start()

    events = MyNotificationsEventManager(
        hass, queue, dict(entry.options), tracker_state=tracker_state
    )
    events.start()

    entry.runtime_data = MyNotificationsRuntime(queue=queue, events=events, enabled=enabled)
    entry.async_on_unload(entry.add_update_listener(_async_reload_entry))
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    if not hass.services.has_service(DOMAIN, SERVICE_SEND_NOTIFICATION):
        async def _handle_send_notification(call: ServiceCall) -> None:
            url_val = call.data.get(ATTR_URL)
            if url_val is None:
                url_val = _default_ha_url(hass)
            payload = build_payload(
                title=call.data[ATTR_TITLE],
                message=call.data[ATTR_MESSAGE],
                level=call.data.get(ATTR_LEVEL, LEVEL_INFO),
                url=url_val,
                notification_id=call.data.get(ATTR_ID),
            )
            for cfg_entry in hass.config_entries.async_entries(DOMAIN):
                runtime: MyNotificationsRuntime | None = getattr(
                    cfg_entry, "runtime_data", None
                )
                if runtime is not None and runtime.enabled:
                    runtime.queue.enqueue(payload)

        hass.services.async_register(
            DOMAIN,
            SERVICE_SEND_NOTIFICATION,
            _handle_send_notification,
            schema=SERVICE_SCHEMA,
        )

    return True


async def _async_reload_entry(
    hass: HomeAssistant, entry: MyNotificationsConfigEntry
) -> None:
    await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(
    hass: HomeAssistant, entry: MyNotificationsConfigEntry
) -> bool:
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    runtime = entry.runtime_data
    runtime.events.stop()
    await runtime.queue.async_stop()

    if hass.is_stopping:
        hass.data.get(DOMAIN, {}).pop(entry.entry_id, None)

    remaining = [
        cfg
        for cfg in hass.config_entries.async_entries(DOMAIN)
        if cfg.entry_id != entry.entry_id
    ]
    if not remaining and hass.services.has_service(DOMAIN, SERVICE_SEND_NOTIFICATION):
        hass.services.async_remove(DOMAIN, SERVICE_SEND_NOTIFICATION)

    return unload_ok


async def async_remove_entry(
    hass: HomeAssistant, entry: MyNotificationsConfigEntry
) -> None:
    entry_store = hass.data.get(DOMAIN, {}).pop(entry.entry_id, None)
    if entry_store is not None:
        await entry_store["queue"].async_stop()
        entry_store["queue"].clear()
