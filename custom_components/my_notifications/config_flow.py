from typing import Any

from homeassistant.config_entries import ConfigEntry, ConfigFlow, ConfigFlowResult, OptionsFlow
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.network import NoURLAvailableError, get_url
from homeassistant.helpers.selector import (
    BooleanSelector,
    DeviceSelector,
    DeviceSelectorConfig,
    EntitySelector,
    EntitySelectorConfig,
    NumberSelector,
    NumberSelectorConfig,
    NumberSelectorMode,
    SelectSelector,
    SelectSelectorConfig,
    SelectSelectorMode,
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)
import voluptuous as vol

from .api import (
    MyApiError,
    MyAuthError,
    MyConnectionError,
    MyNotificationsClient,
    MyRateLimitError,
    RateLimiter,
    normalize_api_url,
    validate_api_url,
    validate_notification_url,
)
from .const import (
    ALL_NOTIFICATION_TYPES,
    CONF_API_TOKEN,
    CONF_API_URL,
    CONF_BATTERY_THRESHOLD,
    CONF_ENABLED,
    CONF_ENABLED_TYPES,
    CONF_TRACKED_DEVICES,
    CONF_TRACKED_ENTITIES,
    CONF_UNAVAILABLE_DELAY,
    DEFAULT_BATTERY_THRESHOLD,
    DEFAULT_ENABLED,
    DEFAULT_UNAVAILABLE_DELAY,
    DOMAIN,
)


def _get_ha_url(hass: HomeAssistant) -> str | None:
    try:
        return validate_notification_url(get_url(hass))
    except NoURLAvailableError:
        return None


def _entry_normalized_url(entry: ConfigEntry) -> str:
    raw = entry.options.get(CONF_API_URL) or entry.data.get(CONF_API_URL, "")
    try:
        return normalize_api_url(raw)
    except ValueError:
        return raw.strip().rstrip("/").lower()


def _is_duplicate_url(
    hass: HomeAssistant,
    norm_url: str,
    exclude_entry_id: str | None = None,
) -> bool:
    for entry in hass.config_entries.async_entries(DOMAIN):
        if exclude_entry_id is not None and entry.entry_id == exclude_entry_id:
            continue
        if entry.unique_id == norm_url or _entry_normalized_url(entry) == norm_url:
            return True
    return False


async def _async_validate_connection(
    hass: HomeAssistant,
    api_url: str,
    api_token: str,
    rate_limiter: RateLimiter | None = None,
) -> tuple[str | None, dict[str, str]]:
    errors: dict[str, str] = {}
    try:
        clean_url = validate_api_url(api_url)
    except ValueError:
        errors[CONF_API_URL] = "invalid_url"
        return None, errors

    clean_token = api_token.strip()
    if not clean_token:
        errors[CONF_API_TOKEN] = "invalid_auth"
        return None, errors

    client = MyNotificationsClient(
        async_get_clientsession(hass),
        clean_url,
        clean_token,
        rate_limiter=rate_limiter,
    )
    try:
        await client.async_test_connection(
            title="Home Assistant",
            message="My Notifications connected",
            url=_get_ha_url(hass),
        )
    except MyAuthError:
        errors["base"] = "invalid_auth"
    except MyRateLimitError:
        errors["base"] = "rate_limited"
    except MyConnectionError:
        errors["base"] = "cannot_connect"
    except MyApiError:
        errors["base"] = "unknown"

    return clean_url, errors


class MyNotificationsConfigFlow(ConfigFlow, domain=DOMAIN):
    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        errors: dict[str, str] = {}

        if user_input is not None:
            try:
                clean_url = validate_api_url(user_input[CONF_API_URL])
                norm_url = normalize_api_url(clean_url)
            except ValueError:
                clean_url = None
                norm_url = None
                errors[CONF_API_URL] = "invalid_url"

            if norm_url is not None:
                await self.async_set_unique_id(norm_url)
                self._abort_if_unique_id_configured()
                if _is_duplicate_url(self.hass, norm_url):
                    return self.async_abort(reason="already_configured")

                _, errors = await _async_validate_connection(
                    self.hass,
                    clean_url,
                    user_input[CONF_API_TOKEN],
                )
                if not errors and clean_url is not None:
                    self._abort_if_unique_id_configured()
                    if _is_duplicate_url(self.hass, norm_url):
                        return self.async_abort(reason="already_configured")
                    return self.async_create_entry(
                        title="My Notifications",
                        data={
                            CONF_API_URL: clean_url,
                            CONF_API_TOKEN: user_input[CONF_API_TOKEN].strip(),
                        },
                        options={
                            CONF_ENABLED: user_input.get(CONF_ENABLED, DEFAULT_ENABLED),
                            CONF_ENABLED_TYPES: [],
                            CONF_TRACKED_DEVICES: [],
                            CONF_TRACKED_ENTITIES: [],
                            CONF_BATTERY_THRESHOLD: DEFAULT_BATTERY_THRESHOLD,
                            CONF_UNAVAILABLE_DELAY: DEFAULT_UNAVAILABLE_DELAY,
                        },
                    )

        schema = vol.Schema(
            {
                vol.Required(CONF_API_URL): TextSelector(
                    TextSelectorConfig(type=TextSelectorType.URL)
                ),
                vol.Required(CONF_API_TOKEN): TextSelector(
                    TextSelectorConfig(type=TextSelectorType.PASSWORD)
                ),
                vol.Optional(CONF_ENABLED, default=DEFAULT_ENABLED): BooleanSelector(),
            }
        )
        return self.async_show_form(step_id="user", data_schema=schema, errors=errors)

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlow:
        return MyNotificationsOptionsFlow()


class MyNotificationsOptionsFlow(OptionsFlow):
    def __init__(self) -> None:
        self._pending_options: dict[str, Any] | None = None
        self._pending_unique_id: str | None = None

    def _entry_state(self) -> tuple[Any, RateLimiter | None]:
        state = self.hass.data.get(DOMAIN, {}).get(self.config_entry.entry_id)
        if state is None:
            return None, None
        return state.get("queue"), state.get("rate_limiter")

    def _active_credentials(self) -> tuple[str, str]:
        opts = self.config_entry.options
        data = self.config_entry.data
        api_url = opts.get(CONF_API_URL) or data.get(CONF_API_URL, "")
        api_token = opts.get(CONF_API_TOKEN) or data.get(CONF_API_TOKEN, "")
        return api_url, api_token

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        return self.async_show_menu(
            step_id="init",
            menu_options=["settings", "test_notification"],
        )

    async def async_step_settings(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        current_url, current_token = self._active_credentials()
        opts = self.config_entry.options
        queue, rate_limiter = self._entry_state()

        if user_input is not None:
            new_url_raw = user_input[CONF_API_URL]
            entered_token = user_input.get(CONF_API_TOKEN, "").strip()

            try:
                clean_url = validate_api_url(new_url_raw)
                norm_new_url = normalize_api_url(clean_url)
                norm_cur_url = normalize_api_url(current_url)
            except ValueError:
                clean_url = None
                norm_new_url = None
                norm_cur_url = None
                errors[CONF_API_URL] = "invalid_url"

            url_changed = False
            if clean_url is not None and norm_new_url is not None:
                url_changed = norm_new_url != norm_cur_url or clean_url != current_url
                if norm_new_url != norm_cur_url and _is_duplicate_url(
                    self.hass, norm_new_url, exclude_entry_id=self.config_entry.entry_id
                ):
                    errors[CONF_API_URL] = "already_configured"

            if url_changed and not entered_token:
                errors[CONF_API_TOKEN] = "token_required"
                new_token = ""
            else:
                new_token = entered_token if entered_token else current_token
                if not new_token:
                    errors[CONF_API_TOKEN] = "invalid_auth"

            creds_changed = False
            if not errors and clean_url is not None:
                creds_changed = url_changed or new_token != current_token
                if creds_changed:
                    _, errors = await _async_validate_connection(
                        self.hass, clean_url, new_token, rate_limiter=rate_limiter
                    )

            if not errors and clean_url is not None and norm_new_url is not None:
                new_options = {
                    CONF_API_URL: clean_url,
                    CONF_API_TOKEN: new_token,
                    CONF_ENABLED: user_input[CONF_ENABLED],
                    CONF_ENABLED_TYPES: user_input.get(CONF_ENABLED_TYPES, []),
                    CONF_TRACKED_DEVICES: user_input.get(CONF_TRACKED_DEVICES, []),
                    CONF_TRACKED_ENTITIES: user_input.get(CONF_TRACKED_ENTITIES, []),
                    CONF_BATTERY_THRESHOLD: int(user_input[CONF_BATTERY_THRESHOLD]),
                    CONF_UNAVAILABLE_DELAY: int(user_input[CONF_UNAVAILABLE_DELAY]),
                }
                if creds_changed and queue is not None and queue.has_pending_or_inflight:
                    self._pending_options = new_options
                    self._pending_unique_id = norm_new_url if url_changed else None
                    return await self.async_step_confirm_credentials()
                if url_changed and _is_duplicate_url(
                    self.hass, norm_new_url, exclude_entry_id=self.config_entry.entry_id
                ):
                    errors[CONF_API_URL] = "already_configured"
                    return self.async_show_form(step_id="settings", data_schema=self._build_settings_schema(current_url, opts), errors=errors)
                if creds_changed and queue is not None:
                    await queue.async_stop()
                if url_changed:
                    self.hass.config_entries.async_update_entry(
                        self.config_entry, unique_id=norm_new_url
                    )
                return self.async_create_entry(title="", data=new_options)

        return self.async_show_form(
            step_id="settings",
            data_schema=self._build_settings_schema(current_url, opts),
            errors=errors,
        )

    def _build_settings_schema(
        self, current_url: str, opts: Any
    ) -> vol.Schema:
        return vol.Schema(
            {
                vol.Required(CONF_API_URL, default=current_url): TextSelector(
                    TextSelectorConfig(type=TextSelectorType.URL)
                ),
                vol.Optional(CONF_API_TOKEN, default=""): TextSelector(
                    TextSelectorConfig(type=TextSelectorType.PASSWORD)
                ),
                vol.Required(
                    CONF_ENABLED,
                    default=opts.get(CONF_ENABLED, DEFAULT_ENABLED),
                ): BooleanSelector(),
                vol.Optional(
                    CONF_ENABLED_TYPES,
                    default=opts.get(CONF_ENABLED_TYPES, []),
                ): SelectSelector(
                    SelectSelectorConfig(
                        options=list(ALL_NOTIFICATION_TYPES),
                        multiple=True,
                        mode=SelectSelectorMode.LIST,
                        translation_key="notification_types",
                    )
                ),
                vol.Optional(
                    CONF_TRACKED_DEVICES,
                    default=opts.get(CONF_TRACKED_DEVICES, []),
                ): DeviceSelector(DeviceSelectorConfig(multiple=True)),
                vol.Optional(
                    CONF_TRACKED_ENTITIES,
                    default=opts.get(CONF_TRACKED_ENTITIES, []),
                ): EntitySelector(EntitySelectorConfig(multiple=True)),
                vol.Required(
                    CONF_BATTERY_THRESHOLD,
                    default=opts.get(CONF_BATTERY_THRESHOLD, DEFAULT_BATTERY_THRESHOLD),
                ): NumberSelector(
                    NumberSelectorConfig(
                        min=1,
                        max=99,
                        step=1,
                        unit_of_measurement="%",
                        mode=NumberSelectorMode.BOX,
                    )
                ),
                vol.Required(
                    CONF_UNAVAILABLE_DELAY,
                    default=opts.get(CONF_UNAVAILABLE_DELAY, DEFAULT_UNAVAILABLE_DELAY),
                ): NumberSelector(
                    NumberSelectorConfig(
                        min=0,
                        max=1440,
                        step=1,
                        unit_of_measurement="min",
                        mode=NumberSelectorMode.BOX,
                    )
                ),
            }
        )

    async def async_step_confirm_credentials(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        queue, _ = self._entry_state()
        pending = (
            queue.pending_count + (1 if queue.in_flight else 0)
            if queue is not None
            else 0
        )

        if user_input is not None and self._pending_options is not None:
            if self._pending_unique_id is not None and _is_duplicate_url(
                self.hass,
                self._pending_unique_id,
                exclude_entry_id=self.config_entry.entry_id,
            ):
                self._pending_options = None
                self._pending_unique_id = None
                return self.async_abort(reason="already_configured")
            if queue is not None:
                await queue.async_stop()
                if not user_input.get("send_pending", False):
                    queue.clear()
            if self._pending_unique_id is not None:
                self.hass.config_entries.async_update_entry(
                    self.config_entry, unique_id=self._pending_unique_id
                )
            options_to_save = self._pending_options
            self._pending_options = None
            self._pending_unique_id = None
            return self.async_create_entry(title="", data=options_to_save)

        return self.async_show_form(
            step_id="confirm_credentials",
            data_schema=vol.Schema(
                {vol.Optional("send_pending", default=False): BooleanSelector()}
            ),
            description_placeholders={"count": str(pending)},
        )

    async def async_step_test_notification(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        errors: dict[str, str] = {}

        if user_input is not None:
            api_url, api_token = self._active_credentials()
            _, rate_limiter = self._entry_state()
            _, errors = await _async_validate_connection(
                self.hass, api_url, api_token, rate_limiter=rate_limiter
            )
            if not errors:
                return self.async_abort(reason="test_sent")

        return self.async_show_form(
            step_id="test_notification",
            data_schema=vol.Schema({}),
            errors=errors,
        )
