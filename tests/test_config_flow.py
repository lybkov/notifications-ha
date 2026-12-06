from unittest.mock import AsyncMock, patch

from homeassistant import config_entries
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.my_notifications.api import (
    MyAuthError,
    MyConnectionError,
    MyNotificationsClient,
    MyRateLimitError,
    NotificationQueue,
    build_payload,
)
from custom_components.my_notifications.const import (
    CONF_API_TOKEN,
    CONF_API_URL,
    CONF_BATTERY_THRESHOLD,
    CONF_ENABLED,
    CONF_ENABLED_TYPES,
    CONF_TRACKED_DEVICES,
    CONF_TRACKED_ENTITIES,
    CONF_UNAVAILABLE_DELAY,
    DEFAULT_BATTERY_THRESHOLD,
    DEFAULT_UNAVAILABLE_DELAY,
    DOMAIN,
    TYPE_WATER_LEAK,
)


async def test_config_flow_success_and_duplicate_prevented(hass: HomeAssistant):
    with (
        patch(
            "custom_components.my_notifications.config_flow.MyNotificationsClient.async_test_connection",
            new_callable=AsyncMock,
        ) as mock_test,
        patch(
            "custom_components.my_notifications.async_setup_entry",
            return_value=True,
        ),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": config_entries.SOURCE_USER}
        )
        assert result["type"] is FlowResultType.FORM

        result2 = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {
                CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
                CONF_API_TOKEN: "my_ntf_test_123",
                CONF_ENABLED: True,
            },
        )
        await hass.async_block_till_done()

        assert result2["type"] is FlowResultType.CREATE_ENTRY
        mock_test.assert_awaited_once()

        dup = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": config_entries.SOURCE_USER}
        )
        dup2 = await hass.config_entries.flow.async_configure(
            dup["flow_id"],
            {
                CONF_API_URL: "https://MY.LYBKOV.RU:443/api/v1/notifications/",
                CONF_API_TOKEN: "my_ntf_test_123",
                CONF_ENABLED: True,
            },
        )
        assert dup2["type"] is FlowResultType.ABORT
        assert dup2["reason"] == "already_configured"


async def test_config_flow_errors_and_http_rejected(hass: HomeAssistant):
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )

    res_http = await hass.config_entries.flow.async_configure(
        result["flow_id"],
        {CONF_API_URL: "http://my.lybkov.ru/api/v1/notifications", CONF_API_TOKEN: "my_ntf_x"},
    )
    assert res_http["errors"][CONF_API_URL] == "invalid_url"

    for exc, expected_err in [
        (MyAuthError("401"), "invalid_auth"),
        (MyConnectionError("down"), "cannot_connect"),
        (MyRateLimitError("429"), "rate_limited"),
    ]:
        with patch(
            "custom_components.my_notifications.config_flow.MyNotificationsClient.async_test_connection",
            side_effect=exc,
        ):
            res = await hass.config_entries.flow.async_configure(
                result["flow_id"],
                {
                    CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
                    CONF_API_TOKEN: "my_ntf_x",
                },
            )
            assert res["errors"]["base"] == expected_err


async def test_options_flow_empty_token_preserves_and_single_reload(hass: HomeAssistant):
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_secret_original",
        },
        options={
            CONF_ENABLED: True,
            CONF_ENABLED_TYPES: [],
            CONF_TRACKED_DEVICES: [],
            CONF_TRACKED_ENTITIES: [],
            CONF_BATTERY_THRESHOLD: DEFAULT_BATTERY_THRESHOLD,
            CONF_UNAVAILABLE_DELAY: DEFAULT_UNAVAILABLE_DELAY,
        },
    )
    entry.add_to_hass(hass)

    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    reload_calls = 0
    orig_reload = hass.config_entries.async_reload

    async def _counting_reload(entry_id):
        nonlocal reload_calls
        reload_calls += 1
        return await orig_reload(entry_id)

    with patch.object(hass.config_entries, "async_reload", side_effect=_counting_reload):
        result = await hass.config_entries.options.async_init(entry.entry_id)
        settings_form = await hass.config_entries.options.async_configure(
            result["flow_id"], {"next_step_id": "settings"}
        )
        token_key = next(
            k for k in settings_form["data_schema"].schema if k == CONF_API_TOKEN
        )
        assert token_key.default() == ""

        saved = await hass.config_entries.options.async_configure(
            settings_form["flow_id"],
            {
                CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
                CONF_API_TOKEN: "",
                CONF_ENABLED: True,
                CONF_ENABLED_TYPES: [TYPE_WATER_LEAK],
                CONF_TRACKED_DEVICES: [],
                CONF_TRACKED_ENTITIES: [],
                CONF_BATTERY_THRESHOLD: 15,
                CONF_UNAVAILABLE_DELAY: 10,
            },
        )
        await hass.async_block_till_done()

    assert saved["type"] is FlowResultType.CREATE_ENTRY
    assert reload_calls == 1
    assert entry.options[CONF_API_TOKEN] == "my_ntf_secret_original"
    assert entry.options[CONF_ENABLED_TYPES] == [TYPE_WATER_LEAK]


async def test_options_flow_confirm_credentials_with_pending_queue(hass: HomeAssistant):
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_old",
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

    queue: NotificationQueue = hass.data[DOMAIN][entry.entry_id]["queue"]
    await queue.async_stop()
    queue._stopped = False
    queue.enqueue(build_payload(title="Pending", message="Body", notification_id="p-1"))
    assert queue.pending_count == 1

    result = await hass.config_entries.options.async_init(entry.entry_id)
    settings_form = await hass.config_entries.options.async_configure(
        result["flow_id"], {"next_step_id": "settings"}
    )
    with patch(
        "custom_components.my_notifications.config_flow.MyNotificationsClient.async_test_connection",
        new_callable=AsyncMock,
    ):
        confirm_step = await hass.config_entries.options.async_configure(
            settings_form["flow_id"],
            {
                CONF_API_URL: "https://my.example.org/api/v1/notifications",
                CONF_API_TOKEN: "my_ntf_new",
                CONF_ENABLED: True,
                CONF_ENABLED_TYPES: [],
                CONF_TRACKED_DEVICES: [],
                CONF_TRACKED_ENTITIES: [],
                CONF_BATTERY_THRESHOLD: 20,
                CONF_UNAVAILABLE_DELAY: 5,
            },
        )
        assert confirm_step["type"] is FlowResultType.FORM
        assert confirm_step["step_id"] == "confirm_credentials"

        final = await hass.config_entries.options.async_configure(
            confirm_step["flow_id"], {"send_pending": False}
        )
        assert final["type"] is FlowResultType.CREATE_ENTRY

    assert queue.pending_count == 0
    assert entry.options[CONF_API_URL] == "https://my.example.org/api/v1/notifications"
    assert entry.options[CONF_API_TOKEN] == "my_ntf_new"
    assert entry.unique_id == "https://my.example.org/api/v1/notifications"


async def test_options_flow_url_change_requires_new_token_and_preserves_on_error(hass: HomeAssistant):
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="https://my.lybkov.ru/api/v1/notifications",
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_old",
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

    result = await hass.config_entries.options.async_init(entry.entry_id)
    settings_form = await hass.config_entries.options.async_configure(
        result["flow_id"], {"next_step_id": "settings"}
    )
    with patch(
        "custom_components.my_notifications.config_flow.MyNotificationsClient.async_test_connection",
        new_callable=AsyncMock,
    ) as mock_test:
        err_res = await hass.config_entries.options.async_configure(
            settings_form["flow_id"],
            {
                CONF_API_URL: "https://my.new.example/api/v1/notifications",
                CONF_API_TOKEN: "",
                CONF_ENABLED: True,
                CONF_ENABLED_TYPES: [],
                CONF_TRACKED_DEVICES: [],
                CONF_TRACKED_ENTITIES: [],
                CONF_BATTERY_THRESHOLD: 20,
                CONF_UNAVAILABLE_DELAY: 5,
            },
        )
        assert err_res["errors"][CONF_API_TOKEN] == "token_required"
        mock_test.assert_not_awaited()

    with patch(
        "custom_components.my_notifications.config_flow.MyNotificationsClient.async_test_connection",
        side_effect=MyConnectionError("down"),
    ):
        err_conn = await hass.config_entries.options.async_configure(
            settings_form["flow_id"],
            {
                CONF_API_URL: "https://my.new.example/api/v1/notifications",
                CONF_API_TOKEN: "my_ntf_new",
                CONF_ENABLED: True,
                CONF_ENABLED_TYPES: [],
                CONF_TRACKED_DEVICES: [],
                CONF_TRACKED_ENTITIES: [],
                CONF_BATTERY_THRESHOLD: 20,
                CONF_UNAVAILABLE_DELAY: 5,
            },
        )
        assert err_conn["errors"]["base"] == "cannot_connect"

    assert entry.options.get(CONF_API_URL) is None
    assert entry.data[CONF_API_URL] == "https://my.lybkov.ru/api/v1/notifications"
    assert entry.data[CONF_API_TOKEN] == "my_ntf_old"


async def test_options_flow_rechecks_duplicate_url_after_confirm(hass: HomeAssistant):
    entry1 = MockConfigEntry(
        domain=DOMAIN,
        unique_id="https://my.lybkov.ru/api/v1/notifications",
        data={
            CONF_API_URL: "https://my.lybkov.ru/api/v1/notifications",
            CONF_API_TOKEN: "my_ntf_1",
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
    entry1.add_to_hass(hass)
    await hass.config_entries.async_setup(entry1.entry_id)
    await hass.async_block_till_done()

    queue: NotificationQueue = hass.data[DOMAIN][entry1.entry_id]["queue"]
    queue.enqueue(build_payload(title="P", message="M", notification_id="p-dup"))

    result = await hass.config_entries.options.async_init(entry1.entry_id)
    settings_form = await hass.config_entries.options.async_configure(
        result["flow_id"], {"next_step_id": "settings"}
    )
    with patch(
        "custom_components.my_notifications.config_flow.MyNotificationsClient.async_test_connection",
        new_callable=AsyncMock,
    ):
        confirm_step = await hass.config_entries.options.async_configure(
            settings_form["flow_id"],
            {
                CONF_API_URL: "https://my.other.ru/api/v1/notifications",
                CONF_API_TOKEN: "my_ntf_2",
                CONF_ENABLED: True,
                CONF_ENABLED_TYPES: [],
                CONF_TRACKED_DEVICES: [],
                CONF_TRACKED_ENTITIES: [],
                CONF_BATTERY_THRESHOLD: 20,
                CONF_UNAVAILABLE_DELAY: 5,
            },
        )
        assert confirm_step["step_id"] == "confirm_credentials"

        entry2 = MockConfigEntry(
            domain=DOMAIN,
            unique_id="https://my.other.ru/api/v1/notifications",
            data={
                CONF_API_URL: "https://my.other.ru/api/v1/notifications",
                CONF_API_TOKEN: "my_ntf_other",
            },
        )
        entry2.add_to_hass(hass)

        final = await hass.config_entries.options.async_configure(
            confirm_step["flow_id"], {"send_pending": False}
        )
        assert final["type"] is FlowResultType.ABORT
        assert final["reason"] == "already_configured"


