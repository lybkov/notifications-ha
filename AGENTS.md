# AGENTS.md

## Project Overview

`my_notifications` is a standalone Home Assistant custom integration (HACS-compatible) for sending Home Assistant events and automation notifications to the My notification ingest API.

## Architecture

- `custom_components/my_notifications/const.py` — domain constants, config keys, notification types, levels, and API limits.
- `custom_components/my_notifications/api.py` — async `aiohttp` client (`MyNotificationsClient`), payload builder/validator, retry/backoff/Retry-After handling, and bounded `NotificationQueue` with 60 req/min rate limiting.
- `custom_components/my_notifications/config_flow.py` — native Config Flow and Options Flow (GUI-only configuration, masked token, connection verification, test notification).
- `custom_components/my_notifications/events.py` — `MyNotificationsEventManager` subscribing to real Home Assistant events and state changes with deduplication and unavailable-delay timers.
- `custom_components/my_notifications/button.py` — native `ButtonEntity` (`MyNotificationsTestButton`) for sending test notifications from the integration device page.
- `custom_components/my_notifications/__init__.py` — entry setup/unload, reload listener, platform forwarding, and `my_notifications.send_notification` service registration.

## Development & Testing

```bash
uv venv --python 3.13 .venv
uv pip install --python .venv/bin/python pytest-homeassistant-custom-component aiohttp pytest-asyncio
.venv/bin/pytest -v
```

## Rules

- No `.env` files, hardcoded URLs, or manual YAML configuration requirements.
- Never log or expose `api_token`.
- Never disable TLS verification.
- Keep code concise and dependency-free beyond Home Assistant core.
