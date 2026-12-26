# astrbot-wechat-webot

English | [简体中文](./README.zh.md)

Third-party [AstrBot](https://github.com/AstrBotDevs/AstrBot) platform adapter plugin for [WeChat WebOT](https://wechatwe.bot) built on the public `webot.stream.v1` WebSocket + RPC protocol.

> Official documentation: [https://docs.wechatwe.bot](https://docs.wechatwe.bot)
> Platform homepage: [https://wechatwe.bot](https://wechatwe.bot)

## Features

- **Two-step `webot.stream.v1` transport**:
  1. HTTP `POST` one-time ticket exchange (`Authorization: Bearer <apiKey>`).
  2. WebSocket upgrade with `Sec-WebSocket-Protocol: webot.stream.v1` and `X-Webot-Stream-Ticket`.
- **Reliable event delivery**: Handles `hello`, `ping`/`pong`, `event` -> durable handoff -> `ack` -> `acked`, and deduplication by `eventId` / `serverId`.
- **Safe outbound retries**: Uses `operationId` polling on `QUEUED` / `MAY_HAVE_SENT` / `UNKNOWN` states without ever generating a duplicate `operationId`. Raises `DeliveryUncertainError` if delivery remains uncertain after max attempts.
- **Full media support**:
  - Outbound: Text, `@mention`, Image, Voice (`Record`), Video (chunked upload with optional thumbnail), and File (chunked upload).
  - Inbound: DM & `@chatroom` group messages, `@mention` and reply gating (`group_require_mention`), quote (`Reply`) mapping, and media download RPC helpers.
- **Smart reconnect**: Re-runs ticket exchange with exponential backoff + jitter (or server `retryAfterMs`) on retryable drops, and stops immediately on fatal errors (`401`, `403`, `409 StreamConsumerOccupied`).
- **Cloud & Local modes**: Connects to `https://api.wechatwe.bot` (Cloud) or `http://127.0.0.1:28781` (Local).
- **Standalone testability**: Gracefully falls back to typed compatibility stubs when run outside AstrBot.

## Installation

### Inside AstrBot

Clone or place this repository inside AstrBot's plugins directory (`data/plugins/astrbot-wechat-webot`), install dependencies (`websockets>=12`, `httpx>=0.27`), and restart AstrBot. Then add the `wechat_webot` platform adapter in the AstrBot WebUI.

### Local Development & Testing

```bash
uv venv
uv pip install -e ".[dev]"
uv run pytest -v
```

## Configuration

| Field | Default | Description |
| :--- | :--- | :--- |
| `base_url` | `https://api.wechatwe.bot` | WeChat WebOT API base URL (`https://api.wechatwe.bot` or `http://127.0.0.1:28781`) |
| `api_key` | `""` | API key for Bearer ticket exchange |
| `device_id` | `""` | Target `deviceId` |
| `account_id` | `""` | Bound WeChat `accountId` |
| `consumer_id` | `""` | Stable consumer ID (`^[A-Za-z0-9_-]{16,64}$`); auto-generated if empty |
| `group_require_mention` | `true` | Require `@mention` or reply to the bot in `@chatroom` groups |
| `subscriptions` | `["MESSAGE"]` | Stream subscription topics |
| `poll_interval_ms` | `1500` | Poll interval for async send operations |
| `poll_max_attempts` | `20` | Max poll attempts before raising `DeliveryUncertainError` |

See [docs/guide.md](./docs/guide.md) for setup guides, DM/group rules, media RPCs, and troubleshooting (`401`, `403`, `409`, `UNKNOWN`).

## License

MIT License — Copyright (c) 2026 Dalven Istari.
