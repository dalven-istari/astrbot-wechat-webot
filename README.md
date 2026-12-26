# astrbot-wechat-webot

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

See [docs/guide.md](docs/guide.md) for setup guides, DM/group rules, media RPCs, and troubleshooting (`401`, `403`, `409`, `UNKNOWN`).

---

## 中文说明

`astrbot-wechat-webot` 是面向 [WeChat WebOT](https://wechatwe.bot) 的第三方 [AstrBot](https://github.com/AstrBotDevs/AstrBot) 平台适配器插件，基于公开的 `webot.stream.v1` 协议实现。

> 官方文档：[https://docs.wechatwe.bot](https://docs.wechatwe.bot)
> 产品主页：[https://wechatwe.bot](https://wechatwe.bot)

### 核心特性

- **两步式 `webot.stream.v1` 连接**：先通过 HTTP `POST` 使用 Bearer `apiKey` 换取一次性 ticket，再以子协议 `webot.stream.v1` 和请求头 `X-Webot-Stream-Ticket` 建立 WebSocket 连接。
- **可靠消息确认**：完整支持 `hello`、`ping`/`pong`、`event` -> 入队投递 -> `ack` -> `acked`，并按 `eventId` / `serverId` 去重。
- **安全发送重试**：发送处于 `QUEUED` / `MAY_HAVE_SENT` / `UNKNOWN` 时使用**同一个 `operationId`** 轮询状态，绝不重复生成新 ID；超过最大次数后抛出 `DeliveryUncertainError`。
- **完整媒体与群聊能力**：支持文本、`@` 提醒、引用回复、图片、语音、视频（分片上传）、文件（分片上传）以及群聊 `@`/引用触发门控。
- **智能重连与致命错误停机**：可重试断线时退避并使用新 ticket 重连；遇到 `401`/`403`/`409` 等不可重试错误时立即停止重连并暴露错误。
- **支持云端与本地模式**：可连接云端 `https://api.wechatwe.bot` 或本地 `http://127.0.0.1:28781`。

### 安装与测试

将仓库放入 AstrBot 的 `data/plugins/astrbot-wechat-webot` 目录并安装依赖即可使用。本地开发运行测试：

```bash
uv venv
uv pip install -e ".[dev]"
uv run pytest -v
```

完整配置、媒体说明及 `401` / `403` / `409` / `UNKNOWN` 排障指南请查阅 [docs/guide.md](docs/guide.md)。

## License

MIT License — Copyright (c) 2026 Dalven Istari.
