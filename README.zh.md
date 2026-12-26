# astrbot-wechat-webot

[English](./README.md) | 简体中文

面向 [WeChat WebOT](https://wechatwe.bot) 的第三方 [AstrBot](https://github.com/AstrBotDevs/AstrBot) 平台适配器插件，基于公开的 `webot.stream.v1` WebSocket + RPC 协议实现。

> 官方文档：[https://docs.wechatwe.bot](https://docs.wechatwe.bot)
> 平台主页：[https://wechatwe.bot](https://wechatwe.bot)

## 核心特性

- **两步式 `webot.stream.v1` 传输**：
  1. HTTP `POST` 换取一次性 ticket（`Authorization: Bearer <apiKey>`）。
  2. 使用子协议 `Sec-WebSocket-Protocol: webot.stream.v1` 与请求头 `X-Webot-Stream-Ticket` 升级为 WebSocket 连接。
- **可靠事件投递**：完整处理 `hello`、`ping`/`pong`、`event` -> 持久交接 -> `ack` -> `acked`，并按 `eventId` / `serverId` 去重。
- **安全出站重试**：发送处于 `QUEUED` / `MAY_HAVE_SENT` / `UNKNOWN` 状态时使用**同一个 `operationId`** 轮询状态，绝不重复生成 `operationId`；超过最大轮询次数后投递仍不确定时抛出 `DeliveryUncertainError`。
- **完整媒体支持**：
  - 出站：文本、`@` 提醒、图片、语音（`Record`）、视频（分片上传，可选缩略图）与文件（分片上传）。
  - 入站：私聊与 `@chatroom` 群聊消息、`@` 与引用触发门控（`group_require_mention`）、引用回复（`Reply`）映射以及媒体下载 RPC 辅助方法。
- **智能重连**：可重试断线时重新换取 ticket，并按指数退避 + 抖动（或服务端返回的 `retryAfterMs`）重连；遇到致命错误（`401`、`403`、`409 StreamConsumerOccupied`）时立即停止重连。
- **云端与本地模式**：支持连接 `https://api.wechatwe.bot`（云端）或 `http://127.0.0.1:28781`（本地）。
- **独立可测性**：在 AstrBot 之外运行时自动回退至带类型标注的兼容桩。

## 安装

### 在 AstrBot 中安装

将本仓库克隆或放置到 AstrBot 插件目录（`data/plugins/astrbot-wechat-webot`），安装依赖（`websockets>=12`、`httpx>=0.27`）并重启 AstrBot。随后在 AstrBot WebUI 中添加 `wechat_webot` 平台适配器。

### 本地开发与测试

```bash
uv venv
uv pip install -e ".[dev]"
uv run pytest -v
```

## 配置项

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `base_url` | `https://api.wechatwe.bot` | WeChat WebOT API 基础地址（`https://api.wechatwe.bot` 或 `http://127.0.0.1:28781`） |
| `api_key` | `""` | 用于 Bearer 换取 ticket 的 API Key |
| `device_id` | `""` | 目标 `deviceId` |
| `account_id` | `""` | 已绑定的微信 `accountId` |
| `consumer_id` | `""` | 稳定的消费者 ID（`^[A-Za-z0-9_-]{16,64}$`）；留空时自动生成 |
| `group_require_mention` | `true` | 在 `@chatroom` 群聊中是否要求 `@` 或引用回复机器人 |
| `subscriptions` | `["MESSAGE"]` | 流订阅主题列表 |
| `poll_interval_ms` | `1500` | 异步发送操作的轮询间隔（毫秒） |
| `poll_max_attempts` | `20` | 抛出 `DeliveryUncertainError` 前的最大轮询次数 |

完整安装指南、私聊与群聊规则、媒体 RPC 及故障排查（`401`、`403`、`409`、`UNKNOWN`）请参阅 [docs/guide.zh.md](./docs/guide.zh.md)。

## 许可证

MIT License — Copyright (c) 2026 Dalven Istari.
