# AstrBot 适配 WeChat WebOT 使用指南

[English](./guide.md) | 简体中文 · [返回 README](../README.zh.md)

本指南介绍如何配置与运行第三方插件 `astrbot-wechat-webot` 以接入 [WeChat WebOT](https://wechatwe.bot)。平台初始化、API Key 签发及完整的 `webot.stream.v1` 规范请参阅 [https://docs.wechatwe.bot](https://docs.wechatwe.bot)。

## 1. 前置条件

1. 在 [https://wechatwe.bot](https://wechatwe.bot) 拥有 WeChat WebOT 账号。
2. 已绑定的 `deviceId` 及在线的微信 `accountId`。
3. 已授权访问该设备与账号的 `apiKey`。
4. 运行 Python 3.11+ 的 AstrBot（或已安装 `websockets>=12` 与 `httpx>=0.27` 的本地环境）。

## 2. 云端模式与本地模式

| 模式 | `base_url` | 说明 |
| :--- | :--- | :--- |
| **云端模式** | `https://api.wechatwe.bot` | 默认值。推荐托管机器人通过 TLS（`wss://`）连接时使用。 |
| **本地模式** | `http://127.0.0.1:28781` | 连接本地 WeChat WebOT OpenAPI 端点（`ws://`）。 |

换取 ticket 始终发送以下请求：

```http
POST {base_url}/stream/v1/devices/{deviceId}/accounts/{urlEncodedAccountId}/connections/open
Authorization: Bearer {apiKey}
Content-Type: application/json
```

```json
{
  "consumerId": "astrbot-0123456789abcdef",
  "subscriptions": ["MESSAGE"],
  "clientMeta": {
    "name": "astrbot-wechat-webot",
    "version": "0.1.0"
  }
}
```

Ticket 为**一次性使用**。每次重连时，适配器都会在升级 WebSocket 连接前自动重新申请新的 ticket。

## 3. `consumerId` 规则

- 长度须为 16–64 个字符，且匹配 `^[A-Za-z0-9_-]{16,64}$`。
- 每个部署的 AstrBot 实例应使用**稳定**的 `consumerId`，以确保游标与独占机制按预期工作。
- **不要**在两个运行中的进程间为同一组 `deviceId`/`accountId` 共用相同的 `consumerId`；第二个进程会被服务端以 `409 StreamConsumerOccupied` 拒绝。
- 若将 `consumer_id` 留空，启动时会自动生成一个合法的 ID。

## 4. 私聊与 `@chatroom` 群聊规则

- **私聊消息（DM）**：转换为 `MessageType.FRIEND_MESSAGE`，`session_id` 设为发送者 ID。所有非自身发出的入站消息都会分发给 AstrBot。
- **群聊消息（`@chatroom`）**：转换为 `MessageType.GROUP_MESSAGE`，`group_id` 与 `session_id` 设为该 `@chatroom` ID。
  - 当 `group_require_mention` 为 `true`（默认）时，仅在满足以下任一条件时将群聊消息转发给 AstrBot：
    - 机器人的 `self_id` 出现在事件的提醒列表中，或
    - 文本包含 `@<self_nickname>`，或
    - 消息引用/回复了机器人发出的消息，或
    - 事件显式设置了 `mentionedSelf: true` / `isMentioned: true`。
  - 当 `group_require_mention` 为 `false` 时，转发所有非自身发出的群聊消息。
- **去重**：入站事件在内存中按 `eventId` 和 `serverId` 去重。
- **确认（`ack`）**：适配器**仅在**事件已交接至 AstrBot 事件队列后才发送 `ack`。

## 5. 出站与入站媒体

`WeChatWebotMessageEvent.send(message_chain)` 支持：

- **`Plain` + `At`**：合并为 `sendTextOnceOnDevice`（附带可选的 `mentions`）。
- **`Image`**：`uploadImageAssetOnDevice` -> `sendImageOnDevice` -> 轮询 `readImageOperationOnDevice`。
- **`Record`（语音）**：`uploadVoiceAssetOnDevice` -> `sendVoiceOnDevice` -> 轮询 `readVoiceOperationOnDevice`。
- **`Video`（视频）**：通过 `beginVideoAssetOnDevice` -> `appendVideoAssetChunkOnDevice`（`VIDEO` / 可选 `THUMBNAIL`）-> `completeVideoAssetOnDevice` 分片上传 -> `sendVideoOnDevice` -> 轮询 `readVideoOperationOnDevice`。
- **`File`（文件）**：通过 `beginFileAssetOnDevice` -> `appendFileAssetChunkOnDevice` -> `completeFileAssetOnDevice` 分片上传 -> `sendFileOnDevice` -> 轮询 `readFileOperationOnDevice`。

媒体载荷支持 `base64://...`、`data:...`、`file://...`、本地路径或 `http(s)://...` URL。

入站媒体可通过 `event.client` 上的辅助方法下载（读取 RPC 响应中的 `bodyBase64`）：

- `await event.client.download_chat_image(server_id)` -> `downloadChatImageFileOnDevice`
- `await event.client.download_chat_voice(server_id)` -> `downloadChatVoiceFileOnDevice`
- `await event.client.download_chat_video(server_id)` -> `downloadChatVideoFileOnDevice`
- `await event.client.download_chat_file(server_id)` -> `downloadChatFileFileOnDevice`

`event.client` 同时提供以下目录查询辅助 RPC：

- `query_saved_conversations()`
- `query_saved_contacts()`
- `query_saved_chatrooms()`
- `query_saved_chatroom_members(group_id)`
- `read_self_profile()`

## 6. 故障排查

### `401 Unauthorized`
- 检查 `api_key` 是否有效、未过期且首尾无多余空白字符。
- 确认 `base_url` 指向正确的环境（云端或本地）。
- 该错误属于**致命错误**（`retryable: false`）；在修正配置前，适配器会停止重连。

### `403 Forbidden`
- 该 `api_key` 无权访问所配置的 `device_id` / `account_id`。
- 请在 [WeChat WebOT](https://wechatwe.bot) 项目设置中检查 API Key 的权限范围。
- 该错误属于**致命错误**（`retryable: false`）。

### `409 StreamConsumerOccupied`
- 已有另一条活跃连接为同一组 `deviceId`/`accountId` 使用了相同的 `consumerId`。
- 请停止重复实例，或分配另一个匹配 `^[A-Za-z0-9_-]{16,64}$` 的 `consumer_id`。
- 该错误属于**致命错误**（`retryable: false`）；适配器会停止重连，避免争抢连接槽位。

### `UNKNOWN` / `MAY_HAVE_SENT`（`DeliveryUncertainError`）
- 当发送 RPC 返回 `202` 且状态为 `QUEUED` / `MAY_HAVE_SENT` / `UNKNOWN`，或请求中途断开时，适配器会使用**同一个 `operationId`** 轮询 `read*OperationOnDevice`。
- 适配器**绝不会**为结果不确定的发送生成新的 `operationId`，以防止重复发送微信消息。
- 若超过 `poll_max_attempts` 后操作仍未到达终态，会抛出 `DeliveryUncertainError`，其携带 `err.operation_id`、`err.state`、`err.peer` 与 `err.media_type`。
- 如需手动核查，请先调用 `event.client.request("readTextOperationOnDevice", path={"operationId": err.operation_id})`（或对应的媒体查询操作）确认状态，再决定是否手动重发。
