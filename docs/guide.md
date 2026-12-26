# WeChat WebOT Adapter Guide for AstrBot

English | [简体中文](./guide.zh.md) · [Back to README](../README.md)

This guide covers configuring and operating the third-party `astrbot-wechat-webot` plugin with [WeChat WebOT](https://wechatwe.bot). For platform setup, API key issuance, and the full `webot.stream.v1` specification, see [https://docs.wechatwe.bot](https://docs.wechatwe.bot).

## 1. Prerequisites

1. A WeChat WebOT account at [https://wechatwe.bot](https://wechatwe.bot).
2. A bound `deviceId` and online WeChat `accountId`.
3. An `apiKey` authorized for that device/account.
4. AstrBot with Python 3.11+ (or a local environment running `websockets>=12` and `httpx>=0.27`).

## 2. Cloud vs. Local Mode

| Mode | `base_url` | Notes |
| :--- | :--- | :--- |
| **Cloud** | `https://api.wechatwe.bot` | Default. Recommended for hosted bots connecting over TLS (`wss://`). |
| **Local** | `http://127.0.0.1:28781` | Connects to a local WeChat WebOT OpenAPI endpoint (`ws://`). |

Ticket exchange always sends:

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

Tickets are **one-time use**. Whenever the adapter reconnects, it automatically requests a fresh ticket before upgrading the WebSocket connection.

## 3. `consumerId` Rules

- Must be 16–64 characters matching `^[A-Za-z0-9_-]{16,64}$`.
- Use a **stable** `consumerId` per deployed AstrBot instance so cursors and exclusivity work predictably.
- Do **not** share the same `consumerId` across two running processes for the same `deviceId`/`accountId`; the second process will be rejected with `409 StreamConsumerOccupied`.
- Leaving `consumer_id` empty auto-generates a valid ID on startup.

## 4. Direct Messages & `@chatroom` Group Rules

- **Direct Messages (DM)**: Converted to `MessageType.FRIEND_MESSAGE` with `session_id` set to the sender's ID. All non-self inbound messages are dispatched to AstrBot.
- **Group Messages (`@chatroom`)**: Converted to `MessageType.GROUP_MESSAGE` with `group_id` and `session_id` set to the `@chatroom` ID.
  - When `group_require_mention` is `true` (default), a group message is forwarded to AstrBot only if:
    - the bot's `self_id` is present in the event's mention list, OR
    - the text mentions `@<self_nickname>`, OR
    - the message quotes/replies to a message authored by the bot, OR
    - the event explicitly sets `mentionedSelf: true` / `isMentioned: true`.
  - When `group_require_mention` is `false`, all non-self group messages are forwarded.
- **Deduplication**: Inbound events are deduplicated in memory by `eventId` and `serverId`.
- **Acknowledgment**: The adapter sends `ack` **only after** events are handed off to AstrBot's event queue.

## 5. Outbound & Inbound Media

`WeChatWebotMessageEvent.send(message_chain)` supports:

- **`Plain` + `At`**: Coalesced into `sendTextOnceOnDevice` with optional `mentions`.
- **`Image`**: `uploadImageAssetOnDevice` -> `sendImageOnDevice` -> poll `readImageOperationOnDevice`.
- **`Record` (Voice)**: `uploadVoiceAssetOnDevice` -> `sendVoiceOnDevice` -> poll `readVoiceOperationOnDevice`.
- **`Video`**: Chunked upload via `beginVideoAssetOnDevice` -> `appendVideoAssetChunkOnDevice` (`VIDEO` / optional `THUMBNAIL`) -> `completeVideoAssetOnDevice` -> `sendVideoOnDevice` -> poll `readVideoOperationOnDevice`.
- **`File`**: Chunked upload via `beginFileAssetOnDevice` -> `appendFileAssetChunkOnDevice` -> `completeFileAssetOnDevice` -> `sendFileOnDevice` -> poll `readFileOperationOnDevice`.

Media payloads may be passed as `base64://...`, `data:...`, `file://...`, local paths, or `http(s)://...` URLs.

For inbound media, use the helper methods on `event.client` (reading `bodyBase64` from the RPC response):

- `await event.client.download_chat_image(server_id)` -> `downloadChatImageFileOnDevice`
- `await event.client.download_chat_voice(server_id)` -> `downloadChatVoiceFileOnDevice`
- `await event.client.download_chat_video(server_id)` -> `downloadChatVideoFileOnDevice`
- `await event.client.download_chat_file(server_id)` -> `downloadChatFileFileOnDevice`

Directory helper RPCs are also available on `event.client`:

- `query_saved_conversations()`
- `query_saved_contacts()`
- `query_saved_chatrooms()`
- `query_saved_chatroom_members(group_id)`
- `read_self_profile()`

## 6. Troubleshooting

### `401 Unauthorized`
- Verify `api_key` is valid, not expired, and has no leading/trailing whitespace.
- Confirm you are targeting the right `base_url` (Cloud vs. Local).
- This error is **fatal** (`retryable: false`); the adapter stops reconnecting until configuration is fixed.

### `403 Forbidden`
- The `api_key` does not have permission for the configured `device_id` / `account_id`.
- Check API key scopes in your [WeChat WebOT](https://wechatwe.bot) project settings.
- This error is **fatal** (`retryable: false`).

### `409 StreamConsumerOccupied`
- Another active connection is already using the same `consumerId` for this `deviceId`/`accountId`.
- Stop the duplicate instance or assign a distinct `consumer_id` matching `^[A-Za-z0-9_-]{16,64}$`.
- This error is **fatal** (`retryable: false`); the adapter stops reconnecting instead of fighting over the slot.

### `UNKNOWN` / `MAY_HAVE_SENT` (`DeliveryUncertainError`)
- When a send RPC returns `202` with `QUEUED` / `MAY_HAVE_SENT` / `UNKNOWN`, or drops mid-flight, the adapter polls `read*OperationOnDevice` using the **same `operationId`**.
- The adapter **never** generates a new `operationId` for an uncertain send, preventing duplicate WeChat messages.
- If the operation still has not reached a terminal state after `poll_max_attempts`, `DeliveryUncertainError` is raised carrying `err.operation_id`, `err.state`, `err.peer`, and `err.media_type`.
- If needed, re-query status using `event.client.request("readTextOperationOnDevice", path={"operationId": err.operation_id})` (or the corresponding media read operation) before deciding whether to resend manually.
