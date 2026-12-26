"""AstrBot platform adapter for WeChat WebOT (``webot.stream.v1``)."""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from typing import Any

from .compat import (
    AstrBotMessage,
    At,
    File,
    Image,
    MessageChain,
    MessageMember,
    MessageSession,
    MessageType,
    Plain,
    Platform,
    PlatformMetadata,
    Record,
    Reply,
    Video,
    logger,
    register_platform_adapter,
)
from .event import WeChatWebotMessageEvent, send_message_chain
from .stream_client import HelloInfo, StreamConfig, StreamFatalError, WebotStreamClient

DEFAULT_CONFIG_TMPL: dict[str, Any] = {
    "base_url": "https://api.wechatwe.bot",
    "api_key": "",
    "device_id": "",
    "account_id": "",
    "consumer_id": "",
    "group_require_mention": True,
    "subscriptions": ["MESSAGE"],
    "poll_interval_ms": 1500,
    "poll_max_attempts": 20,
}

_MAX_DEDUPE_ENTRIES = 10_000


def _first_str(data: dict[str, Any], *keys: str) -> str:
    for key in keys:
        val = data.get(key)
        if val is not None and str(val) != "":
            return str(val)
    return ""


def _extract_mentions(raw: dict[str, Any]) -> list[str]:
    for key in ("mentions", "mentionedUsers", "atUserList", "atUsers"):
        val = raw.get(key)
        if isinstance(val, list):
            result: list[str] = []
            for item in val:
                if isinstance(item, str) and item:
                    result.append(item)
                elif isinstance(item, dict):
                    uid = _first_str(item, "userId", "wxid", "id")
                    if uid:
                        result.append(uid)
            return result
    return []


@register_platform_adapter(
    "wechat_webot",
    "WeChat WebOT platform adapter (webot.stream.v1)",
    default_config_tmpl=DEFAULT_CONFIG_TMPL,
    adapter_display_name="WeChat WebOT",
)
class WeChatWebotPlatformAdapter(Platform):
    """Receives ``webot.stream.v1`` events and bridges them into AstrBot."""

    def __init__(
        self,
        platform_config: dict[str, Any],
        platform_settings: dict[str, Any] | None = None,
        event_queue: asyncio.Queue[Any] | None = None,
        *,
        stream_client: WebotStreamClient | None = None,
    ) -> None:
        super().__init__(platform_config, platform_settings, event_queue)
        self.config = dict(platform_config or {})
        self.settings = dict(platform_settings or {})
        self.group_require_mention = bool(self.config.get("group_require_mention", True))

        self.self_id: str = _first_str(self.config, "self_id", "account_id")
        self.self_nickname: str = _first_str(self.config, "self_nickname")
        self.fatal_error: StreamFatalError | None = None

        self._seen_keys: OrderedDict[str, None] = OrderedDict()
        self.client: WebotStreamClient = stream_client or self._build_client()

    def _build_client(self) -> WebotStreamClient:
        subscriptions = self.config.get("subscriptions") or ["MESSAGE"]
        if isinstance(subscriptions, str):
            subscriptions = [s.strip() for s in subscriptions.split(",") if s.strip()]
        stream_cfg = StreamConfig(
            base_url=str(self.config.get("base_url") or DEFAULT_CONFIG_TMPL["base_url"]),
            api_key=str(self.config.get("api_key") or ""),
            device_id=str(self.config.get("device_id") or ""),
            account_id=str(self.config.get("account_id") or ""),
            consumer_id=str(self.config.get("consumer_id") or ""),
            subscriptions=tuple(subscriptions),
            poll_interval_ms=int(self.config.get("poll_interval_ms", 1500)),
            poll_max_attempts=int(self.config.get("poll_max_attempts", 20)),
        )
        return WebotStreamClient(
            stream_cfg,
            on_event=self._on_stream_event,
            on_hello=self._on_hello,
            on_fatal_error=self._on_fatal_error,
        )

    def meta(self) -> PlatformMetadata:
        return PlatformMetadata(
            name="wechat_webot",
            description="WeChat WebOT platform adapter (webot.stream.v1)",
            id=str(self.config.get("id") or "wechat_webot"),
        )

    async def _on_hello(self, hello: HelloInfo) -> None:
        logger.info(
            f"WeChat WebOT stream ready: connectionId={hello.connection_id} "
            f"deviceId={hello.device_id} accountId={hello.account_id}"
        )
        try:
            profile = await self.client.read_self_profile()
            if profile:
                uid = _first_str(profile, "wxid", "userId", "id", "accountId")
                nick = _first_str(profile, "nickname", "nickName", "displayName", "name")
                if uid:
                    self.self_id = uid
                if nick:
                    self.self_nickname = nick
        except Exception as exc:
            logger.debug(f"Could not refresh self profile on hello: {exc}")

    async def _on_fatal_error(self, exc: StreamFatalError) -> None:
        self.fatal_error = exc
        logger.error(f"WeChat WebOT adapter stopped due to fatal error: {exc}")

    def _is_duplicate(self, raw: dict[str, Any]) -> bool:
        keys = [
            f"event:{val}"
            for val in (_first_str(raw, "eventId", "event_id"),)
            if val
        ] + [
            f"server:{val}"
            for val in (_first_str(raw, "serverId", "server_id", "msgId", "messageId"),)
            if val
        ]
        if not keys:
            return False
        if any(k in self._seen_keys for k in keys):
            return True
        for k in keys:
            self._seen_keys[k] = None
            while len(self._seen_keys) > _MAX_DEDUPE_ENTRIES:
                self._seen_keys.popitem(last=False)
        return False

    def _is_bot_mentioned_or_replied(
        self,
        raw: dict[str, Any],
        text: str,
        mentions: list[str],
    ) -> bool:
        if self.self_id and self.self_id in mentions:
            return True
        if raw.get("mentionedSelf") is True or raw.get("isMentioned") is True:
            return True
        if self.self_nickname and f"@{self.self_nickname}" in text:
            return True
        reply_obj = raw.get("reply") or raw.get("quote") or raw.get("quotedMessage")
        if isinstance(reply_obj, dict):
            if reply_obj.get("isSelf") is True or reply_obj.get("fromMe") is True:
                return True
            quoted_sender = _first_str(reply_obj, "senderId", "fromUser", "userId", "wxid")
            if self.self_id and quoted_sender == self.self_id:
                return True
        quoted_sender_top = _first_str(raw, "quotedSender", "replyToSenderId")
        if self.self_id and quoted_sender_top == self.self_id:
            return True
        return False

    def convert_event(self, raw: dict[str, Any]) -> AstrBotMessage | None:
        """Convert a single ``SYNC_EVENTS`` payload entry into an ``AstrBotMessage``."""
        payload = raw.get("message") if isinstance(raw.get("message"), dict) else raw
        merged = {**raw, **payload} if payload is not raw else raw

        if self._is_duplicate(merged):
            return None

        # Ignore self-authored / outbound echo messages.
        if (
            merged.get("isSelf") is True
            or merged.get("fromMe") is True
            or str(merged.get("direction") or "").upper() == "OUTBOUND"
        ):
            return None

        sender_id = _first_str(merged, "senderId", "fromUser", "fromUserName", "from", "authorId")
        if self.self_id and sender_id == self.self_id:
            return None

        chat_id = _first_str(merged, "roomId", "groupId", "chatId", "conversationId", "peer")
        is_group = bool(merged.get("isGroup")) or chat_id.endswith("@chatroom")
        group_id = chat_id if is_group else ""
        if not sender_id and not is_group:
            sender_id = chat_id

        text = _first_str(merged, "text", "content", "body")
        mentions = _extract_mentions(merged)

        if is_group and self.group_require_mention:
            if not self._is_bot_mentioned_or_replied(merged, text, mentions):
                return None

        sender_name = _first_str(merged, "senderName", "senderNickname", "nickName", "nickname")
        server_id = _first_str(merged, "serverId", "server_id", "msgId", "messageId", "eventId")
        msg_type_raw = str(merged.get("msgType") or merged.get("messageType") or merged.get("kind") or "TEXT").upper()

        components: list[Any] = []
        reply_obj = merged.get("reply") or merged.get("quote") or merged.get("quotedMessage")
        if isinstance(reply_obj, dict):
            components.append(
                Reply(
                    id=_first_str(reply_obj, "serverId", "messageId", "msgId", "id"),
                    message_str=_first_str(reply_obj, "text", "content"),
                    sender_id=_first_str(reply_obj, "senderId", "fromUser", "userId"),
                    sender_nickname=_first_str(reply_obj, "senderName", "senderNickname", "nickname"),
                )
            )
        for uid in mentions:
            components.append(At(qq=uid))

        if msg_type_raw in ("IMAGE", "IMG", "PHOTO"):
            components.append(Image(file=_first_str(merged, "url", "filePath"), url=_first_str(merged, "url")))
        elif msg_type_raw in ("VOICE", "AUDIO", "RECORD"):
            components.append(Record(file=_first_str(merged, "url", "filePath"), url=_first_str(merged, "url")))
        elif msg_type_raw == "VIDEO":
            components.append(Video(file=_first_str(merged, "url", "filePath"), url=_first_str(merged, "url")))
        elif msg_type_raw in ("FILE", "DOCUMENT", "ATTACHMENT"):
            components.append(
                File(
                    name=_first_str(merged, "fileName", "name") or "attachment.bin",
                    file=_first_str(merged, "url", "filePath"),
                    url=_first_str(merged, "url"),
                )
            )

        if text:
            components.append(Plain(text=text))

        abm = AstrBotMessage()
        abm.type = MessageType.GROUP_MESSAGE if is_group else MessageType.FRIEND_MESSAGE
        abm.self_id = self.self_id
        abm.group_id = group_id
        abm.session_id = group_id if is_group else (sender_id or chat_id)
        abm.message_id = server_id
        abm.sender = MessageMember(user_id=sender_id or abm.session_id, nickname=sender_name)
        abm.message = components
        abm.message_str = text
        abm.raw_message = merged
        ts = merged.get("timestamp")
        abm.timestamp = int(ts) if isinstance(ts, (int, float)) else int(time.time())
        return abm

    async def _on_stream_event(self, frame: dict[str, Any]) -> bool:
        """Process a ``SYNC_EVENTS`` delivery and commit events before acking."""
        events = frame.get("events")
        if not isinstance(events, list):
            return True
        for raw_event in events:
            if not isinstance(raw_event, dict):
                continue
            abm = self.convert_event(raw_event)
            if abm is None:
                continue
            peer = abm.group_id or abm.session_id
            msg_event = WeChatWebotMessageEvent(
                message_str=abm.message_str,
                message_obj=abm,
                platform_meta=self.meta(),
                session_id=abm.session_id,
                client=self.client,
                peer=peer,
            )
            self.commit_event(msg_event)
        return True

    async def run(self) -> None:
        """Start the ``webot.stream.v1`` event loop until terminated or fatal error."""
        await self.client.run()

    async def send_by_session(
        self,
        session: MessageSession,
        message_chain: MessageChain,
    ) -> list[dict[str, Any]]:
        """Send an outbound ``MessageChain`` directly to a session peer."""
        return await send_message_chain(self.client, session.session_id, message_chain)

    async def terminate(self) -> None:
        """Cleanly close the underlying ``WebotStreamClient``."""
        await self.client.close()
