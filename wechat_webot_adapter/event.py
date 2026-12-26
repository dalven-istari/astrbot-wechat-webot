"""AstrBot message event implementation for WeChat WebOT."""

from __future__ import annotations

import base64
from pathlib import Path
from typing import Any
from urllib.parse import unquote_to_bytes

import httpx

from .compat import (
    AstrBotMessage,
    AstrMessageEvent,
    At,
    File,
    Image,
    MessageChain,
    Plain,
    PlatformMetadata,
    Record,
    Reply,
    Video,
)
from .stream_client import DeliveryUncertainError, WebotStreamClient

__all__ = ["DeliveryUncertainError", "WeChatWebotMessageEvent", "send_message_chain"]


async def _load_media_bytes(component: Any, *attr_names: str) -> bytes:
    """Resolve binary media bytes from an AstrBot component."""
    for attr in attr_names:
        value = getattr(component, attr, None)
        if not value:
            continue
        if isinstance(value, (bytes, bytearray)):
            return bytes(value)
        if isinstance(value, str):
            if value.startswith("base64://"):
                return base64.b64decode(value[len("base64://") :])
            if value.startswith("data:"):
                header, _, data_part = value.partition(",")
                if ";base64" in header:
                    return base64.b64decode(data_part)
                return unquote_to_bytes(data_part)
            if value.startswith("file://"):
                return Path(value[len("file://") :]).read_bytes()
            if value.startswith(("http://", "https://")):
                async with httpx.AsyncClient(timeout=30.0) as http:
                    resp = await http.get(value)
                    resp.raise_for_status()
                    return resp.content
            candidate = Path(value)
            if candidate.is_file():
                return candidate.read_bytes()
            # Fallback: accept raw base64 strings if passed directly
            try:
                return base64.b64decode(value, validate=True)
            except Exception as exc:
                raise ValueError(f"Unable to load media from {value!r}") from exc
    raise ValueError(f"Media component {type(component).__name__} has no readable payload")


def _extract_file_name(component: File) -> str:
    name = getattr(component, "name", "") or ""
    if name:
        return str(name)
    file_ref = getattr(component, "file", "") or getattr(component, "url", "") or ""
    if file_ref and not str(file_ref).startswith(("base64://", "data:")):
        return Path(str(file_ref).split("?", 1)[0]).name or "attachment.bin"
    return "attachment.bin"


def _is_component(component: Any, cls: type, type_name: str) -> bool:
    return isinstance(component, cls) or getattr(component, "type", "") == type_name


async def send_message_chain(
    client: WebotStreamClient,
    peer: str,
    message_chain: MessageChain,
) -> list[dict[str, Any]]:
    """Send an AstrBot ``MessageChain`` to ``peer`` via ``WebotStreamClient``."""
    results: list[dict[str, Any]] = []
    text_parts: list[str] = []
    mentions: list[str] = []

    async def flush_text() -> None:
        nonlocal text_parts, mentions
        if not text_parts and not mentions:
            return
        combined = "".join(text_parts).strip() if mentions else "".join(text_parts)
        text_parts = []
        current_mentions = mentions
        mentions = []
        if combined or current_mentions:
            res = await client.send_text(
                peer,
                combined,
                mentions=current_mentions or None,
            )
            results.append(res)

    for component in getattr(message_chain, "chain", []):
        if _is_component(component, Reply, "Reply"):
            continue
        if _is_component(component, Plain, "Plain"):
            text_parts.append(str(getattr(component, "text", "")))
        elif _is_component(component, At, "At"):
            target = str(getattr(component, "qq", "") or "")
            name = str(getattr(component, "name", "") or "")
            if target:
                mentions.append(target)
            label = f"@{name or target}" if (name or target) else ""
            if label and not (text_parts and text_parts[-1].rstrip().endswith(label)):
                text_parts.append(f"{label} ")
        elif _is_component(component, Image, "Image"):
            await flush_text()
            data = await _load_media_bytes(component, "file", "url", "path")
            results.append(await client.send_image(peer, data))
        elif _is_component(component, Record, "Record"):
            await flush_text()
            data = await _load_media_bytes(component, "file", "url", "path")
            duration_sec = getattr(component, "duration", 0) or 0
            duration_ms = int(getattr(component, "duration_ms", 0) or duration_sec * 1000)
            results.append(await client.send_voice(peer, data, duration_ms=duration_ms))
        elif _is_component(component, Video, "Video"):
            await flush_text()
            data = await _load_media_bytes(component, "file", "path", "url")
            thumb = b""
            cover_ref = getattr(component, "cover", None) or getattr(component, "thumbnail", None)
            if cover_ref:
                thumb = await _load_media_bytes(component, "cover", "thumbnail")
            duration_sec = getattr(component, "duration", 0) or 0
            duration_ms = int(getattr(component, "duration_ms", 0) or duration_sec * 1000)
            results.append(
                await client.send_video(peer, data, thumb, duration_ms=duration_ms)
            )
        elif _is_component(component, File, "File"):
            await flush_text()
            data = await _load_media_bytes(component, "file", "path", "url")
            name = _extract_file_name(component)
            results.append(await client.send_file(peer, name, data))

    await flush_text()
    return results


class WeChatWebotMessageEvent(AstrMessageEvent):
    """AstrBot message event backed by a ``webot.stream.v1`` connection."""

    def __init__(
        self,
        message_str: str,
        message_obj: AstrBotMessage,
        platform_meta: PlatformMetadata,
        session_id: str,
        client: WebotStreamClient,
        peer: str | None = None,
    ) -> None:
        super().__init__(message_str, message_obj, platform_meta, session_id)
        self.client = client
        self.peer = peer or message_obj.group_id or session_id

    async def send(self, message: MessageChain) -> list[dict[str, Any]]:
        """Send a reply chain to this event's WeChat peer or ``@chatroom``.

        Raises :class:`DeliveryUncertainError` if a send operation stays in an
        uncertain state (such as ``UNKNOWN`` or ``MAY_HAVE_SENT``) after polling.
        """
        return await send_message_chain(self.client, self.peer, message)
