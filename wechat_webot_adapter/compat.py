"""Compatibility layer for running inside AstrBot or standalone in tests.

When AstrBot is installed, real types and decorators are imported directly from
``astrbot.api.*``. When AstrBot is not installed (for example, during unit tests
or standalone scripts), lightweight typed stubs with matching signatures are used.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable

IS_ASTRBOT_RUNTIME = False

# Registry populated by the standalone fallback decorator (also useful for inspection).
ADAPTER_REGISTRY: dict[str, dict[str, Any]] = {}

try:
    from astrbot.api import logger as _astrbot_logger  # type: ignore[import-not-found]
    from astrbot.api.event import (  # type: ignore[import-not-found]
        AstrMessageEvent as _AstrMessageEvent,
        MessageChain as _MessageChain,
    )
    from astrbot.api.message_components import (  # type: ignore[import-not-found]
        At as _At,
        File as _File,
        Image as _Image,
        Plain as _Plain,
        Record as _Record,
        Reply as _Reply,
        Video as _Video,
    )
    from astrbot.api.platform import (  # type: ignore[import-not-found]
        AstrBotMessage as _AstrBotMessage,
        MessageMember as _MessageMember,
        MessageSession as _MessageSession,
        MessageType as _MessageType,
        Platform as _Platform,
        PlatformMetadata as _PlatformMetadata,
        register_platform_adapter as _register_platform_adapter,
    )

    IS_ASTRBOT_RUNTIME = True
    logger = _astrbot_logger
    Platform = _Platform
    AstrMessageEvent = _AstrMessageEvent
    PlatformMetadata = _PlatformMetadata
    MessageType = _MessageType
    AstrBotMessage = _AstrBotMessage
    MessageMember = _MessageMember
    MessageSession = _MessageSession
    register_platform_adapter = _register_platform_adapter
    MessageChain = _MessageChain
    Plain = _Plain
    Image = _Image
    Record = _Record
    Video = _Video
    File = _File
    At = _At
    Reply = _Reply

except ImportError:
    logger = logging.getLogger("astrbot_wechat_webot")

    class MessageType(str, Enum):  # type: ignore[no-redef]
        FRIEND_MESSAGE = "FriendMessage"
        GROUP_MESSAGE = "GroupMessage"
        OTHER_MESSAGE = "OtherMessage"

    @dataclass
    class PlatformMetadata:  # type: ignore[no-redef]
        name: str
        description: str
        id: str = ""
        support_streaming_message: bool = False

    @dataclass
    class MessageMember:  # type: ignore[no-redef]
        user_id: str
        nickname: str = ""

    @dataclass
    class MessageSession:  # type: ignore[no-redef]
        platform_name: str
        message_type: MessageType
        session_id: str

    @dataclass
    class BaseMessageComponent:
        type: str = ""

    @dataclass
    class Plain(BaseMessageComponent):  # type: ignore[no-redef]
        text: str = ""
        type: str = field(default="Plain", init=False)

    @dataclass
    class Image(BaseMessageComponent):  # type: ignore[no-redef]
        file: str = ""
        url: str = ""
        type: str = field(default="Image", init=False)

        @classmethod
        def fromBytes(cls, data: bytes) -> "Image":
            import base64

            encoded = base64.b64encode(data).decode("ascii")
            return cls(file=f"base64://{encoded}")

    @dataclass
    class Record(BaseMessageComponent):  # type: ignore[no-redef]
        file: str = ""
        url: str = ""
        duration: int = 0
        type: str = field(default="Record", init=False)

    @dataclass
    class Video(BaseMessageComponent):  # type: ignore[no-redef]
        file: str = ""
        url: str = ""
        path: str = ""
        cover: str = ""
        duration: int = 0
        type: str = field(default="Video", init=False)

    @dataclass
    class File(BaseMessageComponent):  # type: ignore[no-redef]
        name: str = ""
        file: str = ""
        url: str = ""
        type: str = field(default="File", init=False)

    @dataclass
    class At(BaseMessageComponent):  # type: ignore[no-redef]
        qq: str = ""
        name: str = ""
        type: str = field(default="At", init=False)

    @dataclass
    class Reply(BaseMessageComponent):  # type: ignore[no-redef]
        id: str = ""
        message_str: str = ""
        sender_id: str = ""
        sender_nickname: str = ""
        type: str = field(default="Reply", init=False)

    @dataclass
    class MessageChain:  # type: ignore[no-redef]
        chain: list[Any] = field(default_factory=list)

        def message(self, text: str) -> "MessageChain":
            self.chain.append(Plain(text=text))
            return self

        def get_plain_text(self) -> str:
            return "".join(
                c.text for c in self.chain if isinstance(c, Plain) or getattr(c, "type", "") == "Plain"
            )

    @dataclass
    class AstrBotMessage:  # type: ignore[no-redef]
        type: MessageType = MessageType.FRIEND_MESSAGE
        self_id: str = ""
        session_id: str = ""
        message_id: str = ""
        group_id: str = ""
        sender: MessageMember | None = None
        message: list[Any] = field(default_factory=list)
        message_str: str = ""
        raw_message: Any = None
        timestamp: int = 0

    class AstrMessageEvent:  # type: ignore[no-redef]
        def __init__(
            self,
            message_str: str,
            message_obj: AstrBotMessage,
            platform_meta: PlatformMetadata,
            session_id: str,
        ) -> None:
            self.message_str = message_str
            self.message_obj = message_obj
            self.platform_meta = platform_meta
            self.session_id = session_id

        def get_sender_id(self) -> str:
            return self.message_obj.sender.user_id if self.message_obj.sender else ""

        def get_sender_name(self) -> str:
            return self.message_obj.sender.nickname if self.message_obj.sender else ""

        def get_group_id(self) -> str:
            return self.message_obj.group_id

        def get_message_str(self) -> str:
            return self.message_str

        def get_message_type(self) -> MessageType:
            return self.message_obj.type

        async def send(self, message: MessageChain) -> Any:
            raise NotImplementedError

    class Platform:  # type: ignore[no-redef]
        def __init__(
            self,
            platform_config: dict[str, Any] | None = None,
            platform_settings: dict[str, Any] | None = None,
            event_queue: asyncio.Queue[Any] | None = None,
        ) -> None:
            self.config = platform_config or {}
            self.settings = platform_settings or {}
            self._event_queue: asyncio.Queue[Any] = event_queue if event_queue is not None else asyncio.Queue()

        def meta(self) -> PlatformMetadata:
            raise NotImplementedError

        async def run(self) -> Any:
            raise NotImplementedError

        def commit_event(self, event: AstrMessageEvent) -> None:
            self._event_queue.put_nowait(event)

        async def send_by_session(self, session: MessageSession, message_chain: MessageChain) -> Any:
            return None

        async def terminate(self) -> None:
            return None

    def register_platform_adapter(  # type: ignore[no-redef]
        adapter_name: str,
        desc: str,
        default_config_tmpl: dict[str, Any] | None = None,
        adapter_display_name: str | None = None,
        support_streaming_message: bool = False,
        **kwargs: Any,
    ) -> Callable[[type], type]:
        def decorator(cls: type) -> type:
            ADAPTER_REGISTRY[adapter_name] = {
                "name": adapter_name,
                "desc": desc,
                "default_config_tmpl": default_config_tmpl or {},
                "adapter_display_name": adapter_display_name or adapter_name,
                "support_streaming_message": support_streaming_message,
                "cls": cls,
                "extra": kwargs,
            }
            return cls

        return decorator


try:
    from astrbot.api.star import Context as _Context, Star as _Star, register as _register  # type: ignore[import-not-found]

    Context = _Context
    Star = _Star
    register = _register
except ImportError:

    class Context:  # type: ignore[no-redef]
        pass

    class Star:  # type: ignore[no-redef]
        def __init__(self, context: Any = None) -> None:
            self.context = context

        async def terminate(self) -> None:
            pass

    def register(name: str, author: str, desc: str, version: str, repo: str = "") -> Callable[[type], type]:  # type: ignore[no-redef]
        def decorator(cls: type) -> type:
            cls._astrbot_plugin_meta = {
                "name": name,
                "author": author,
                "desc": desc,
                "version": version,
                "repo": repo,
            }
            return cls

        return decorator


__all__ = [
    "ADAPTER_REGISTRY",
    "IS_ASTRBOT_RUNTIME",
    "AstrBotMessage",
    "AstrMessageEvent",
    "At",
    "Context",
    "File",
    "Image",
    "MessageChain",
    "MessageMember",
    "MessageSession",
    "MessageType",
    "Plain",
    "Platform",
    "PlatformMetadata",
    "Record",
    "Reply",
    "Star",
    "Video",
    "logger",
    "register",
    "register_platform_adapter",
]
