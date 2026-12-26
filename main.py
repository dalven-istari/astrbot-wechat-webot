"""AstrBot plugin entrypoint for ``astrbot_plugin_wechat_webot``."""

from __future__ import annotations

from wechat_webot_adapter import (
    WeChatWebotMessageEvent,
    WeChatWebotPlatformAdapter,
)
from wechat_webot_adapter.compat import Context, Star, logger, register

__all__ = [
    "WeChatWebotMessageEvent",
    "WeChatWebotPlatformAdapter",
    "WeChatWebotPlugin",
]


@register(
    "astrbot_plugin_wechat_webot",
    "Dalven Istari",
    "AstrBot platform adapter for WeChat WebOT (webot.stream.v1).",
    "0.1.0",
    "https://github.com/dalven-istari/astrbot-wechat-webot",
)
class WeChatWebotPlugin(Star):
    """Registers the ``wechat_webot`` platform adapter with AstrBot."""

    def __init__(self, context: Context | None = None) -> None:
        super().__init__(context)
        logger.info("Loaded astrbot_plugin_wechat_webot (platform: wechat_webot)")
