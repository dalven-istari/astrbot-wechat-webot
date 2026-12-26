"""AstrBot platform adapter plugin package for WeChat WebOT."""

from .adapter import DEFAULT_CONFIG_TMPL, WeChatWebotPlatformAdapter
from .event import WeChatWebotMessageEvent, send_message_chain
from .stream_client import (
    DeliveryUncertainError,
    HelloInfo,
    PROTOCOL_NAME,
    RpcError,
    RpcResponse,
    StreamConfig,
    StreamError,
    StreamFatalError,
    TicketInfo,
    WebotStreamClient,
    generate_consumer_id,
    validate_consumer_id,
)

__all__ = [
    "DEFAULT_CONFIG_TMPL",
    "DeliveryUncertainError",
    "HelloInfo",
    "PROTOCOL_NAME",
    "RpcError",
    "RpcResponse",
    "StreamConfig",
    "StreamError",
    "StreamFatalError",
    "TicketInfo",
    "WeChatWebotMessageEvent",
    "WeChatWebotPlatformAdapter",
    "WebotStreamClient",
    "generate_consumer_id",
    "send_message_chain",
    "validate_consumer_id",
]

__version__ = "0.1.0"
