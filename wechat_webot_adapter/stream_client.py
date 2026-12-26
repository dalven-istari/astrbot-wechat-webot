"""Async client for the public WeChat WebOT ``webot.stream.v1`` protocol.

Implements:
1. HTTP POST one-time ticket exchange.
2. WebSocket upgrade with ``Sec-WebSocket-Protocol: webot.stream.v1`` and
   ``X-Webot-Stream-Ticket``.
3. Strict outbound frame serialization (no extra fields).
4. ``hello``, ``ping``/``pong``, ``event`` -> durable handoff -> ``ack`` -> ``acked``.
5. Request/response RPC multiplexing with ``operationId`` polling for send
   operations so ``UNKNOWN`` / ``MAY_HAVE_SENT`` never triggers duplicate sends.
6. Automatic reconnect with fresh ticket on retryable drops/close/error frames,
   and immediate fatal stop on non-retryable errors (e.g., 401/403/409).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import json
import random
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable
from urllib.parse import quote

import httpx
import websockets

from .compat import logger

PROTOCOL_NAME = "webot.stream.v1"
CLIENT_NAME = "astrbot-wechat-webot"
CLIENT_VERSION = "0.1.0"
CONSUMER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")

_PENDING_OP_STATES = frozenset({"QUEUED", "MAY_HAVE_SENT", "UNKNOWN", "PENDING", "IN_PROGRESS", "SENDING"})
_SUCCESS_OP_STATES = frozenset({"SENT", "SUCCEEDED", "SUCCESS", "DELIVERED", "COMPLETED"})
_FAILURE_OP_STATES = frozenset({"FAILED", "REJECTED", "CANCELLED", "CANCELED", "ERROR"})
_FATAL_HTTP_STATUSES = frozenset({400, 401, 403, 404, 409, 422})


class StreamError(Exception):
    """Base error for ``webot.stream.v1`` transport and protocol failures."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "StreamError",
        status: int | None = None,
        retryable: bool = True,
        request_id: str | None = None,
        detail: str | None = None,
        retry_after_ms: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.request_id = request_id
        self.detail = detail
        self.retry_after_ms = retry_after_ms


class StreamFatalError(StreamError):
    """Non-retryable stream error (e.g., 401, 403, or 409 StreamConsumerOccupied)."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "StreamFatalError",
        status: int | None = None,
        request_id: str | None = None,
        detail: str | None = None,
    ) -> None:
        super().__init__(
            message,
            code=code,
            status=status,
            retryable=False,
            request_id=request_id,
            detail=detail,
        )


class RpcError(StreamError):
    """Error returned for an individual RPC request."""


class DeliveryUncertainError(RuntimeError):
    """Raised when a send operation remains uncertain after polling completes.

    Callers must NOT blindly re-send with a newly generated ``operationId``;
    instead inspect or re-poll using ``operation_id``.
    """

    def __init__(
        self,
        operation_id: str,
        state: str,
        peer: str,
        media_type: str = "text",
        detail: str | None = None,
    ) -> None:
        msg = (
            f"WeChat WebOT {media_type} send to {peer} remained in state "
            f"{state!r} for operationId={operation_id!r}."
        )
        if detail:
            msg = f"{msg} {detail}"
        super().__init__(msg)
        self.operation_id = operation_id
        self.state = state
        self.peer = peer
        self.media_type = media_type
        self.detail = detail


def generate_consumer_id(prefix: str = "astrbot-") -> str:
    """Generate a valid ``consumerId`` matching ``^[A-Za-z0-9_-]{16,64}$``."""
    safe_prefix = re.sub(r"[^A-Za-z0-9_-]", "-", prefix)[:24]
    raw = f"{safe_prefix}{uuid.uuid4().hex}"
    return raw[:64]


def validate_consumer_id(consumer_id: str) -> str:
    """Validate that ``consumer_id`` conforms to ``webot.stream.v1`` rules."""
    if not CONSUMER_ID_RE.match(consumer_id):
        raise ValueError(
            "consumer_id must be 16-64 characters matching ^[A-Za-z0-9_-]{16,64}$"
        )
    return consumer_id


@dataclass(slots=True)
class StreamConfig:
    """Configuration for :class:`WebotStreamClient`."""

    base_url: str
    api_key: str
    device_id: str
    account_id: str
    consumer_id: str = ""
    subscriptions: tuple[str, ...] = ("MESSAGE",)
    client_name: str = CLIENT_NAME
    client_version: str = CLIENT_VERSION
    poll_interval_ms: int = 1500
    poll_max_attempts: int = 20
    rpc_timeout_seconds: float = 30.0
    http_timeout_seconds: float = 15.0
    reconnect_base_seconds: float = 0.5
    reconnect_max_seconds: float = 30.0
    max_reconnect_attempts: int | None = None
    chunk_size_bytes: int = 262_144

    def __post_init__(self) -> None:
        self.base_url = self.base_url.rstrip("/")
        if not self.base_url:
            raise ValueError("base_url is required")
        if not self.api_key:
            raise ValueError("api_key is required")
        if not self.device_id:
            raise ValueError("device_id is required")
        if not self.account_id:
            raise ValueError("account_id is required")
        if not self.consumer_id:
            self.consumer_id = generate_consumer_id()
        validate_consumer_id(self.consumer_id)
        if not isinstance(self.subscriptions, tuple):
            self.subscriptions = tuple(self.subscriptions)
        if not self.subscriptions:
            self.subscriptions = ("MESSAGE",)
        if self.poll_interval_ms < 0:
            raise ValueError("poll_interval_ms must be >= 0")
        if self.poll_max_attempts < 1:
            raise ValueError("poll_max_attempts must be >= 1")
        if self.chunk_size_bytes < 1024:
            raise ValueError("chunk_size_bytes must be >= 1024")


@dataclass(slots=True)
class TicketInfo:
    """Response from the Step 1 HTTP ticket exchange endpoint."""

    endpoint: str
    ticket: str
    ticket_id: str
    expires_in: int
    heartbeat_seconds: int
    protocol: str


@dataclass(slots=True)
class HelloInfo:
    """Session parameters negotiated via the server ``hello`` frame."""

    connection_id: str
    device_id: str
    account_id: str
    consumer_id: str
    cursor: Any
    head_cursor: Any
    heartbeat_seconds: int
    max_in_flight_events: int
    max_frame_bytes: int


@dataclass(slots=True)
class RpcResponse:
    """Parsed ``response`` frame for an RPC request."""

    request_id: str
    operation_id: str
    status: int
    headers: dict[str, Any] = field(default_factory=dict)
    body: Any = None
    body_base64: str | None = None

    def json(self) -> Any:
        return self.body

    def body_bytes(self) -> bytes:
        if self.body_base64 is None:
            return b""
        return base64.b64decode(self.body_base64)


EventHandler = Callable[[dict[str, Any]], Awaitable[bool | None]]
HelloHandler = Callable[[HelloInfo], Awaitable[None]]
FatalHandler = Callable[[StreamFatalError], Awaitable[None]]


def _ws_header_kwarg() -> str:
    """Return the keyword argument name for custom WS handshake headers."""
    params = inspect.signature(websockets.connect).parameters
    if "additional_headers" in params:
        return "additional_headers"
    return "extra_headers"


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class WebotStreamClient:
    """Two-step async WebSocket + RPC client speaking ``webot.stream.v1``."""

    def __init__(
        self,
        config: StreamConfig,
        *,
        on_event: EventHandler | None = None,
        on_hello: HelloHandler | None = None,
        on_fatal_error: FatalHandler | None = None,
    ) -> None:
        self.config = config
        self._on_event = on_event
        self._on_hello = on_hello
        self._on_fatal_error = on_fatal_error

        self._ws: Any = None
        self._send_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._connected_event = asyncio.Event()
        self._hello: HelloInfo | None = None
        self._fatal_error: StreamFatalError | None = None

        self._pending_rpcs: dict[str, asyncio.Future[RpcResponse]] = {}
        self._pending_acks: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._last_pong_at: float = 0.0
        self._acked_count: int = 0
        self._ticket_exchange_count: int = 0
        self._reconnect_count: int = 0
        self._heartbeat_task: asyncio.Task[None] | None = None

    @property
    def hello_info(self) -> HelloInfo | None:
        return self._hello

    @property
    def connection_id(self) -> str | None:
        return self._hello.connection_id if self._hello else None

    @property
    def fatal_error(self) -> StreamFatalError | None:
        return self._fatal_error

    @property
    def acked_count(self) -> int:
        return self._acked_count

    @property
    def ticket_exchange_count(self) -> int:
        return self._ticket_exchange_count

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def is_connected(self) -> bool:
        return self._connected_event.is_set() and self._ws is not None

    async def wait_connected(self, timeout: float | None = 15.0) -> HelloInfo:
        """Wait until the ``hello`` handshake completes (or raise fatal error)."""
        if self._fatal_error is not None:
            raise self._fatal_error
        await asyncio.wait_for(self._connected_event.wait(), timeout=timeout)
        if self._fatal_error is not None:
            raise self._fatal_error
        assert self._hello is not None
        return self._hello

    # ------------------------------------------------------------------
    # Step 1: HTTP POST one-time ticket exchange
    # ------------------------------------------------------------------

    def _open_ticket_url(self) -> str:
        account_encoded = quote(self.config.account_id, safe="")
        return (
            f"{self.config.base_url}/stream/v1/devices/"
            f"{self.config.device_id}/accounts/{account_encoded}/connections/open"
        )

    async def open_ticket(self) -> TicketInfo:
        """Exchange the configured API key for a one-time WebSocket ticket."""
        url = self._open_ticket_url()
        headers = {
            "Authorization": f"Bearer {self.config.api_key}",
            "Content-Type": "application/json",
        }
        payload = {
            "consumerId": self.config.consumer_id,
            "subscriptions": list(self.config.subscriptions),
            "clientMeta": {
                "name": self.config.client_name,
                "version": self.config.client_version,
            },
        }
        self._ticket_exchange_count += 1
        try:
            async with httpx.AsyncClient(timeout=self.config.http_timeout_seconds) as http:
                resp = await http.post(url, headers=headers, json=payload)
        except httpx.HTTPError as exc:
            raise StreamError(
                f"Failed to exchange stream ticket: {exc}",
                code="TicketNetworkError",
                retryable=True,
                detail=str(exc),
            ) from exc

        data: dict[str, Any] = {}
        if resp.content:
            try:
                parsed = resp.json()
                if isinstance(parsed, dict):
                    data = parsed
            except ValueError:
                data = {}

        if resp.status_code != 200:
            code = str(data.get("code") or data.get("error") or f"HTTP_{resp.status_code}")
            title = str(data.get("title") or data.get("message") or resp.reason_phrase or code)
            detail = data.get("detail")
            retry_after_ms = data.get("retryAfterMs")
            explicit_retryable = data.get("retryable")
            if isinstance(explicit_retryable, bool):
                retryable = explicit_retryable
            else:
                retryable = resp.status_code not in _FATAL_HTTP_STATUSES and (
                    resp.status_code == 429 or resp.status_code >= 500
                )
            if not retryable:
                raise StreamFatalError(
                    f"Stream ticket exchange rejected ({resp.status_code} {code}): {title}",
                    code=code,
                    status=resp.status_code,
                    detail=str(detail) if detail is not None else None,
                )
            raise StreamError(
                f"Stream ticket exchange failed ({resp.status_code} {code}): {title}",
                code=code,
                status=resp.status_code,
                retryable=True,
                detail=str(detail) if detail is not None else None,
                retry_after_ms=int(retry_after_ms) if isinstance(retry_after_ms, (int, float)) else None,
            )

        protocol = str(data.get("protocol") or "")
        if protocol != PROTOCOL_NAME:
            raise StreamFatalError(
                f"Unsupported stream protocol {protocol!r}; expected {PROTOCOL_NAME!r}",
                code="ProtocolMismatch",
                status=200,
            )
        endpoint = str(data.get("endpoint") or "")
        ticket = str(data.get("ticket") or "")
        if not endpoint or not ticket:
            raise StreamFatalError(
                "Ticket exchange response missing endpoint or ticket",
                code="InvalidTicketResponse",
                status=200,
            )
        return TicketInfo(
            endpoint=endpoint,
            ticket=ticket,
            ticket_id=str(data.get("ticketId") or ""),
            expires_in=int(data.get("expiresIn") or 60),
            heartbeat_seconds=int(data.get("heartbeatSeconds") or 20),
            protocol=protocol,
        )

    # ------------------------------------------------------------------
    # Step 2: Connection lifecycle & reconnect loop
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Connect and maintain the stream until ``close()`` or a fatal error."""
        self._stop_event.clear()
        self._fatal_error = None
        attempt = 0

        while not self._stop_event.is_set():
            retry_after_ms: int | None = None
            had_hello = False
            try:
                ticket = await self.open_ticket()
                had_hello, retry_after_ms = await self._connect_once(ticket)
                if self._stop_event.is_set():
                    return
                if had_hello:
                    attempt = 0
                else:
                    attempt += 1
            except StreamFatalError as exc:
                self._fatal_error = exc
                self._connected_event.clear()
                self._fail_pending_waiters(exc)
                logger.error(f"WeChat WebOT fatal stream error ({exc.code}): {exc}")
                if self._on_fatal_error is not None:
                    await self._on_fatal_error(exc)
                raise
            except StreamError as exc:
                if not exc.retryable:
                    fatal = StreamFatalError(
                        str(exc),
                        code=exc.code,
                        status=exc.status,
                        request_id=exc.request_id,
                        detail=exc.detail,
                    )
                    self._fatal_error = fatal
                    self._connected_event.clear()
                    self._fail_pending_waiters(fatal)
                    if self._on_fatal_error is not None:
                        await self._on_fatal_error(fatal)
                    raise fatal from exc
                retry_after_ms = exc.retry_after_ms
                logger.warning(f"WeChat WebOT retryable stream error ({exc.code}): {exc}")
                attempt += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"WeChat WebOT stream dropped: {exc}")
                attempt += 1
            finally:
                await self._cleanup_connection()

            if self._stop_event.is_set():
                return
            if (
                self.config.max_reconnect_attempts is not None
                and attempt > self.config.max_reconnect_attempts
            ):
                err = StreamError(
                    f"Exceeded max reconnect attempts ({self.config.max_reconnect_attempts})",
                    code="MaxReconnectAttempts",
                    retryable=False,
                )
                self._fail_pending_waiters(err)
                raise err

            delay = self._compute_backoff(attempt, retry_after_ms)
            self._reconnect_count += 1
            logger.info(f"WeChat WebOT reconnecting in {delay:.2f}s (attempt {attempt}) with fresh ticket")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                return
            except asyncio.TimeoutError:
                continue

    def _compute_backoff(self, attempt: int, retry_after_ms: int | None) -> float:
        if retry_after_ms is not None and retry_after_ms >= 0:
            return min(retry_after_ms / 1000.0, self.config.reconnect_max_seconds)
        exp = self.config.reconnect_base_seconds * (2 ** max(0, attempt - 1))
        capped = min(exp, self.config.reconnect_max_seconds)
        jitter = random.uniform(0.0, capped * 0.25)
        return min(capped + jitter, self.config.reconnect_max_seconds)

    async def _connect_once(self, ticket: TicketInfo) -> tuple[bool, int | None]:
        header_kwarg = _ws_header_kwarg()
        connect_kwargs: dict[str, Any] = {
            "subprotocols": [PROTOCOL_NAME],
            header_kwarg: {"X-Webot-Stream-Ticket": ticket.ticket},
            "ping_interval": None,  # Use webot.stream.v1 application ping/pong frames
            "ping_timeout": None,
            "max_size": None,
        }
        had_hello = False
        async with websockets.connect(ticket.endpoint, **connect_kwargs) as ws:
            negotiated = getattr(ws, "subprotocol", None)
            if negotiated is not None and negotiated != PROTOCOL_NAME:
                raise StreamFatalError(
                    f"Server negotiated unexpected subprotocol {negotiated!r}",
                    code="ProtocolMismatch",
                )
            self._ws = ws
            logger.info(f"WeChat WebOT WebSocket connected to {ticket.endpoint} (ticketId={ticket.ticket_id})")

            async for raw_message in ws:
                if self._stop_event.is_set():
                    break
                if isinstance(raw_message, bytes):
                    raw_message = raw_message.decode("utf-8")
                frame = json.loads(raw_message)
                if not isinstance(frame, dict):
                    continue
                frame_type = frame.get("type")

                if frame_type == "hello":
                    had_hello = True
                    hello = HelloInfo(
                        connection_id=str(frame["connectionId"]),
                        device_id=str(frame.get("deviceId") or self.config.device_id),
                        account_id=str(frame.get("accountId") or self.config.account_id),
                        consumer_id=str(frame.get("consumerId") or self.config.consumer_id),
                        cursor=frame.get("cursor"),
                        head_cursor=frame.get("headCursor"),
                        heartbeat_seconds=int(frame.get("heartbeatSeconds") or ticket.heartbeat_seconds or 20),
                        max_in_flight_events=int(frame.get("maxInFlightEvents") or 1),
                        max_frame_bytes=int(frame.get("maxFrameBytes") or 1_048_576),
                    )
                    self._hello = hello
                    self._last_pong_at = time.monotonic()
                    self._connected_event.set()
                    self._start_heartbeat(hello.heartbeat_seconds)
                    if self._on_hello is not None:
                        asyncio.create_task(self._safe_on_hello(hello))

                elif frame_type == "event":
                    await self._handle_event_frame(frame)

                elif frame_type == "acked":
                    delivery_id = str(frame.get("deliveryId") or "")
                    self._acked_count += 1
                    fut = self._pending_acks.pop(delivery_id, None)
                    if fut is not None and not fut.done():
                        fut.set_result(frame)

                elif frame_type == "ping":
                    conn_id = str(frame.get("connectionId") or self.connection_id or "")
                    ts = frame.get("timestamp", int(time.time() * 1000))
                    await self.send_pong(conn_id, ts)

                elif frame_type == "pong":
                    self._last_pong_at = time.monotonic()

                elif frame_type == "response":
                    self._handle_response_frame(frame)

                elif frame_type == "error":
                    self._handle_error_frame(frame)

                elif frame_type == "close":
                    code = str(frame.get("code") or "StreamClosed")
                    reason = str(frame.get("reason") or "")
                    retryable = bool(frame.get("retryable", True))
                    retry_after_ms = frame.get("retryAfterMs")
                    if not retryable:
                        raise StreamFatalError(
                            f"Stream closed ({code}): {reason}",
                            code=code,
                            detail=reason,
                        )
                    logger.info(f"WeChat WebOT server requested close ({code}, retryable=True): {reason}")
                    return had_hello, int(retry_after_ms) if isinstance(retry_after_ms, (int, float)) else None

        return had_hello, None

    async def _safe_on_hello(self, hello: HelloInfo) -> None:
        try:
            assert self._on_hello is not None
            await self._on_hello(hello)
        except Exception as exc:
            logger.warning(f"on_hello callback failed: {exc}")

    async def _handle_event_frame(self, frame: dict[str, Any]) -> None:
        delivered = True
        if self._on_event is not None:
            result = await self._on_event(frame)
            if result is False:
                delivered = False
        if not delivered:
            return
        conn_id = str(frame.get("connectionId") or self.connection_id or "")
        delivery_id = str(frame.get("deliveryId") or "")
        cursor = frame.get("cursor")
        if delivery_id and conn_id:
            await self.send_ack(conn_id, delivery_id, cursor)

    def _handle_response_frame(self, frame: dict[str, Any]) -> None:
        req_id = str(frame.get("requestId") or "")
        fut = self._pending_rpcs.pop(req_id, None)
        if fut is None or fut.done():
            return
        resp = RpcResponse(
            request_id=req_id,
            operation_id=str(frame.get("operationId") or ""),
            status=int(frame.get("status") or 0),
            headers=dict(frame.get("headers") or {}),
            body=frame.get("body"),
            body_base64=frame.get("bodyBase64"),
        )
        fut.set_result(resp)

    def _handle_error_frame(self, frame: dict[str, Any]) -> None:
        code = str(frame.get("code") or "StreamError")
        status = frame.get("status")
        status_int = int(status) if isinstance(status, (int, float)) else None
        title = str(frame.get("title") or code)
        detail = frame.get("detail")
        retryable = bool(frame.get("retryable", False))
        req_id = frame.get("requestId")
        req_id_str = str(req_id) if req_id is not None else None

        if req_id_str:
            fut = self._pending_rpcs.pop(req_id_str, None)
            if fut is not None and not fut.done():
                err = RpcError(
                    f"RPC error ({code}): {title}",
                    code=code,
                    status=status_int,
                    retryable=retryable,
                    request_id=req_id_str,
                    detail=str(detail) if detail is not None else None,
                )
                fut.set_exception(err)
            return

        if not retryable:
            raise StreamFatalError(
                f"Stream error ({code}): {title}",
                code=code,
                status=status_int,
                detail=str(detail) if detail is not None else None,
            )
        raise StreamError(
            f"Stream error ({code}): {title}",
            code=code,
            status=status_int,
            retryable=True,
            detail=str(detail) if detail is not None else None,
        )

    def _start_heartbeat(self, interval_seconds: int) -> None:
        self._cancel_heartbeat()
        interval = max(1, interval_seconds)

        async def _beat() -> None:
            while not self._stop_event.is_set() and self._ws is not None:
                await asyncio.sleep(interval)
                if self._stop_event.is_set() or self._ws is None or self._hello is None:
                    break
                try:
                    await self.send_ping(self._hello.connection_id, int(time.time() * 1000))
                except Exception as exc:
                    logger.debug(f"Heartbeat ping failed: {exc}")
                    break

        self._heartbeat_task = asyncio.create_task(_beat())

    def _cancel_heartbeat(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            self._heartbeat_task = None

    async def _cleanup_connection(self) -> None:
        self._cancel_heartbeat()
        self._connected_event.clear()
        ws = self._ws
        self._ws = None
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        drop_err = StreamError("Stream connection closed", code="ConnectionDropped", retryable=True)
        self._fail_pending_waiters(drop_err)

    def _fail_pending_waiters(self, exc: Exception) -> None:
        for req_id in list(self._pending_rpcs.keys()):
            fut = self._pending_rpcs.pop(req_id, None)
            if fut is not None and not fut.done():
                fut.set_exception(exc)
        for delivery_id in list(self._pending_acks.keys()):
            fut = self._pending_acks.pop(delivery_id, None)
            if fut is not None and not fut.done():
                fut.set_exception(exc)

    async def close(self) -> None:
        """Gracefully shut down the client and close any active WebSocket."""
        self._stop_event.set()
        self._cancel_heartbeat()
        ws = self._ws
        self._ws = None
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        self._connected_event.clear()
        close_err = StreamError("Stream client closed", code="ClientClosed", retryable=False)
        self._fail_pending_waiters(close_err)

    # ------------------------------------------------------------------
    # Strict outbound client -> server frames (NO extra fields allowed)
    # ------------------------------------------------------------------

    async def _send_frame(self, frame: dict[str, Any]) -> None:
        ws = self._ws
        if ws is None:
            raise StreamError("Stream WebSocket is not connected", code="NotConnected", retryable=True)
        payload = json.dumps(frame, separators=(",", ":"), ensure_ascii=False)
        async with self._send_lock:
            await ws.send(payload)

    async def send_ack(self, connection_id: str, delivery_id: str, cursor: Any) -> None:
        """Send an ``ack`` frame strictly matching the ``webot.stream.v1`` schema."""
        frame = {
            "version": 1,
            "type": "ack",
            "connectionId": connection_id,
            "deliveryId": delivery_id,
            "cursor": cursor,
        }
        await self._send_frame(frame)

    async def send_ping(self, connection_id: str, timestamp: int | float | None = None) -> None:
        frame = {
            "version": 1,
            "type": "ping",
            "connectionId": connection_id,
            "timestamp": timestamp if timestamp is not None else int(time.time() * 1000),
        }
        await self._send_frame(frame)

    async def send_pong(self, connection_id: str, timestamp: int | float) -> None:
        frame = {
            "version": 1,
            "type": "pong",
            "connectionId": connection_id,
            "timestamp": timestamp,
        }
        await self._send_frame(frame)

    async def request(
        self,
        operation_id: str,
        *,
        path: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        body: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> RpcResponse:
        """Send an RPC ``request`` frame and wait for the matching ``response``."""
        if not self.is_connected:
            await self.wait_connected(timeout=timeout or self.config.rpc_timeout_seconds)

        req_id = f"req-{uuid.uuid4().hex}"
        req_path: dict[str, Any] = {
            "deviceId": self.config.device_id,
            "accountId": self.config.account_id,
        }
        if path:
            req_path.update(path)

        req_headers: dict[str, str] = {}
        if body is not None:
            req_headers["contentType"] = "application/json"
        if headers:
            req_headers.update(headers)

        frame: dict[str, Any] = {
            "version": 1,
            "type": "request",
            "requestId": req_id,
            "operationId": operation_id,
            "path": req_path,
            "query": dict(query) if query else {},
            "headers": req_headers,
        }
        if body is not None:
            frame["body"] = body

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[RpcResponse] = loop.create_future()
        self._pending_rpcs[req_id] = fut

        try:
            await self._send_frame(frame)
            resp = await asyncio.wait_for(
                fut, timeout=timeout if timeout is not None else self.config.rpc_timeout_seconds
            )
        except asyncio.TimeoutError as exc:
            self._pending_rpcs.pop(req_id, None)
            raise RpcError(
                f"RPC {operation_id} timed out (requestId={req_id})",
                code="RpcTimeout",
                retryable=True,
                request_id=req_id,
            ) from exc
        except Exception:
            self._pending_rpcs.pop(req_id, None)
            raise

        if resp.status >= 400:
            code = f"HTTP_{resp.status}"
            title = f"{operation_id} returned HTTP {resp.status}"
            if isinstance(resp.body, dict):
                code = str(resp.body.get("code") or resp.body.get("error") or code)
                title = str(resp.body.get("title") or resp.body.get("message") or title)
            raise RpcError(
                title,
                code=code,
                status=resp.status,
                retryable=resp.status == 429 or resp.status >= 500,
                request_id=req_id,
            )
        return resp

    # ------------------------------------------------------------------
    # Profile & directory query RPCs
    # ------------------------------------------------------------------

    async def read_self_profile(self) -> dict[str, Any]:
        resp = await self.request("readWechatSelfProfileOnDevice")
        return dict(resp.body) if isinstance(resp.body, dict) else {}

    async def query_saved_conversations(self) -> Any:
        resp = await self.request("querySavedConversationsOnDevice")
        return resp.body

    async def query_saved_contacts(self) -> Any:
        resp = await self.request("querySavedContactsOnDevice")
        return resp.body

    async def query_saved_chatrooms(self) -> Any:
        resp = await self.request("querySavedChatRoomsOnDevice")
        return resp.body

    async def query_saved_chatroom_members(self, group_id: str) -> Any:
        resp = await self.request(
            "querySavedChatRoomMembersOnDevice",
            path={"groupId": group_id},
        )
        return resp.body

    # ------------------------------------------------------------------
    # Send-once + operationId polling helper
    # ------------------------------------------------------------------

    async def _send_and_poll(
        self,
        *,
        send_operation_id: str,
        read_operation_id: str,
        body: dict[str, Any],
        peer: str,
        media_type: str,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        """Execute a send RPC and poll with the SAME ``operationId`` until terminal."""
        op_id = operation_id or f"op-{uuid.uuid4().hex}"
        send_body = dict(body)
        send_body["operationId"] = op_id

        state = "UNKNOWN"
        last_body: dict[str, Any] = {"operationId": op_id, "state": state}
        try:
            resp = await self.request(send_operation_id, body=send_body)
            if isinstance(resp.body, dict):
                last_body = dict(resp.body)
                op_id = str(last_body.get("operationId") or op_id)
                state = str(last_body.get("state") or ("SENT" if resp.status == 200 else "UNKNOWN")).upper()
            elif resp.status == 200:
                return {"operationId": op_id, "state": "SENT"}
        except RpcError as exc:
            # Non-retryable 4xx (except 409) means the send was rejected cleanly.
            if exc.status is not None and 400 <= exc.status < 500 and exc.status != 409:
                raise
            # Timeout / transport / 5xx means delivery outcome is uncertain; poll SAME op_id!
            logger.warning(
                f"Uncertain response from {send_operation_id} (op={op_id}); polling {read_operation_id}: {exc}"
            )
            state = "UNKNOWN"
        except StreamError as exc:
            if not exc.retryable:
                raise
            logger.warning(
                f"Stream error during {send_operation_id} (op={op_id}); polling {read_operation_id}: {exc}"
            )
            state = "UNKNOWN"

        if state in _SUCCESS_OP_STATES:
            return last_body
        if state in _FAILURE_OP_STATES:
            raise RpcError(
                f"{send_operation_id} failed for operationId={op_id} with state={state}",
                code="SendOperationFailed",
                retryable=False,
                detail=str(last_body.get("error") or last_body.get("detail") or ""),
            )

        # Poll read*OperationOnDevice with the SAME operationId.
        delay = self.config.poll_interval_ms / 1000.0
        for _attempt in range(self.config.poll_max_attempts):
            if delay > 0:
                await asyncio.sleep(delay)
            try:
                poll_resp = await self.request(
                    read_operation_id,
                    path={"operationId": op_id},
                )
            except StreamError as exc:
                logger.debug(f"Polling {read_operation_id} (op={op_id}) hit error: {exc}")
                continue

            if isinstance(poll_resp.body, dict):
                last_body = dict(poll_resp.body)
                state = str(last_body.get("state") or "UNKNOWN").upper()
            if state in _SUCCESS_OP_STATES:
                return last_body
            if state in _FAILURE_OP_STATES:
                raise RpcError(
                    f"{send_operation_id} failed for operationId={op_id} with state={state}",
                    code="SendOperationFailed",
                    retryable=False,
                    detail=str(last_body.get("error") or last_body.get("detail") or ""),
                )

        raise DeliveryUncertainError(
            operation_id=op_id,
            state=state if state in _PENDING_OP_STATES or state else "UNKNOWN",
            peer=peer,
            media_type=media_type,
        )

    # ------------------------------------------------------------------
    # Outbound text & media RPCs
    # ------------------------------------------------------------------

    async def send_text(
        self,
        peer: str,
        text: str,
        *,
        mentions: list[str] | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"peer": peer, "text": text}
        if mentions:
            body["mentions"] = list(mentions)
        return await self._send_and_poll(
            send_operation_id="sendTextOnceOnDevice",
            read_operation_id="readTextOperationOnDevice",
            body=body,
            peer=peer,
            media_type="text",
            operation_id=operation_id,
        )

    async def upload_image_asset(self, media_id: str, data: bytes) -> dict[str, Any]:
        resp = await self.request(
            "uploadImageAssetOnDevice",
            body={"mediaId": media_id, "data": base64.b64encode(data).decode("ascii")},
        )
        return dict(resp.body) if isinstance(resp.body, dict) else {"mediaId": media_id}

    async def send_image(
        self,
        peer: str,
        data: bytes,
        *,
        media_id: str | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        mid = media_id or f"img-{uuid.uuid4().hex}"
        await self.upload_image_asset(mid, data)
        return await self._send_and_poll(
            send_operation_id="sendImageOnDevice",
            read_operation_id="readImageOperationOnDevice",
            body={"mediaId": mid, "peer": peer},
            peer=peer,
            media_type="image",
            operation_id=operation_id,
        )

    async def upload_voice_asset(
        self,
        media_id: str,
        data: bytes,
        *,
        duration_ms: int = 0,
    ) -> dict[str, Any]:
        resp = await self.request(
            "uploadVoiceAssetOnDevice",
            body={
                "mediaId": media_id,
                "data": base64.b64encode(data).decode("ascii"),
                "durationMs": int(duration_ms),
            },
        )
        return dict(resp.body) if isinstance(resp.body, dict) else {"mediaId": media_id}

    async def send_voice(
        self,
        peer: str,
        data: bytes,
        *,
        duration_ms: int = 0,
        media_id: str | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        mid = media_id or f"voi-{uuid.uuid4().hex}"
        await self.upload_voice_asset(mid, data, duration_ms=duration_ms)
        return await self._send_and_poll(
            send_operation_id="sendVoiceOnDevice",
            read_operation_id="readVoiceOperationOnDevice",
            body={"mediaId": mid, "peer": peer},
            peer=peer,
            media_type="voice",
            operation_id=operation_id,
        )

    async def upload_video_asset(
        self,
        media_id: str,
        video_data: bytes,
        thumbnail_data: bytes = b"",
        *,
        duration_ms: int = 0,
    ) -> dict[str, Any]:
        begin_resp = await self.request(
            "beginVideoAssetOnDevice",
            body={
                "mediaId": media_id,
                "videoLength": len(video_data),
                "thumbnailLength": len(thumbnail_data),
                "durationMs": int(duration_ms),
                "expectedVideoSha256": _sha256_hex(video_data),
                "expectedThumbnailSha256": _sha256_hex(thumbnail_data),
            },
        )
        revision = 0
        if isinstance(begin_resp.body, dict) and begin_resp.body.get("revision") is not None:
            revision = int(begin_resp.body["revision"])

        chunk_size = self.config.chunk_size_bytes
        for part, blob in (("VIDEO", video_data), ("THUMBNAIL", thumbnail_data)):
            offset = 0
            while offset < len(blob):
                chunk = blob[offset : offset + chunk_size]
                chunk_resp = await self.request(
                    "appendVideoAssetChunkOnDevice",
                    path={"mediaId": media_id},
                    body={
                        "part": part,
                        "offset": offset,
                        "revision": revision,
                        "data": base64.b64encode(chunk).decode("ascii"),
                    },
                )
                if isinstance(chunk_resp.body, dict) and chunk_resp.body.get("revision") is not None:
                    revision = int(chunk_resp.body["revision"])
                else:
                    revision += 1
                offset += len(chunk)

        complete_resp = await self.request(
            "completeVideoAssetOnDevice",
            path={"mediaId": media_id},
            body={"revision": revision},
        )
        return dict(complete_resp.body) if isinstance(complete_resp.body, dict) else {"mediaId": media_id}

    async def send_video(
        self,
        peer: str,
        video_data: bytes,
        thumbnail_data: bytes = b"",
        *,
        duration_ms: int = 0,
        media_id: str | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        mid = media_id or f"vid-{uuid.uuid4().hex}"
        await self.upload_video_asset(mid, video_data, thumbnail_data, duration_ms=duration_ms)
        return await self._send_and_poll(
            send_operation_id="sendVideoOnDevice",
            read_operation_id="readVideoOperationOnDevice",
            body={"mediaId": mid, "peer": peer},
            peer=peer,
            media_type="video",
            operation_id=operation_id,
        )

    async def upload_file_asset(
        self,
        media_id: str,
        file_name: str,
        file_data: bytes,
    ) -> dict[str, Any]:
        begin_resp = await self.request(
            "beginFileAssetOnDevice",
            body={
                "mediaId": media_id,
                "fileName": file_name,
                "byteLength": len(file_data),
                "expectedSha256": _sha256_hex(file_data),
            },
        )
        revision = 0
        if isinstance(begin_resp.body, dict) and begin_resp.body.get("revision") is not None:
            revision = int(begin_resp.body["revision"])

        chunk_size = self.config.chunk_size_bytes
        offset = 0
        while offset < len(file_data):
            chunk = file_data[offset : offset + chunk_size]
            chunk_resp = await self.request(
                "appendFileAssetChunkOnDevice",
                path={"mediaId": media_id},
                body={
                    "offset": offset,
                    "revision": revision,
                    "data": base64.b64encode(chunk).decode("ascii"),
                },
            )
            if isinstance(chunk_resp.body, dict) and chunk_resp.body.get("revision") is not None:
                revision = int(chunk_resp.body["revision"])
            else:
                revision += 1
            offset += len(chunk)

        complete_resp = await self.request(
            "completeFileAssetOnDevice",
            path={"mediaId": media_id},
            body={"revision": revision},
        )
        return dict(complete_resp.body) if isinstance(complete_resp.body, dict) else {"mediaId": media_id}

    async def send_file(
        self,
        peer: str,
        file_name: str,
        file_data: bytes,
        *,
        media_id: str | None = None,
        operation_id: str | None = None,
    ) -> dict[str, Any]:
        mid = media_id or f"fil-{uuid.uuid4().hex}"
        await self.upload_file_asset(mid, file_name, file_data)
        return await self._send_and_poll(
            send_operation_id="sendFileOnDevice",
            read_operation_id="readFileOperationOnDevice",
            body={"mediaId": mid, "peer": peer},
            peer=peer,
            media_type="file",
            operation_id=operation_id,
        )

    # ------------------------------------------------------------------
    # Inbound media download RPCs
    # ------------------------------------------------------------------

    async def download_chat_image(self, server_id: str) -> bytes:
        resp = await self.request("downloadChatImageFileOnDevice", path={"serverId": server_id})
        return resp.body_bytes()

    async def download_chat_voice(self, server_id: str) -> bytes:
        resp = await self.request("downloadChatVoiceFileOnDevice", path={"serverId": server_id})
        return resp.body_bytes()

    async def download_chat_video(self, server_id: str) -> bytes:
        resp = await self.request("downloadChatVideoFileOnDevice", path={"serverId": server_id})
        return resp.body_bytes()

    async def download_chat_file(self, server_id: str) -> bytes:
        resp = await self.request("downloadChatFileFileOnDevice", path={"serverId": server_id})
        return resp.body_bytes()
