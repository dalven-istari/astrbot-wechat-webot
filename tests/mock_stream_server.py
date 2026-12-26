"""Local mock server speaking the exact ``webot.stream.v1`` HTTP + WebSocket protocol.

Uses only Python stdlib (``asyncio.start_server``) for the HTTP ticket endpoint
and ``websockets`` for the WebSocket stream endpoint, keeping dev dependencies
minimal.
"""

from __future__ import annotations

import asyncio
import base64
import json
import re
import uuid
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import websockets

PROTOCOL_NAME = "webot.stream.v1"
CONSUMER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")

_ALLOWED_CLIENT_FIELDS: dict[str, set[str]] = {
    "ack": {"version", "type", "connectionId", "deliveryId", "cursor"},
    "ping": {"version", "type", "connectionId", "timestamp"},
    "pong": {"version", "type", "connectionId", "timestamp"},
    "request": {"version", "type", "requestId", "operationId", "path", "query", "headers", "body"},
}


def _extract_header(connection_or_headers: Any, name: str) -> str | None:
    """Read a header across websockets 12/13 and 14/15+ APIs."""
    headers = getattr(connection_or_headers, "request", None)
    if headers is not None and hasattr(headers, "headers"):
        return headers.headers.get(name)
    if hasattr(connection_or_headers, "get"):
        return connection_or_headers.get(name)
    return None


def _get_ws_handler_arity() -> int:
    # websockets 14+ uses single-arg handler(connection); <=13 uses handler(ws, path).
    return 1 if int(websockets.__version__.split(".")[0]) >= 14 else 2


@dataclass
class MockOperationState:
    operation_id: str
    kind: str
    peer: str
    poll_states: list[str]
    polls: int = 0
    payload: dict[str, Any] = field(default_factory=dict)


class MockStreamServer:
    """In-process ``webot.stream.v1`` server for integration tests."""

    def __init__(
        self,
        *,
        expected_api_key: str = "test-api-key",
        self_profile: dict[str, Any] | None = None,
        heartbeat_seconds: int = 20,
    ) -> None:
        self.expected_api_key = expected_api_key
        self.self_profile = self_profile or {
            "wxid": "wxid_bot_001",
            "nickname": "AstrBotWechat",
        }
        self.heartbeat_seconds = heartbeat_seconds

        self._http_server: asyncio.AbstractServer | None = None
        self._ws_server: Any = None
        self.http_port: int = 0
        self.ws_port: int = 0

        # Ticket tracking (one-time use)
        self.issued_tickets: list[dict[str, Any]] = []
        self.consumed_tickets: set[str] = set()
        self.ticket_open_requests: list[dict[str, Any]] = []
        self.next_open_error: tuple[int, dict[str, Any]] | None = None

        # Active WS tracking
        self.active_ws: Any = None
        self.connection_id: str = ""
        self.ws_connected_event = asyncio.Event()

        # Observability & assertions
        self.frame_violations: list[str] = []
        self.received_acks: list[dict[str, Any]] = []
        self.received_pongs: list[dict[str, Any]] = []
        self.received_pings: list[dict[str, Any]] = []
        self.received_requests: list[dict[str, Any]] = []
        self.send_text_calls: list[dict[str, Any]] = []
        self.read_op_calls: list[dict[str, Any]] = []
        self.uploaded_assets: dict[str, dict[str, Any]] = {}
        self.operations: dict[str, MockOperationState] = {}

        # Scripted send behavior: list of poll sequences for sendTextOnceOnDevice etc.
        self.next_send_initial_state: str = "SENT"
        self.next_send_status: int = 200
        self.next_send_poll_states: list[str] = []

        # Download fixtures
        self.download_payloads: dict[str, bytes] = {}

        # Cursor tracking
        self._cursor: int = 0

        # Events for test synchronization
        self.ack_event = asyncio.Event()
        self.pong_event = asyncio.Event()
        self.ping_event = asyncio.Event()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.http_port}"

    @property
    def ws_endpoint(self) -> str:
        return f"ws://127.0.0.1:{self.ws_port}/stream/v1/connect"

    async def start(self) -> None:
        self._http_server = await asyncio.start_server(self._handle_http, "127.0.0.1", 0)
        self.http_port = self._http_server.sockets[0].getsockname()[1]

        if _get_ws_handler_arity() == 1:
            self._ws_server = await websockets.serve(
                self._handle_ws_v14,
                "127.0.0.1",
                0,
                subprotocols=[PROTOCOL_NAME],
                process_request=self._process_ws_request_v14,
            )
        else:
            self._ws_server = await websockets.serve(
                self._handle_ws_legacy,
                "127.0.0.1",
                0,
                subprotocols=[PROTOCOL_NAME],
                process_request=self._process_ws_request_legacy,
            )
        self.ws_port = self._ws_server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self.active_ws is not None:
            try:
                await self.active_ws.close()
            except Exception:
                pass
        if self._ws_server is not None:
            self._ws_server.close()
            await self._ws_server.wait_closed()
        if self._http_server is not None:
            self._http_server.close()
            await self._http_server.wait_closed()

    # ------------------------------------------------------------------
    # Step 1: Minimal HTTP/1.1 ticket exchange endpoint
    # ------------------------------------------------------------------

    async def _handle_http(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = (await reader.readline()).decode("latin-1").strip()
            if not request_line:
                return
            method, path, _ = request_line.split(" ", 2)
            headers: dict[str, str] = {}
            while True:
                line = await reader.readline()
                if line in (b"\r\n", b"\n", b""):
                    break
                key, _, val = line.decode("latin-1").partition(":")
                headers[key.strip().lower()] = val.strip()
            content_len = int(headers.get("content-length", "0"))
            raw_body = await reader.readexactly(content_len) if content_len > 0 else b""
            await self._dispatch_http(method, path, headers, raw_body, writer)
        except Exception:
            try:
                await self._write_http_json(writer, 500, {"code": "InternalError", "title": "mock error"})
            except Exception:
                pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _write_http_json(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        payload: dict[str, Any],
    ) -> None:
        reasons = {
            200: "OK",
            400: "Bad Request",
            401: "Unauthorized",
            403: "Forbidden",
            404: "Not Found",
            409: "Conflict",
            500: "Internal Server Error",
        }
        body = json.dumps(payload).encode("utf-8")
        head = (
            f"HTTP/1.1 {status} {reasons.get(status, 'Error')}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("latin-1")
        writer.write(head + body)
        await writer.drain()

    async def _dispatch_http(
        self,
        method: str,
        path: str,
        headers: dict[str, str],
        raw_body: bytes,
        writer: asyncio.StreamWriter,
    ) -> None:
        match = re.fullmatch(r"/stream/v1/devices/([^/]+)/accounts/([^/]+)/connections/open", path)
        if method != "POST" or not match:
            await self._write_http_json(writer, 404, {"code": "NotFound", "title": "Route not found"})
            return

        device_id = unquote(match.group(1))
        account_id = unquote(match.group(2))
        auth = headers.get("authorization", "")
        if auth != f"Bearer {self.expected_api_key}":
            await self._write_http_json(
                writer,
                401,
                {"code": "Unauthorized", "title": "Invalid API key", "retryable": False},
            )
            return

        try:
            body = json.loads(raw_body.decode("utf-8"))
        except Exception:
            await self._write_http_json(writer, 400, {"code": "BadRequest", "title": "Invalid JSON"})
            return

        consumer_id = str(body.get("consumerId") or "")
        if not CONSUMER_ID_RE.match(consumer_id):
            await self._write_http_json(
                writer,
                400,
                {"code": "InvalidConsumerId", "title": "consumerId format invalid", "retryable": False},
            )
            return

        self.ticket_open_requests.append(
            {
                "deviceId": device_id,
                "accountId": account_id,
                "consumerId": consumer_id,
                "subscriptions": body.get("subscriptions"),
                "clientMeta": body.get("clientMeta"),
            }
        )

        if self.next_open_error is not None:
            status, err_payload = self.next_open_error
            self.next_open_error = None
            await self._write_http_json(writer, status, err_payload)
            return

        ticket = f"tkt-{uuid.uuid4().hex}"
        ticket_id = str(uuid.uuid4())
        entry = {
            "ticket": ticket,
            "ticketId": ticket_id,
            "deviceId": device_id,
            "accountId": account_id,
            "consumerId": consumer_id,
        }
        self.issued_tickets.append(entry)
        await self._write_http_json(
            writer,
            200,
            {
                "endpoint": self.ws_endpoint,
                "ticket": ticket,
                "ticketId": ticket_id,
                "expiresIn": 60,
                "heartbeatSeconds": self.heartbeat_seconds,
                "protocol": PROTOCOL_NAME,
            },
        )

    # ------------------------------------------------------------------
    # Step 2: WebSocket handshake & framing
    # ------------------------------------------------------------------

    def _validate_ticket(self, ticket: str | None) -> dict[str, Any] | None:
        if not ticket or ticket in self.consumed_tickets:
            return None
        for entry in self.issued_tickets:
            if entry["ticket"] == ticket:
                self.consumed_tickets.add(ticket)
                return entry
        return None

    def _process_ws_request_v14(self, connection: Any, request: Any) -> Any:
        ticket = request.headers.get("X-Webot-Stream-Ticket")
        if self._validate_ticket(ticket) is None:
            return connection.respond(401, "Invalid or reused stream ticket\n")
        return None

    async def _process_ws_request_legacy(self, path: str, request_headers: Any) -> Any:
        _ = path
        ticket = request_headers.get("X-Webot-Stream-Ticket")
        if self._validate_ticket(ticket) is None:
            return (401, [], b"Invalid or reused stream ticket\n")
        return None

    async def _handle_ws_v14(self, ws: Any) -> None:
        await self._serve_ws(ws)

    async def _handle_ws_legacy(self, ws: Any, path: str) -> None:
        _ = path
        await self._serve_ws(ws)

    async def _serve_ws(self, ws: Any) -> None:
        self.active_ws = ws
        last_ticket = self.issued_tickets[-1]
        self.connection_id = f"conn-{uuid.uuid4().hex[:12]}"
        hello = {
            "version": 1,
            "type": "hello",
            "connectionId": self.connection_id,
            "deviceId": last_ticket["deviceId"],
            "accountId": last_ticket["accountId"],
            "consumerId": last_ticket["consumerId"],
            "cursor": self._cursor,
            "headCursor": self._cursor,
            "heartbeatSeconds": self.heartbeat_seconds,
            "maxInFlightEvents": 16,
            "maxFrameBytes": 2_097_152,
        }
        await ws.send(json.dumps(hello))
        self.ws_connected_event.set()

        try:
            async for raw in ws:
                frame = json.loads(raw)
                await self._handle_client_frame(ws, frame)
        except websockets.ConnectionClosed:
            pass
        finally:
            if self.active_ws is ws:
                self.active_ws = None
                self.ws_connected_event.clear()

    def _validate_client_frame(self, frame: dict[str, Any]) -> None:
        ftype = frame.get("type")
        allowed = _ALLOWED_CLIENT_FIELDS.get(str(ftype))
        if allowed is None:
            self.frame_violations.append(f"Unknown client frame type: {ftype!r}")
            return
        extra = set(frame.keys()) - allowed
        if extra:
            self.frame_violations.append(f"Extra fields in {ftype} frame: {sorted(extra)}")
        if frame.get("version") != 1:
            self.frame_violations.append(f"Invalid version in {ftype}: {frame.get('version')!r}")
        if ftype == "request" and "bodyBase64" in frame:
            self.frame_violations.append("request frame included forbidden bodyBase64")

    async def _handle_client_frame(self, ws: Any, frame: dict[str, Any]) -> None:
        self._validate_client_frame(frame)
        ftype = frame.get("type")

        if ftype == "ping":
            self.received_pings.append(frame)
            self.ping_event.set()
            await ws.send(
                json.dumps(
                    {
                        "version": 1,
                        "type": "pong",
                        "connectionId": frame.get("connectionId"),
                        "timestamp": frame.get("timestamp"),
                    }
                )
            )
        elif ftype == "pong":
            self.received_pongs.append(frame)
            self.pong_event.set()
        elif ftype == "ack":
            self.received_acks.append(frame)
            self.ack_event.set()
            await ws.send(
                json.dumps(
                    {
                        "version": 1,
                        "type": "acked",
                        "connectionId": frame.get("connectionId"),
                        "deliveryId": frame.get("deliveryId"),
                        "cursor": frame.get("cursor"),
                    }
                )
            )
        elif ftype == "request":
            self.received_requests.append(frame)
            await self._handle_rpc(ws, frame)

    async def _send_response(
        self,
        ws: Any,
        req: dict[str, Any],
        status: int,
        *,
        body: Any = None,
        body_base64: str | None = None,
    ) -> None:
        resp: dict[str, Any] = {
            "version": 1,
            "type": "response",
            "requestId": req["requestId"],
            "operationId": req["operationId"],
            "status": status,
            "headers": {"xRequestId": req["requestId"]},
        }
        if body is not None:
            resp["body"] = body
            resp["headers"]["contentType"] = "application/json"
        if body_base64 is not None:
            resp["bodyBase64"] = body_base64
        await ws.send(json.dumps(resp))

    def _register_send_op(self, op_id: str, kind: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        initial_state = self.next_send_initial_state
        status = self.next_send_status
        poll_states = list(self.next_send_poll_states)
        # Reset scripted override after consuming once
        self.next_send_initial_state = "SENT"
        self.next_send_status = 200
        self.next_send_poll_states = []

        self.operations[op_id] = MockOperationState(
            operation_id=op_id,
            kind=kind,
            peer=str(body.get("peer") or ""),
            poll_states=poll_states,
            payload=dict(body),
        )
        return status, {"operationId": op_id, "state": initial_state}

    def _read_send_op(self, op_id: str) -> tuple[int, dict[str, Any]]:
        op = self.operations.get(op_id)
        if op is None:
            return 404, {"code": "NotFound", "title": f"Unknown op {op_id}"}
        if op.poll_states:
            idx = min(op.polls, len(op.poll_states) - 1)
            state = op.poll_states[idx]
            op.polls += 1
        else:
            state = "SENT"
        return 200, {"operationId": op_id, "state": state}

    async def _handle_rpc(self, ws: Any, req: dict[str, Any]) -> None:
        op_name = req["operationId"]
        path = req.get("path") or {}
        body = req.get("body") or {}

        if op_name == "readWechatSelfProfileOnDevice":
            await self._send_response(ws, req, 200, body=self.self_profile)
        elif op_name == "sendTextOnceOnDevice":
            self.send_text_calls.append(dict(body))
            status, payload = self._register_send_op(body["operationId"], "text", body)
            await self._send_response(ws, req, status, body=payload)
        elif op_name in (
            "readTextOperationOnDevice",
            "readImageOperationOnDevice",
            "readVoiceOperationOnDevice",
            "readVideoOperationOnDevice",
            "readFileOperationOnDevice",
        ):
            self.read_op_calls.append({"operation": op_name, "operationId": path["operationId"]})
            status, payload = self._read_send_op(path["operationId"])
            await self._send_response(ws, req, status, body=payload)
        elif op_name == "uploadImageAssetOnDevice":
            self.uploaded_assets[body["mediaId"]] = {
                "kind": "image",
                "data": base64.b64decode(body["data"]),
            }
            await self._send_response(ws, req, 200, body={"mediaId": body["mediaId"]})
        elif op_name == "sendImageOnDevice":
            status, payload = self._register_send_op(body["operationId"], "image", body)
            await self._send_response(ws, req, status, body=payload)
        elif op_name == "uploadVoiceAssetOnDevice":
            self.uploaded_assets[body["mediaId"]] = {
                "kind": "voice",
                "data": base64.b64decode(body["data"]),
                "durationMs": body["durationMs"],
            }
            await self._send_response(ws, req, 200, body={"mediaId": body["mediaId"]})
        elif op_name == "sendVoiceOnDevice":
            status, payload = self._register_send_op(body["operationId"], "voice", body)
            await self._send_response(ws, req, status, body=payload)
        elif op_name == "beginVideoAssetOnDevice":
            self.uploaded_assets[body["mediaId"]] = {
                "kind": "video",
                "meta": dict(body),
                "VIDEO": bytearray(),
                "THUMBNAIL": bytearray(),
                "revision": 1,
                "completed": False,
            }
            await self._send_response(ws, req, 200, body={"mediaId": body["mediaId"], "revision": 1})
        elif op_name == "appendVideoAssetChunkOnDevice":
            asset = self.uploaded_assets[path["mediaId"]]
            part = body["part"]
            asset[part].extend(base64.b64decode(body["data"]))
            asset["revision"] = int(body["revision"]) + 1
            await self._send_response(ws, req, 200, body={"revision": asset["revision"]})
        elif op_name == "completeVideoAssetOnDevice":
            asset = self.uploaded_assets[path["mediaId"]]
            asset["completed"] = True
            await self._send_response(ws, req, 200, body={"mediaId": path["mediaId"], "completed": True})
        elif op_name == "sendVideoOnDevice":
            status, payload = self._register_send_op(body["operationId"], "video", body)
            await self._send_response(ws, req, status, body=payload)
        elif op_name == "beginFileAssetOnDevice":
            self.uploaded_assets[body["mediaId"]] = {
                "kind": "file",
                "meta": dict(body),
                "data": bytearray(),
                "revision": 1,
                "completed": False,
            }
            await self._send_response(ws, req, 200, body={"mediaId": body["mediaId"], "revision": 1})
        elif op_name == "appendFileAssetChunkOnDevice":
            asset = self.uploaded_assets[path["mediaId"]]
            asset["data"].extend(base64.b64decode(body["data"]))
            asset["revision"] = int(body["revision"]) + 1
            await self._send_response(ws, req, 200, body={"revision": asset["revision"]})
        elif op_name == "completeFileAssetOnDevice":
            asset = self.uploaded_assets[path["mediaId"]]
            asset["completed"] = True
            await self._send_response(ws, req, 200, body={"mediaId": path["mediaId"], "completed": True})
        elif op_name == "sendFileOnDevice":
            status, payload = self._register_send_op(body["operationId"], "file", body)
            await self._send_response(ws, req, status, body=payload)
        elif op_name in (
            "downloadChatImageFileOnDevice",
            "downloadChatVoiceFileOnDevice",
            "downloadChatVideoFileOnDevice",
            "downloadChatFileFileOnDevice",
        ):
            blob = self.download_payloads.get(f"{op_name}:{path['serverId']}", b"")
            await self._send_response(
                ws,
                req,
                200,
                body_base64=base64.b64encode(blob).decode("ascii"),
            )
        elif op_name == "querySavedConversationsOnDevice":
            await self._send_response(ws, req, 200, body={"items": []})
        elif op_name == "querySavedContactsOnDevice":
            await self._send_response(ws, req, 200, body={"items": []})
        elif op_name == "querySavedChatRoomsOnDevice":
            await self._send_response(ws, req, 200, body={"items": []})
        elif op_name == "querySavedChatRoomMembersOnDevice":
            await self._send_response(ws, req, 200, body={"groupId": path["groupId"], "items": []})
        else:
            await self._send_response(
                ws,
                req,
                404,
                body={"code": "UnknownOperation", "title": f"Unsupported {op_name}"},
            )

    # ------------------------------------------------------------------
    # Server -> Client helper methods for tests
    # ------------------------------------------------------------------

    async def push_event(self, events: list[dict[str, Any]], delivery_id: str | None = None) -> str:
        assert self.active_ws is not None
        self._cursor += 1
        did = delivery_id or f"del-{uuid.uuid4().hex[:10]}"
        frame = {
            "version": 1,
            "type": "event",
            "connectionId": self.connection_id,
            "deliveryId": did,
            "cursor": self._cursor,
            "streamKind": "SYNC_EVENTS",
            "events": events,
        }
        await self.active_ws.send(json.dumps(frame))
        return did

    async def push_ping(self, timestamp: int = 1234567890) -> None:
        assert self.active_ws is not None
        await self.active_ws.send(
            json.dumps(
                {
                    "version": 1,
                    "type": "ping",
                    "connectionId": self.connection_id,
                    "timestamp": timestamp,
                }
            )
        )

    async def push_close(
        self,
        *,
        code: str = "ServerRestart",
        reason: str = "rolling restart",
        retryable: bool = True,
        retry_after_ms: int | None = 50,
    ) -> None:
        assert self.active_ws is not None
        frame: dict[str, Any] = {
            "version": 1,
            "type": "close",
            "code": code,
            "reason": reason,
            "retryable": retryable,
        }
        if retry_after_ms is not None:
            frame["retryAfterMs"] = retry_after_ms
        await self.active_ws.send(json.dumps(frame))
        await self.active_ws.close()
