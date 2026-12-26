"""Unit and integration tests for astrbot-wechat-webot."""

from __future__ import annotations

import asyncio
import base64
import hashlib

import pytest

from mock_stream_server import MockStreamServer
from wechat_webot_adapter import (
    DeliveryUncertainError,
    StreamConfig,
    StreamFatalError,
    WeChatWebotPlatformAdapter,
    validate_consumer_id,
)
from wechat_webot_adapter.compat import (
    ADAPTER_REGISTRY,
    At,
    File,
    Image,
    MessageChain,
    MessageSession,
    MessageType,
    Plain,
    Record,
    Reply,
    Video,
)


async def _shutdown_adapter(adapter: WeChatWebotPlatformAdapter, run_task: asyncio.Task, server: MockStreamServer) -> None:
    await adapter.terminate()
    try:
        await asyncio.wait_for(run_task, timeout=2.0)
    except asyncio.TimeoutError:
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task
    except asyncio.CancelledError:
        pass
    await server.stop()


def _adapter_config(server: MockStreamServer, **overrides: object) -> dict[str, object]:
    cfg: dict[str, object] = {
        "base_url": server.base_url,
        "api_key": server.expected_api_key,
        "device_id": "dev-123456",
        "account_id": "wxid/bot@account",
        "consumer_id": "astrbot_test_consumer_001",
        "group_require_mention": True,
        "subscriptions": ["MESSAGE"],
        "poll_interval_ms": 20,
        "poll_max_attempts": 3,
    }
    cfg.update(overrides)
    return cfg


def test_adapter_registered_and_consumer_id_validation() -> None:
    assert "wechat_webot" in ADAPTER_REGISTRY
    entry = ADAPTER_REGISTRY["wechat_webot"]
    assert entry["cls"] is WeChatWebotPlatformAdapter

    assert validate_consumer_id("astrbot_valid_01234") == "astrbot_valid_01234"
    with pytest.raises(ValueError):
        validate_consumer_id("too-short")
    with pytest.raises(ValueError):
        validate_consumer_id("invalid chars in consumer id!!")

    cfg = StreamConfig(
        base_url="https://api.wechatwe.bot/",
        api_key="k",
        device_id="d1",
        account_id="a1",
    )
    assert cfg.base_url == "https://api.wechatwe.bot"
    assert validate_consumer_id(cfg.consumer_id) == cfg.consumer_id


async def test_handshake_ping_pong_dm_group_ack_and_dedupe() -> None:
    server = MockStreamServer(heartbeat_seconds=20)
    await server.start()
    event_queue: asyncio.Queue = asyncio.Queue()
    adapter = WeChatWebotPlatformAdapter(_adapter_config(server), event_queue=event_queue)
    run_task = asyncio.create_task(adapter.run())

    try:
        hello = await adapter.client.wait_connected(timeout=5.0)
        assert hello.connection_id == server.connection_id
        assert hello.device_id == "dev-123456"
        assert hello.account_id == "wxid/bot@account"
        assert server.ticket_open_requests[0]["accountId"] == "wxid/bot@account"
        assert server.ticket_open_requests[0]["clientMeta"] == {
            "name": "astrbot-wechat-webot",
            "version": "0.1.0",
        }

        # Give on_hello task a moment to load self profile.
        await asyncio.sleep(0.05)
        assert adapter.self_id == "wxid_bot_001"
        assert adapter.self_nickname == "AstrBotWechat"

        # Server ping -> client pong
        await server.push_ping(timestamp=987654)
        await asyncio.wait_for(server.pong_event.wait(), timeout=2.0)
        assert server.received_pongs[-1]["timestamp"] == 987654
        assert server.received_pongs[-1]["connectionId"] == hello.connection_id

        # Client ping -> server pong
        await adapter.client.send_ping(hello.connection_id, 112233)
        await asyncio.wait_for(server.ping_event.wait(), timeout=2.0)
        assert server.received_pings[-1]["timestamp"] == 112233

        # Push DM + duplicate DM + unmentioned group + mentioned group + quoted reply group + self echo
        delivery_id = await server.push_event(
            [
                {
                    "eventId": "ev-dm-1",
                    "serverId": "srv-1",
                    "senderId": "wxid_alice",
                    "senderName": "Alice",
                    "chatId": "wxid_alice",
                    "text": "hello bot",
                },
                # Duplicate by eventId/serverId
                {
                    "eventId": "ev-dm-1",
                    "serverId": "srv-1",
                    "senderId": "wxid_alice",
                    "senderName": "Alice",
                    "chatId": "wxid_alice",
                    "text": "hello bot duplicate",
                },
                # Self echo -> ignored
                {
                    "eventId": "ev-self",
                    "serverId": "srv-2",
                    "senderId": "wxid_bot_001",
                    "chatId": "wxid_alice",
                    "text": "echo",
                },
                # Unmentioned group message -> ignored when group_require_mention=True
                {
                    "eventId": "ev-grp-skip",
                    "serverId": "srv-3",
                    "senderId": "wxid_bob",
                    "roomId": "12345@chatroom",
                    "text": "just chatting",
                },
                # Mentioned group message -> accepted
                {
                    "eventId": "ev-grp-at",
                    "serverId": "srv-4",
                    "senderId": "wxid_bob",
                    "senderName": "Bob",
                    "roomId": "12345@chatroom",
                    "text": "@AstrBotWechat status?",
                    "mentions": ["wxid_bot_001"],
                },
                # Quoted reply to bot -> accepted
                {
                    "eventId": "ev-grp-reply",
                    "serverId": "srv-5",
                    "senderId": "wxid_carol",
                    "senderName": "Carol",
                    "roomId": "12345@chatroom",
                    "text": "tell me more",
                    "reply": {
                        "serverId": "srv-bot-0",
                        "senderId": "wxid_bot_001",
                        "text": "prior answer",
                    },
                },
            ]
        )

        # Wait for ack -> acked roundtrip
        await asyncio.wait_for(server.ack_event.wait(), timeout=2.0)
        assert server.received_acks[-1]["deliveryId"] == delivery_id
        await asyncio.sleep(0.05)
        assert adapter.client.acked_count == 1

        events = []
        while not event_queue.empty():
            events.append(event_queue.get_nowait())
        assert len(events) == 3

        dm_ev, grp_at_ev, grp_reply_ev = events
        assert dm_ev.get_message_type() == MessageType.FRIEND_MESSAGE
        assert dm_ev.session_id == "wxid_alice"
        assert dm_ev.message_str == "hello bot"

        assert grp_at_ev.get_message_type() == MessageType.GROUP_MESSAGE
        assert grp_at_ev.get_group_id() == "12345@chatroom"
        assert any(isinstance(c, At) and c.qq == "wxid_bot_001" for c in grp_at_ev.message_obj.message)

        assert grp_reply_ev.get_message_type() == MessageType.GROUP_MESSAGE
        assert any(isinstance(c, Reply) and c.id == "srv-bot-0" for c in grp_reply_ev.message_obj.message)

        assert server.frame_violations == []
    finally:
        await _shutdown_adapter(adapter, run_task, server)


async def test_outbound_message_chain_media_and_downloads() -> None:
    server = MockStreamServer()
    await server.start()
    event_queue: asyncio.Queue = asyncio.Queue()
    adapter = WeChatWebotPlatformAdapter(_adapter_config(server), event_queue=event_queue)
    run_task = asyncio.create_task(adapter.run())

    try:
        await adapter.client.wait_connected(timeout=5.0)
        adapter.client.config.chunk_size_bytes = 1024

        img_bytes = b"\x89PNG\r\n\x1a\nfake-image"
        voice_bytes = b"SILK_FAKE_VOICE"
        video_bytes = b"V" * 2500
        thumb_bytes = b"T" * 100
        file_bytes = b"F" * 2200

        chain = MessageChain(
            chain=[
                At(qq="wxid_alice", name="Alice"),
                Plain(text="check these files"),
                Image(file=f"base64://{base64.b64encode(img_bytes).decode('ascii')}"),
                Record(file=f"base64://{base64.b64encode(voice_bytes).decode('ascii')}", duration=3),
                Video(
                    file=f"base64://{base64.b64encode(video_bytes).decode('ascii')}",
                    cover=f"base64://{base64.b64encode(thumb_bytes).decode('ascii')}",
                    duration=5,
                ),
                File(
                    name="report.pdf",
                    file=f"base64://{base64.b64encode(file_bytes).decode('ascii')}",
                ),
            ]
        )

        session = MessageSession(
            platform_name="wechat_webot",
            message_type=MessageType.GROUP_MESSAGE,
            session_id="12345@chatroom",
        )
        results = await adapter.send_by_session(session, chain)
        assert len(results) == 5
        assert all(r["state"] == "SENT" for r in results)

        # Text + mention coalesced
        assert len(server.send_text_calls) == 1
        assert server.send_text_calls[0]["peer"] == "12345@chatroom"
        assert server.send_text_calls[0]["mentions"] == ["wxid_alice"]
        assert "@Alice" in server.send_text_calls[0]["text"]

        # Verify uploaded assets match byte-for-byte
        kinds = {v["kind"]: v for v in server.uploaded_assets.values()}
        assert kinds["image"]["data"] == img_bytes
        assert kinds["voice"]["data"] == voice_bytes
        assert kinds["voice"]["durationMs"] == 3000
        assert kinds["video"]["completed"] is True
        assert bytes(kinds["video"]["VIDEO"]) == video_bytes
        assert bytes(kinds["video"]["THUMBNAIL"]) == thumb_bytes
        assert kinds["video"]["meta"]["expectedVideoSha256"] == hashlib.sha256(video_bytes).hexdigest()
        assert kinds["file"]["completed"] is True
        assert bytes(kinds["file"]["data"]) == file_bytes
        assert kinds["file"]["meta"]["fileName"] == "report.pdf"
        assert kinds["file"]["meta"]["expectedSha256"] == hashlib.sha256(file_bytes).hexdigest()

        # Verify inbound media download RPCs
        server.download_payloads["downloadChatImageFileOnDevice:s-img"] = img_bytes
        server.download_payloads["downloadChatVoiceFileOnDevice:s-voi"] = voice_bytes
        server.download_payloads["downloadChatVideoFileOnDevice:s-vid"] = video_bytes
        server.download_payloads["downloadChatFileFileOnDevice:s-fil"] = file_bytes
        assert await adapter.client.download_chat_image("s-img") == img_bytes
        assert await adapter.client.download_chat_voice("s-voi") == voice_bytes
        assert await adapter.client.download_chat_video("s-vid") == video_bytes
        assert await adapter.client.download_chat_file("s-fil") == file_bytes

        # Directory queries
        assert await adapter.client.query_saved_conversations() == {"items": []}
        assert await adapter.client.query_saved_contacts() == {"items": []}
        assert await adapter.client.query_saved_chatrooms() == {"items": []}
        assert await adapter.client.query_saved_chatroom_members("12345@chatroom") == {
            "groupId": "12345@chatroom",
            "items": [],
        }

        assert server.frame_violations == []
    finally:
        await _shutdown_adapter(adapter, run_task, server)


async def test_unknown_send_polls_same_operation_id_and_raises_uncertain() -> None:
    server = MockStreamServer()
    await server.start()
    adapter = WeChatWebotPlatformAdapter(
        _adapter_config(server, poll_interval_ms=10, poll_max_attempts=3)
    )
    run_task = asyncio.create_task(adapter.run())

    try:
        await adapter.client.wait_connected(timeout=5.0)

        # Case 1: 202 MAY_HAVE_SENT -> poll UNKNOWN -> poll SENT (same operationId)
        server.next_send_status = 202
        server.next_send_initial_state = "MAY_HAVE_SENT"
        server.next_send_poll_states = ["UNKNOWN", "SENT"]
        res = await adapter.client.send_text("wxid_alice", "maybe once")
        assert res["state"] == "SENT"
        assert len(server.send_text_calls) == 1
        op_id = server.send_text_calls[0]["operationId"]
        assert [c["operationId"] for c in server.read_op_calls] == [op_id, op_id]

        # Case 2: stays UNKNOWN past max attempts -> raises DeliveryUncertainError, NO second send
        server.read_op_calls.clear()
        server.next_send_status = 202
        server.next_send_initial_state = "UNKNOWN"
        server.next_send_poll_states = ["UNKNOWN", "UNKNOWN", "UNKNOWN"]
        with pytest.raises(DeliveryUncertainError) as exc_info:
            await adapter.client.send_text("wxid_alice", "stays uncertain")
        assert len(server.send_text_calls) == 2
        op_id_2 = server.send_text_calls[1]["operationId"]
        assert exc_info.value.operation_id == op_id_2
        assert exc_info.value.state == "UNKNOWN"
        assert [c["operationId"] for c in server.read_op_calls] == [op_id_2, op_id_2, op_id_2]
        assert server.frame_violations == []
    finally:
        await _shutdown_adapter(adapter, run_task, server)


async def test_reconnect_with_fresh_ticket_on_retryable_close() -> None:
    server = MockStreamServer()
    await server.start()
    adapter = WeChatWebotPlatformAdapter(_adapter_config(server))
    run_task = asyncio.create_task(adapter.run())

    try:
        first_hello = await adapter.client.wait_connected(timeout=5.0)
        assert len(server.issued_tickets) == 1
        first_ticket = server.issued_tickets[0]["ticket"]

        await server.push_close(code="ServerRestart", reason="deploy", retryable=True, retry_after_ms=30)

        # Wait until reconnect finishes and a second ticket is issued
        for _ in range(50):
            if len(server.issued_tickets) >= 2 and adapter.client.is_connected:
                break
            await asyncio.sleep(0.05)

        assert len(server.issued_tickets) >= 2
        second_ticket = server.issued_tickets[1]["ticket"]
        assert second_ticket != first_ticket
        second_hello = await adapter.client.wait_connected(timeout=5.0)
        assert second_hello.connection_id != first_hello.connection_id
        assert adapter.client.reconnect_count >= 1
        assert server.frame_violations == []
    finally:
        await _shutdown_adapter(adapter, run_task, server)


async def test_fatal_stop_on_409_consumer_occupied() -> None:
    server = MockStreamServer()
    await server.start()
    server.next_open_error = (
        409,
        {
            "code": "StreamConsumerOccupied",
            "title": "Consumer already connected",
            "retryable": False,
        },
    )
    adapter = WeChatWebotPlatformAdapter(_adapter_config(server))

    try:
        with pytest.raises(StreamFatalError) as exc_info:
            await adapter.run()
        assert exc_info.value.status == 409
        assert exc_info.value.code == "StreamConsumerOccupied"
        assert adapter.fatal_error is exc_info.value
        # Must NOT retry after fatal 409
        assert adapter.client.ticket_exchange_count == 1
        assert adapter.client.reconnect_count == 0
    finally:
        await adapter.terminate()
        await server.stop()
