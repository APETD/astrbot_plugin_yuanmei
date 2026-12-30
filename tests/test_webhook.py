from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from typing import Any

import pytest
import pytest_asyncio
from astrbot.api.event import MessageChain
from astrbot.api.message_components import At, Image, Plain
from astrbot_plugin_yuanmei.yuanmei_adapter import (
    YuanmeiPlatformAdapter,
)
from astrbot_plugin_yuanmei.yuanmei_client import SendAck
from astrbot_plugin_yuanmei.yuanmei_event import YuanmeiMessageEvent

SECRET = "whsec_unit_test"


class FakeRequest:
    def __init__(
        self,
        *,
        payload: dict[str, Any] | None = None,
        secret: str = SECRET,
        timestamp: int | str | None = None,
        method: str = "POST",
        raw: bytes | None = None,
        signature: str | None = None,
    ) -> None:
        self.method = method
        self._raw = (
            raw
            if raw is not None
            else json.dumps(
                payload or {}, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
        )
        ts = str(int(time.time()) if timestamp is None else timestamp)
        if signature is None:
            signature = (
                "sha256="
                + hmac.new(
                    secret.encode("utf-8"),
                    ts.encode("ascii") + b"." + self._raw,
                    hashlib.sha256,
                ).hexdigest()
            )
        self.headers = {
            "x-yuanmei-timestamp": ts,
            "x-yuanmei-signature": signature,
            "x-yuanmei-event": "message.received",
        }

    async def get_data(self) -> bytes:
        return self._raw


def message_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "event": "message.received",
        "eventId": "evt-001",
        "accountId": "acct-1",
        "robotId": "bot-1",
        "robotName": "课程顾问",
        "conversationId": "R:10949759080209864",
        "conversationName": "2026 秋季招生群",
        "isGroup": True,
        "messageId": "msg-001",
        "senderId": "wm-user-1",
        "senderName": "张老师",
        "msgtype": "text",
        "content": "课程怎么收费",
        "imageUrl": "",
        "atList": [],
        "atMe": True,
        "createdAt": "2026-10-26T12:00:00.000Z",
    }
    payload.update(overrides)
    return payload


def base_config(tmp_path, **overrides: Any) -> dict[str, Any]:
    config: dict[str, Any] = {
        "id": "yuanmei_test",
        "webhook_uuid": "test-uuid-0123456789abcdef",
        "unified_webhook_mode": True,
        "yuanmei_api_base_url": "https://chatbot.example.test",
        "yuanmei_api_token": "test-token",
        "yuanmei_webhook_secret": SECRET,
        "yuanmei_account_id": "",
        "yuanmei_allowed_robot_ids": [],
        "yuanmei_allowed_conversation_ids": [],
        "yuanmei_group_trigger_mode": "mention_or_wake",
        "yuanmei_send_wait_seconds": 2,
        "_yuanmei_state_db": str(tmp_path / "state.sqlite3"),
    }
    config.update(overrides)
    return config


async def make_adapter(tmp_path, **overrides: Any) -> YuanmeiPlatformAdapter:
    return YuanmeiPlatformAdapter(
        base_config(tmp_path, **overrides),
        {},
        asyncio.Queue(),
    )


@pytest_asyncio.fixture
async def adapter(tmp_path):
    instance = await make_adapter(tmp_path)
    yield instance
    await instance.terminate()


@pytest.mark.asyncio
async def test_valid_webhook_enqueues_message_event(adapter):
    result = await adapter.webhook_callback(FakeRequest(payload=message_payload()))
    assert result == {}
    event = adapter._event_queue.get_nowait()
    assert isinstance(event, YuanmeiMessageEvent)
    assert event.message_str == "课程怎么收费"
    assert event.get_sender_id() == "wm-user-1"
    assert event.get_sender_name() == "张老师"
    assert event.get_group_id() == "R:10949759080209864"
    assert event.session_id == "bot-1:R:10949759080209864"
    assert (
        event.unified_msg_origin
        == "yuanmei_test:GroupMessage:bot-1:R:10949759080209864"
    )
    assert event.get_extra("yuanmei_event_id") == "evt-001"
    assert event.get_extra("yuanmei_robot_id") == "bot-1"
    assert event.get_extra("yuanmei_conversation_id") == "R:10949759080209864"
    messages = event.get_messages()
    assert isinstance(messages[0], At) and str(messages[0].qq) == "bot-1"
    assert isinstance(messages[1], Plain) and messages[1].text == "课程怎么收费"


@pytest.mark.asyncio
async def test_event_send_uses_source_event_sequence_in_keys(adapter, monkeypatch):
    from astrbot.core.utils.metrics import Metric

    async def noop_metric(*args, **kwargs):
        return None

    monkeypatch.setattr(Metric, "upload", staticmethod(noop_metric))
    assert await adapter.webhook_callback(FakeRequest(payload=message_payload())) == {}
    event = adapter._event_queue.get_nowait()
    sent: list[tuple[dict, str]] = []

    async def fake_send(payload, idem_key):
        sent.append((payload, idem_key))
        return SendAck("m-reply", "pending", False)

    adapter._client.send = fake_send  # type: ignore[method-assign]
    await event.send(MessageChain([Plain(text="回答一")]))
    await event.send(MessageChain([Plain(text="回答二")]))

    assert len(sent) == 2
    assert sent[0][0]["content"] == "回答一"
    assert sent[1][0]["content"] == "回答二"
    assert sent[0][1] != sent[1][1]
    assert all(key.startswith("astrbot-ym-") for _, key in sent)


@pytest.mark.asyncio
async def test_duplicate_event_id_is_ignored_even_with_new_signature(adapter):
    first = await adapter.webhook_callback(FakeRequest(payload=message_payload()))
    second = await adapter.webhook_callback(
        FakeRequest(payload=message_payload(), timestamp=int(time.time()) - 1)
    )
    assert first == {}
    assert second == {}
    assert adapter._event_queue.qsize() == 1


@pytest.mark.asyncio
async def test_bad_signature_and_expired_timestamp_are_rejected(adapter):
    bad = await adapter.webhook_callback(
        FakeRequest(payload=message_payload(), signature="sha256=" + "0" * 64)
    )
    assert bad[1] == 401
    expired = await adapter.webhook_callback(
        FakeRequest(payload=message_payload(), timestamp=int(time.time()) - 3600)
    )
    assert expired[1] == 401
    assert adapter._event_queue.empty()


@pytest.mark.asyncio
async def test_missing_secret_and_wrong_method(tmp_path):
    instance = await make_adapter(tmp_path, yuanmei_webhook_secret="")
    try:
        missing = await instance.webhook_callback(
            FakeRequest(payload=message_payload())
        )
        assert missing[1] == 503
        wrong_method = await instance.webhook_callback(
            FakeRequest(payload=message_payload(), method="GET")
        )
        assert wrong_method[1] == 405
        assert instance._event_queue.empty()
    finally:
        await instance.terminate()


@pytest.mark.asyncio
async def test_webhook_test_and_outbound_events_do_not_enter_model(adapter):
    for event_name in (
        "webhook.test",
        "message.sent",
        "message.failed",
        "task.reminded",
    ):
        payload = message_payload(event=event_name, eventId=f"evt-{event_name}")
        assert await adapter.webhook_callback(FakeRequest(payload=payload)) == {}
    assert adapter._event_queue.empty()


@pytest.mark.asyncio
async def test_missing_required_fields_return_400(adapter):
    payload = message_payload()
    payload.pop("robotId")
    result = await adapter.webhook_callback(FakeRequest(payload=payload))
    assert result[1] == 400
    assert adapter._event_queue.empty()


@pytest.mark.asyncio
async def test_whitelists_and_account_filter_ignore_without_enqueue(tmp_path):
    instance = await make_adapter(
        tmp_path,
        yuanmei_account_id="acct-expected",
        yuanmei_allowed_robot_ids=["bot-allowed"],
        yuanmei_allowed_conversation_ids=["R:allowed"],
    )
    try:
        cases = [
            message_payload(eventId="e1"),
            message_payload(eventId="e2", accountId="acct-expected"),
            message_payload(
                eventId="e3", accountId="acct-expected", robotId="bot-allowed"
            ),
            message_payload(
                eventId="e4",
                accountId="acct-expected",
                robotId="bot-allowed",
                conversationId="R:allowed",
            ),
        ]
        for payload in cases:
            assert await instance.webhook_callback(FakeRequest(payload=payload)) == {}
        assert instance._event_queue.qsize() == 1
    finally:
        await instance.terminate()


@pytest.mark.asyncio
async def test_group_trigger_all_requires_whitelist_and_forces_wake(tmp_path):
    instance = await make_adapter(
        tmp_path,
        yuanmei_group_trigger_mode="all",
        yuanmei_allowed_conversation_ids=["R:10949759080209864"],
    )
    try:
        payload = message_payload(atMe=False)
        assert await instance.webhook_callback(FakeRequest(payload=payload)) == {}
        event = instance._event_queue.get_nowait()
        assert event.is_wake is True
        assert event.is_at_or_wake_command is True
    finally:
        await instance.terminate()


@pytest.mark.asyncio
async def test_group_trigger_all_without_whitelist_falls_back_to_safe_mode(tmp_path):
    instance = await make_adapter(tmp_path, yuanmei_group_trigger_mode="all")
    try:
        payload = message_payload(atMe=False)
        assert await instance.webhook_callback(FakeRequest(payload=payload)) == {}
        event = instance._event_queue.get_nowait()
        assert event.is_wake is False
        assert not any(isinstance(component, At) for component in event.get_messages())
    finally:
        await instance.terminate()


@pytest.mark.asyncio
async def test_group_without_atme_or_mention_does_not_get_synthetic_at(adapter):
    payload = message_payload(atMe=False, content="普通聊天，不@任何人")
    assert await adapter.webhook_callback(FakeRequest(payload=payload)) == {}
    event = adapter._event_queue.get_nowait()
    assert not any(isinstance(component, At) for component in event.get_messages())


@pytest.mark.asyncio
async def test_old_at_me_matches_only_this_robots_configured_member_id(tmp_path):
    robot_id = "538aa401-3c24-42d9-a1ca-1e91797265ed"
    member_id = "wm-robot-1"
    instance = await make_adapter(
        tmp_path,
        yuanmei_robot_mention_ids=[f"{robot_id} = {member_id}", "bot-2=wm-robot-2"],
    )
    try:
        payload = message_payload(
            robotId=robot_id, atMe=False, atList=[{"user_id": member_id}]
        )
        assert await instance.webhook_callback(FakeRequest(payload=payload)) == {}
        event = instance._event_queue.get_nowait()
        messages = event.get_messages()
        assert isinstance(messages[0], At)
        assert messages[0].qq == event.get_self_id() == robot_id
        assert event.session_id == f"{robot_id}:{payload['conversationId']}"

        payload.update(eventId="evt-002", robotId="bot-2")
        assert await instance.webhook_callback(FakeRequest(payload=payload)) == {}
        event = instance._event_queue.get_nowait()
        assert not any(isinstance(component, At) for component in event.get_messages())
    finally:
        await instance.terminate()


@pytest.mark.asyncio
async def test_image_payload_maps_to_image_component(adapter):
    payload = message_payload(
        msgtype="image",
        content="图片消息",
        imageUrl="https://example.test/photo.png",
        atMe=True,
    )
    assert await adapter.webhook_callback(FakeRequest(payload=payload)) == {}
    event = adapter._event_queue.get_nowait()
    messages = event.get_messages()
    assert isinstance(messages[0], At)
    assert isinstance(messages[1], Image)
    assert messages[1].file == "https://example.test/photo.png"


@pytest.mark.asyncio
async def test_unsupported_msgtype_is_acknowledged_but_not_enqueued(adapter):
    payload = message_payload(msgtype="voice", content="语音消息")
    assert await adapter.webhook_callback(FakeRequest(payload=payload)) == {}
    assert adapter._event_queue.empty()


@pytest.mark.asyncio
async def test_private_message_is_marked_friend_message(adapter):
    payload = message_payload(isGroup=False, conversationId="S:12345", atMe=False)
    assert await adapter.webhook_callback(FakeRequest(payload=payload)) == {}
    event = adapter._event_queue.get_nowait()
    assert event.get_message_type().value == "FriendMessage"
    assert event.get_group_id() == ""
    assert event.is_private_chat() is True


@pytest.mark.asyncio
async def test_send_by_session_routes_to_encoded_yuanmei_conversation(
    adapter, monkeypatch
):
    from types import SimpleNamespace

    from astrbot.core.utils.metrics import Metric

    async def noop_metric(*args, **kwargs):
        return None

    monkeypatch.setattr(Metric, "upload", staticmethod(noop_metric))
    sent: list[tuple[dict, str]] = []

    async def fake_send(payload, idem_key):
        sent.append((payload, idem_key))
        return SendAck("m-proactive", "pending", False)

    adapter._client.send = fake_send  # type: ignore[method-assign]
    session = SimpleNamespace(session_id="bot-1:R:g1", message_type="GroupMessage")
    await adapter.send_by_session(session, MessageChain([Plain(text="定时提醒")]))
    assert len(sent) == 1
    assert sent[0][0]["robotId"] == "bot-1"
    assert sent[0][0]["conversationId"] == "R:g1"
    assert sent[0][0]["content"] == "定时提醒"

    bad_session = SimpleNamespace(session_id="bad-session", message_type="GroupMessage")
    with pytest.raises(ValueError):
        await adapter.send_by_session(
            bad_session, MessageChain([Plain(text="不应发送")])
        )


@pytest.mark.asyncio
async def test_missing_webhook_uuid_is_generated_and_mode_forced(tmp_path):
    config = base_config(tmp_path, webhook_uuid="", unified_webhook_mode=False)
    instance = YuanmeiPlatformAdapter(config, {}, asyncio.Queue())
    try:
        uuid_value = instance.config["webhook_uuid"]
        assert len(uuid_value) == 32
        int(uuid_value, 16)
        assert instance.config["unified_webhook_mode"] is True
    finally:
        await instance.terminate()
