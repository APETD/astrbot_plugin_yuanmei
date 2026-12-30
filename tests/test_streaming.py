from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from astrbot.api.event import MessageChain
from astrbot.api.message_components import At, Image, Json, Plain
from astrbot.api.platform import (
    AstrBotMessage,
    MessageMember,
    MessageType,
    PlatformMetadata,
)
from astrbot.core.utils.metrics import Metric
from astrbot_plugin_yuanmei.yuanmei_event import YuanmeiMessageEvent


@pytest.fixture
def stream_event(monkeypatch):
    inbound = AstrBotMessage()
    inbound.type = MessageType.FRIEND_MESSAGE
    inbound.sender = MessageMember("sender", "Sender")
    inbound.message = [Plain("prompt")]
    deliver_chain = AsyncMock()
    upload_metric = AsyncMock()
    monkeypatch.setattr(Metric, "upload", upload_metric)
    event = YuanmeiMessageEvent(
        message_str="prompt",
        message_obj=inbound,
        platform_meta=PlatformMetadata("yuanmei", "Yuanmei", "test"),
        session_id="test",
        adapter=SimpleNamespace(deliver_chain=deliver_chain),
        robot_id="bot-1",
        conversation_id="user-1",
        source_event_id="event-1",
    )
    return event, deliver_chain, upload_metric


@pytest.mark.asyncio
@pytest.mark.parametrize("use_fallback", [False, True])
async def test_stream_sends_one_visible_reply_in_component_order(
    stream_event, use_fallback
):
    event, deliver_chain, upload_metric = stream_event
    first = MessageChain([Plain("Text before ")])
    mention = At(qq="user-2")
    image = Image.fromURL("https://example.test/image.png")
    media = MessageChain([Plain("the image"), image])
    last = MessageChain([mention, Plain("text after")])

    async def frames():
        yield MessageChain([Plain("internal reasoning")], type="reasoning")
        yield first
        yield MessageChain([Plain("segment separator")], type="break")
        yield media
        yield MessageChain([Plain("tool arguments")], type="tool_call")
        yield MessageChain([Plain("token counts")], type="agent_stats")
        yield MessageChain(
            [Plain("base64 audio"), Json({"text": "speech"})], type="audio_chunk"
        )
        yield last
        deliver_chain.assert_not_called()

    await event.send_streaming(frames(), use_fallback)
    await asyncio.sleep(0)

    deliver_chain.assert_awaited_once_with(
        robot_id="bot-1",
        conversation_id="user-1",
        chain=[
            Plain("Text before "),
            Plain("the image"),
            image,
            mention,
            Plain("text after"),
        ],
        source_key="event-1:1",
    )
    upload_metric.assert_awaited_once()
    assert event._has_send_oper
    assert first.chain == [Plain("Text before ")]


@pytest.mark.asyncio
async def test_non_visible_stream_leaves_reply_sequence_unused(stream_event):
    event, deliver_chain, upload_metric = stream_event

    async def frames():
        yield MessageChain(type="break")
        yield MessageChain([Plain("private")], type="reasoning")
        yield MessageChain([Json({"private": True})])
        yield MessageChain([Plain("\n ")])

    await event.send_streaming(frames())
    await asyncio.sleep(0)

    deliver_chain.assert_not_called()
    upload_metric.assert_not_called()
    assert not event._has_send_oper

    image = Image.fromURL("https://example.test/image.png")

    async def image_frames():
        yield MessageChain([image])

    await event.send_streaming(image_frames())
    await asyncio.sleep(0)
    assert deliver_chain.await_args.kwargs["source_key"] == "event-1:1"
    assert deliver_chain.await_args.kwargs["chain"] == [image]
    upload_metric.assert_awaited_once()


@pytest.mark.asyncio
async def test_stream_error_propagates_without_sending_a_partial_reply(stream_event):
    event, deliver_chain, upload_metric = stream_event

    async def frames():
        yield MessageChain([Plain("partial answer")])
        raise RuntimeError("provider interrupted")

    with pytest.raises(RuntimeError, match="provider interrupted"):
        await event.send_streaming(frames())

    deliver_chain.assert_not_called()
    upload_metric.assert_not_called()
