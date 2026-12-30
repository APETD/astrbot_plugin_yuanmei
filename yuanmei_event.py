"""AstrBot event type for Yuanmei BOT conversations."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import TYPE_CHECKING

from astrbot.api.event import AstrMessageEvent, MessageChain
from astrbot.api.message_components import Image, Plain

if TYPE_CHECKING:
    from .yuanmei_adapter import YuanmeiPlatformAdapter


class YuanmeiMessageEvent(AstrMessageEvent):
    """An inbound Yuanmei message event.

    ``send`` translates AstrBot's message chain into Yuanmei's outbound API.
    Each call gets a deterministic source sequence so that the same logical
    response uses the same idempotency keys after a restart or replay.
    """

    def __init__(
        self,
        *,
        message_str: str,
        message_obj,
        platform_meta,
        session_id: str,
        adapter: YuanmeiPlatformAdapter,
        robot_id: str,
        conversation_id: str,
        source_event_id: str = "",
        force_group_wake: bool = False,
    ) -> None:
        super().__init__(message_str, message_obj, platform_meta, session_id)
        self.adapter = adapter
        self.robot_id = robot_id
        self.conversation_id = conversation_id
        self.source_event_id = source_event_id
        self._send_sequence = 0
        if force_group_wake:
            self.is_wake = True
            self.is_at_or_wake_command = True

    async def send(self, message: MessageChain) -> None:
        """Send an AstrBot message chain through Yuanmei's outbox."""

        self._send_sequence += 1
        source_key = (
            f"{self.source_event_id}:{self._send_sequence}"
            if self.source_event_id
            else None
        )
        await self.adapter.deliver_chain(
            robot_id=self.robot_id,
            conversation_id=self.conversation_id,
            chain=message.chain,
            source_key=source_key,
        )
        await super().send(message)

    async def send_streaming(
        self,
        generator: AsyncGenerator[MessageChain, None],
        use_fallback: bool = False,
    ) -> None:
        """Collapse a stream into one non-streaming Yuanmei reply.

        Yuanmei has no streaming message-edit API and buffers the completed
        answer for either AstrBot fallback setting.
        """

        buffer = MessageChain()
        async for chain in generator:
            # AstrBot yields visible content in untyped chains. Typed frames
            # can contain reasoning, tool metadata, or base64 audio as Plain.
            if chain.type is None:
                buffer.chain.extend(chain.chain)

        if any(
            isinstance(component, Image)
            or (isinstance(component, Plain) and component.text.strip())
            for component in buffer.chain
        ):
            # The outbox joins text in order and flushes it before each image.
            # send() also records the delivery metric and sent flag.
            await self.send(buffer)
