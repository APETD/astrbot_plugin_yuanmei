"""AstrBot platform adapter for Yuanmei BOT (WeCom external groups).

Inbound: Yuanmei signs a ``message.received`` webhook.  This adapter verifies
it, de-duplicates the event, maps it to an AstrBot message event, and ACKs
quickly.  The AstrBot pipeline then runs the configured model / Agent normally.

Outbound: ``YuanmeiMessageEvent.send`` writes a durable outbox row and a
background worker calls Yuanmei's Open API.  Every retry reuses the same
Idempotency-Key.  A 202 response only means "accepted by Yuanmei's queue".
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
import secrets
import time
import uuid
from collections.abc import Iterable
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from typing import Any

from astrbot.api import logger
from astrbot.api.message_components import At, AtAll, Image, Plain
from astrbot.api.platform import (
    AstrBotMessage,
    Group,
    MessageMember,
    MessageType,
    Platform,
    PlatformMetadata,
    register_platform_adapter,
)
from astrbot.api.util import get_astrbot_plugin_data_path
from astrbot.core.utils.webhook_utils import log_webhook_info

from .yuanmei_client import SendAck, YuanmeiAPIError, YuanmeiClient
from .yuanmei_event import YuanmeiMessageEvent
from .yuanmei_store import OutboxPayloadConflict, YuanmeiStore, check_outbox_payload

ADAPTER_NAME = "yuanmei"
PLUGIN_DATA_SUBDIR = "astrbot_plugin_yuanmei"
MAX_WEBHOOK_BODY_BYTES = 256 * 1024
MAX_TEXT_CHARS = 2000
DEFAULT_TEXT_CHUNK_CHARS = 1800
MAX_IMAGE_BYTES = 5 * 1024 * 1024
MAX_AT_USER_IDS = 50
IDEMPOTENCY_WINDOW_SECONDS = 24 * 60 * 60
TIMESTAMP_TOLERANCE_SECONDS = 300
MAX_POLL_INTERVAL_SECONDS = 0.5
AT_ALL_IDS = {"0", "all", "@all", "notify@all"}

YUANMEI_DEFAULT_CONFIG: dict[str, Any] = {
    "unified_webhook_mode": True,
    "webhook_uuid": "",
    "yuanmei_api_base_url": "https://chatbot.apetd.com",
    "yuanmei_api_token": "",
    "yuanmei_webhook_secret": "",
    "yuanmei_account_id": "",
    "yuanmei_allowed_robot_ids": [],
    "yuanmei_robot_mention_ids": [],
    "yuanmei_allowed_conversation_ids": [],
    "yuanmei_group_trigger_mode": "mention_or_wake",
    "yuanmei_text_chunk_size": DEFAULT_TEXT_CHUNK_CHARS,
    "yuanmei_max_send_attempts": 10,
    "yuanmei_send_wait_seconds": 15,
    "yuanmei_dedup_ttl_days": 7,
}

YUANMEI_CONFIG_METADATA: dict[str, dict[str, Any]] = {
    "yuanmei_api_base_url": {
        "description": "猿媒 API Base URL",
        "type": "string",
        "hint": "默认 https://chatbot.apetd.com；私有化部署请填自己的猿媒BOT 地址。",
    },
    "yuanmei_api_token": {
        "description": "猿媒 REST API Token",
        "type": "string",
        "hint": "开放平台 → API 接入 → 发送与令牌，勾选 send 权限。只保存在 AstrBot 配置中。",
        "secret": True,
        "show_key": True,
    },
    "yuanmei_webhook_secret": {
        "description": "回调签名密钥",
        "type": "string",
        "hint": "猿媒「事件回调」保存后生成的 whsec_ 密钥，只显示一次。用于校验 X-Yuanmei-Signature。",
        "secret": True,
        "show_key": True,
    },
    "yuanmei_account_id": {
        "description": "工作空间 accountId（可选）",
        "type": "string",
        "hint": "填写后只接收该 accountId 的事件，防止回调地址误配到别的工作空间。可在真实回调或猿媒数据中核对。",
    },
    "yuanmei_allowed_robot_ids": {
        "description": "允许接入的机器人 ID（可选）",
        "type": "list",
        "items": {"type": "string"},
        "hint": "为空表示不额外限制。一个工作空间有多个机器人时，用于只让指定机器人交给 AstrBot。",
    },
    "yuanmei_robot_mention_ids": {
        "description": "机器人企微成员 ID（兼容旧版回调，可选）",
        "type": "list",
        "items": {"type": "string"},
        "hint": "每项为 robotId=企微成员ID，分别填写猿媒机器人 ID 和该机器人本人的企微成员 ID（如 user_id 或 uin）。新版回调正确发送 atMe 时留空即可。",
    },
    "yuanmei_allowed_conversation_ids": {
        "description": "允许接入的会话 ID（可选）",
        "type": "list",
        "items": {"type": "string"},
        "hint": "例如 R:1094... 的客户群。为空表示不额外限制；强烈建议上线初期填写白名单。",
    },
    "yuanmei_group_trigger_mode": {
        "description": "群消息触发策略",
        "type": "string",
        "options": ["mention_or_wake", "all"],
        "labels": ["@机器人或唤醒前缀", "指定会话全部消息"],
        "hint": "默认等同 AstrBot 群聊唤醒规则：@机器人或唤醒前缀。选 all 时必须在白名单里指定会话，否则不生效。",
    },
    "yuanmei_text_chunk_size": {
        "description": "文本分段上限（UTF-16 字符）",
        "type": "int",
        "hint": "猿媒单条文本最多 2000 字；默认 1800，适配器按段落/标点安全拆成多条。",
    },
    "yuanmei_max_send_attempts": {
        "description": "发送最大尝试次数",
        "type": "int",
        "hint": "包括首次发送；默认 10（最大 10）。只重试超时、队列满、429、5xx 等可重试失败，始终复用同一幂等键。",
    },
    "yuanmei_send_wait_seconds": {
        "description": "等待入队结果秒数",
        "type": "int",
        "hint": "适配器把消息交给本地 outbox 后等待猿媒返回 messageId 的最长时间；超时后 outbox 仍会继续重试。",
    },
    "yuanmei_dedup_ttl_days": {
        "description": "入站 eventId 去重保留天数",
        "type": "int",
        "hint": "默认 7 天；同一事件被重试或人工重放时直接 2xx，不再次触发模型。",
    },
}


# ---------------------------------------------------------------------------
# Pure helpers (kept at module level so protocol rules are easy to unit test)
# ---------------------------------------------------------------------------


def verify_webhook_signature(
    secret: str,
    timestamp: str,
    raw_body: bytes,
    signature: str,
    *,
    now: float | None = None,
    tolerance_seconds: int = TIMESTAMP_TOLERANCE_SECONDS,
) -> str | None:
    """Verify Yuanmei's webhook signature.

    Returns ``None`` on success, otherwise a short machine-readable reason.
    The signature covers ``timestamp + "." + raw request body``; the nonce
    header is not signed and must not replace eventId de-duplication.
    """

    if not secret:
        return "missing_secret"
    timestamp = str(timestamp or "").strip()
    if not timestamp.isascii() or not timestamp.isdigit():
        return "timestamp_missing"
    current = time.time() if now is None else now
    if abs(current - int(timestamp)) > tolerance_seconds:
        return "timestamp_expired"
    signed = timestamp.encode("ascii") + b"." + raw_body
    expected = (
        "sha256=" + hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    )
    if not hmac.compare_digest(
        expected.encode("ascii"),
        str(signature or "").encode("utf-8"),
    ):
        return "signature_mismatch"
    return None


def split_text(text: str, limit_chars: int = DEFAULT_TEXT_CHUNK_CHARS) -> list[str]:
    """Split text into ordered chunks not exceeding Yuanmei's length limit.

    The limit is measured in UTF-16 code units (the unit a JavaScript backend
    normally uses for ``content.length``), so an emoji counts as two.  The
    splitter prefers a newline or sentence punctuation in the latter part of a
    chunk, and never splits a Python code point (and therefore never splits a
    surrogate pair).
    """

    if not isinstance(text, str):
        return []
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    limit = max(1, min(int(limit_chars), MAX_TEXT_CHARS))
    chunks: list[str] = []
    while text:
        if len(text.encode("utf-16-le")) // 2 <= limit:
            remainder = text.strip()
            if remainder:
                chunks.append(remainder)
            break

        units = 0
        cut = 0
        for index, char in enumerate(text):
            char_units = 2 if ord(char) > 0xFFFF else 1
            if units + char_units > limit:
                break
            units += char_units
            cut = index + 1
        cut = max(1, cut)

        window = text[:cut]
        min_break = max(1, int(cut * 0.6))
        best_break = -1
        for separator in (
            "\n",
            "。",
            "！",
            "？",
            "；",
            ".",
            "!",
            "?",
            ";",
            "，",
            ",",
            " ",
        ):
            position = window.rfind(separator, min_break)
            if position >= 0:
                best_break = max(best_break, position + 1)
        if best_break > 0:
            cut = best_break

        chunk = text[:cut].strip()
        if chunk:
            chunks.append(chunk)
        text = text[cut:].lstrip()
    return chunks


def detect_image_mime(data: bytes) -> str | None:
    """Recognize the image formats accepted by Yuanmei's upload endpoint."""

    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def make_session_id(robot_id: str, conversation_id: str) -> str:
    """Build an AstrBot session id that also carries the Yuanmei target."""

    return f"{robot_id}:{conversation_id}"


def parse_session_id(session_id: str) -> tuple[str, str] | None:
    """Inverse of :func:`make_session_id` (robot IDs must not contain ':')."""

    robot_id, separator, conversation_id = str(session_id or "").partition(":")
    if not separator or not robot_id or not conversation_id:
        return None
    return robot_id, conversation_id


def make_idempotency_key(instance_id: str, source_key: str, sequence: int) -> str:
    """Create a stable key for one logical outbound chunk.

    Yuanmei limits keys to 120 characters.  A SHA-256 digest keeps the key
    compact and free of user-controlled characters / URLs.
    """

    raw = f"{instance_id}\0{source_key}\0{sequence}".encode()
    return "astrbot-ym-" + hashlib.sha256(raw).hexdigest()[:48]


def _as_id_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        items: Iterable[Any] = re.split(r"[,，;；\n\r]+", value)
    elif isinstance(value, (list, tuple, set)):
        items = value
    else:
        items = [value]
    result: list[str] = []
    for item in items:
        text = str(item or "").strip()
        if text and text not in result:
            result.append(text)
    return result


def _mention_id(value: Any) -> str:
    if isinstance(value, str) or type(value) is int:
        return str(value).strip()
    return ""


def _at_ids(entries: list[Any]) -> set[str]:
    values: set[str] = set()
    for entry in entries:
        member_id = _mention_id(entry)
        if isinstance(entry, dict):
            for key in ("uin", "user_id", "userId", "userid", "wxid", "id", "openid"):
                member_id = _mention_id(entry.get(key))
                if member_id:
                    break
        if member_id and member_id.casefold() not in AT_ALL_IDS:
            values.add(member_id)
    return values


def is_at_me(payload: dict[str, Any], *, mention_user_id: str = "") -> bool:
    """Recognize explicit @me, legacy member IDs, and text-only Windows mentions."""

    for key in ("atMe", "at_me", "atSelf"):
        if payload.get(key) is True:
            return True
    at_list = payload.get("atList")
    if isinstance(at_list, list) and at_list:
        robot_id = str(payload.get("robotId") or "").strip()
        own_ids = {robot_id, mention_user_id} - {""}
        return not own_ids.isdisjoint(_at_ids(at_list))

    robot_name = str(payload.get("robotName") or "").strip()
    content = payload.get("content")
    return bool(
        robot_name
        and isinstance(content, str)
        and re.search(rf"(?<![\w@])@{re.escape(robot_name)}(?=\s|$)", content)
    )


def _parse_timestamp(value: Any) -> int:
    if isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip())
            return int(parsed.timestamp())
        except ValueError:
            pass
    return int(time.time())


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


register_yuanmei_adapter = register_platform_adapter(
    ADAPTER_NAME,
    "猿媒BOT（企业微信外部群）Webhook 适配器",
    default_config_tmpl=YUANMEI_DEFAULT_CONFIG,
    adapter_display_name="猿媒BOT",
    support_streaming_message=False,
    config_metadata=YUANMEI_CONFIG_METADATA,
)


class YuanmeiPlatformAdapter(Platform):
    """Platform adapter bridging Yuanmei BOT webhooks and Open API."""

    def __init__(
        self,
        platform_config: dict,
        platform_settings: dict,
        event_queue: asyncio.Queue,
    ) -> None:
        super().__init__(platform_config, event_queue)
        self.settings = platform_settings or {}
        self._ensure_webhook_config()

        self._instance_id = str(self.config.get("id") or ADAPTER_NAME)
        self.api_base_url = str(
            self.config.get("yuanmei_api_base_url") or "https://chatbot.apetd.com"
        ).strip()
        self.api_token = str(self.config.get("yuanmei_api_token") or "").strip()
        self.webhook_secret = str(
            self.config.get("yuanmei_webhook_secret") or ""
        ).strip()
        self.expected_account_id = str(
            self.config.get("yuanmei_account_id") or ""
        ).strip()
        self._allowed_robot_ids = set(
            _as_id_list(self.config.get("yuanmei_allowed_robot_ids"))
        )
        self._robot_mention_ids: dict[str, str] = {}
        for entry in _as_id_list(self.config.get("yuanmei_robot_mention_ids")):
            robot_id, _, member_id = entry.partition("=")
            robot_id = robot_id.strip()
            member_id = member_id.strip()
            if robot_id and member_id and member_id.casefold() not in AT_ALL_IDS:
                self._robot_mention_ids[robot_id] = member_id
        self._allowed_conversation_ids = _as_id_list(
            self.config.get("yuanmei_allowed_conversation_ids")
        )
        allowed_conversations = set(self._allowed_conversation_ids)
        self._allowed_conversation_ids = allowed_conversations

        mode = str(
            self.config.get("yuanmei_group_trigger_mode") or "mention_or_wake"
        ).strip()
        if mode not in {"mention_or_wake", "all"}:
            logger.warning(
                "未知的 yuanmei_group_trigger_mode=%r，已回退到 mention_or_wake", mode
            )
            mode = "mention_or_wake"
        self._group_trigger_mode = mode
        if mode == "all" and not allowed_conversations:
            logger.warning(
                "yuanmei_group_trigger_mode=all 需要同时配置 yuanmei_allowed_conversation_ids；"
                "未配置白名单，已回退到 mention_or_wake 以避免对全部群消息自动回复。"
            )
            self._group_trigger_mode = "mention_or_wake"

        self._text_chunk_size = self._bounded_int(
            "yuanmei_text_chunk_size", 1800, 200, 2000
        )
        self._max_send_attempts = self._bounded_int(
            "yuanmei_max_send_attempts", 10, 1, 10
        )
        self._send_wait_seconds = float(
            self._bounded_int("yuanmei_send_wait_seconds", 15, 1, 60)
        )
        dedup_days = self._bounded_int("yuanmei_dedup_ttl_days", 7, 1, 90)
        self._dedup_ttl_seconds = float(dedup_days * 24 * 60 * 60)

        self._store = YuanmeiStore(self._state_db_path())
        recovered = self._store.reset_sending(
            now=time.time(), instance_id=self._instance_id
        )
        self._store.prune_terminal_outbox(now=time.time())
        if recovered:
            logger.info("猿媒BOT 适配器恢复了 %s 条上次中断的待发消息", recovered)

        self._client = YuanmeiClient(
            api_base_url=self.api_base_url,
            api_token=self.api_token,
        )
        self._shutdown_event = asyncio.Event()
        self._outbox_wakeup = asyncio.Event()
        self._worker_task: asyncio.Task | None = None
        self._closed = False

        if not self.webhook_secret:
            logger.error(
                "猿媒BOT 适配器 %s 缺少 yuanmei_webhook_secret，Webhook 将拒绝所有请求，直到配置密钥。",
                self._instance_id,
            )
        if not self.api_token:
            logger.error(
                "猿媒BOT 适配器 %s 缺少 yuanmei_api_token，暂时无法回复猿媒消息。",
                self._instance_id,
            )

    # ------------------------------------------------------------------ config
    def _bounded_int(self, key: str, default: int, minimum: int, maximum: int) -> int:
        try:
            value = int(self.config.get(key, default))
        except (TypeError, ValueError):
            value = default
        return max(minimum, min(maximum, value))

    def _ensure_webhook_config(self) -> None:
        """Force unified webhook mode and persist a generated capability UUID.

        AstrBot only auto-generates webhook_uuid for its built-in platform
        type allowlist.  Third-party adapter types (such as ``yuanmei``) have
        to provide one themselves.  The UUID is not an authentication secret
        on its own: the signed webhook headers still have to verify.
        """

        changed = False
        if self.config.get("unified_webhook_mode") is not True:
            self.config["unified_webhook_mode"] = True
            changed = True
        if not str(self.config.get("webhook_uuid") or "").strip():
            self.config["webhook_uuid"] = secrets.token_hex(16)
            changed = True
        if not changed:
            return
        try:
            from astrbot.core import astrbot_config

            astrbot_config.save_config()
        except Exception as exc:  # noqa: BLE001 - persistence must not break startup
            logger.warning(
                "已生成猿媒BOT webhook_uuid，但保存 AstrBot 配置失败（本次运行仍可使用）: %s",
                exc,
            )

    def _state_db_path(self) -> Path:
        override = self.config.get("_yuanmei_state_db")
        if override:
            return Path(str(override))
        safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", self._instance_id)[:40] or "default"
        digest = hashlib.sha256(self._instance_id.encode()).hexdigest()[:12]
        return (
            Path(get_astrbot_plugin_data_path())
            / PLUGIN_DATA_SUBDIR
            / f"state-{safe_id}-{digest}.sqlite3"
        )

    # -------------------------------------------------------------- platform API
    def meta(self) -> PlatformMetadata:
        return PlatformMetadata(
            name=ADAPTER_NAME,
            description="猿媒BOT（企业微信外部群）Webhook 适配器",
            id=self._instance_id,
            adapter_display_name="猿媒BOT",
            support_streaming_message=False,
            support_proactive_message=True,
        )

    async def run(self) -> None:
        """Keep the adapter alive; inbound work arrives through webhook_callback."""

        self._ensure_worker()
        webhook_uuid = str(self.config.get("webhook_uuid") or "")
        if webhook_uuid:
            with suppress(Exception):
                log_webhook_info(f"{self._instance_id}(猿媒BOT)", webhook_uuid)
        else:  # pragma: no cover - _ensure_webhook_config always fills this
            logger.error("猿媒BOT 适配器缺少 webhook_uuid，无法接收统一 Webhook")
        await self._shutdown_event.wait()

    async def terminate(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._shutdown_event.set()
        self._outbox_wakeup.set()
        task, self._worker_task = self._worker_task, None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await task
        with suppress(Exception):
            await self._client.close()
        with suppress(Exception):
            self._store.close()

    async def send_by_session(self, session, message_chain) -> None:
        """Proactive/cron send path.  Session id encodes robotId:conversationId."""

        parsed = parse_session_id(getattr(session, "session_id", ""))
        if parsed is None:
            raise ValueError(
                "无法从会话 ID 解析猿媒目标；期望格式为 <robotId>:<conversationId>"
            )
        robot_id, conversation_id = parsed
        await self.deliver_chain(
            robot_id=robot_id,
            conversation_id=conversation_id,
            chain=message_chain.chain,
            source_key=None,
        )
        await super().send_by_session(session, message_chain)

    # ----------------------------------------------------------------- ingress
    async def webhook_callback(self, request: Any) -> Any:
        """Handle Yuanmei's signed, unified-webhook callback.

        This method never runs a model and never returns Yuanmei's ``reply``
        shortcut.  It persists a dedupe record, puts an in-process event in
        AstrBot's queue, and immediately returns 2xx JSON.
        """

        if getattr(request, "method", "") != "POST":
            return {"error": "method not allowed"}, 405

        headers = request.headers
        declared_length = str(headers.get("content-length") or "").strip()
        if (
            declared_length.isascii()
            and declared_length.isdigit()
            and int(declared_length) > MAX_WEBHOOK_BODY_BYTES
        ):
            return {"error": "payload too large"}, 413
        raw_body = await request.get_data()
        if len(raw_body) > MAX_WEBHOOK_BODY_BYTES:
            return {"error": "payload too large"}, 413
        error = verify_webhook_signature(
            self.webhook_secret,
            str(headers.get("x-yuanmei-timestamp") or ""),
            raw_body,
            str(headers.get("x-yuanmei-signature") or ""),
            now=time.time(),
        )
        if error:
            if error == "missing_secret":
                logger.error("猿媒BOT Webhook 未配置签名密钥，拒绝请求")
                return {"error": "webhook not configured"}, 503
            logger.warning("猿媒BOT Webhook 验签失败: %s", error)
            return {"error": "invalid signature"}, 401

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            logger.warning("猿媒BOT Webhook 请求体不是合法 JSON")
            return {"error": "bad json"}, 400
        if not isinstance(payload, dict):
            return {"error": "bad json"}, 400

        # Only message.received can lead to a reply. webhook.test and every
        # other subscribed event are acknowledged without entering the model.
        if payload.get("event") != "message.received":
            return {}

        try:
            return await self._accept_message_event(payload)
        except ValueError as exc:
            logger.warning("猿媒BOT Webhook 缺少必要字段或消息无效: %s", exc)
            return {"error": "invalid payload"}, 400

    async def _accept_message_event(self, payload: dict[str, Any]) -> dict[str, Any]:
        account_id = str(payload.get("accountId") or "").strip()
        robot_id = str(payload.get("robotId") or "").strip()
        conversation_id = str(payload.get("conversationId") or "").strip()
        sender_id = str(payload.get("senderId") or "").strip()
        event_id = str(payload.get("eventId") or payload.get("messageId") or "").strip()
        if not robot_id or not conversation_id or not sender_id or not event_id:
            raise ValueError("robotId/conversationId/senderId/eventId 不能为空")
        if self.expected_account_id and account_id != self.expected_account_id:
            logger.warning(
                "猿媒BOT Webhook accountId 与配置不匹配，已忽略: got=%s",
                account_id or "<empty>",
            )
            return {}
        if self._allowed_robot_ids and robot_id not in self._allowed_robot_ids:
            return {}
        if (
            self._allowed_conversation_ids
            and conversation_id not in self._allowed_conversation_ids
        ):
            return {}
        if sender_id == "robot":
            return {}

        msgtype = str(payload.get("msgtype") or "").strip()
        if msgtype == "text":
            content = payload.get("content")
            if not isinstance(content, str) or not content.strip():
                return {}
        elif msgtype == "image":
            image_url = str(payload.get("imageUrl") or "").strip()
            if not image_url.startswith(("http://", "https://")):
                logger.warning("猿媒BOT 图片事件缺少可用 imageUrl，已忽略")
                return {}
        else:
            # Yuanmei currently has no media/file URL for these events.  Ack
            # them so they do not enter the retry queue, but do not fabricate
            # an empty model input.
            logger.debug("忽略暂不支持的猿媒BOT 消息类型: %s", msgtype)
            return {}

        event = self._build_event(payload)
        dedupe_key = hashlib.sha256(f"{account_id}\0{event_id}".encode()).hexdigest()
        now = time.time()
        inserted = await asyncio.to_thread(
            self._store.record_inbound,
            dedupe_key,
            now=now,
            ttl_seconds=self._dedup_ttl_seconds,
        )
        if not inserted:
            logger.info("猿媒BOT 收到重复事件，已去重并返回 2xx: eventId=%s", event_id)
            return {}

        try:
            self.commit_event(event)
        except Exception:
            # Do not leave a dedupe entry behind if handing the event to
            # AstrBot's queue failed; let Yuanmei retry the delivery.
            with suppress(Exception):
                await asyncio.to_thread(self._store.forget_inbound, dedupe_key)
            raise
        logger.info(
            "猿媒BOT 消息已进入 AstrBot 队列: eventId=%s robotId=%s conversationId=%s",
            event_id,
            robot_id,
            conversation_id,
        )
        return {}

    def _build_event(self, payload: dict[str, Any]) -> YuanmeiMessageEvent:
        robot_id = str(payload.get("robotId") or "").strip()
        robot_name = str(payload.get("robotName") or "").strip()
        conversation_id = str(payload.get("conversationId") or "").strip()
        conversation_name = str(payload.get("conversationName") or "").strip()
        sender_id = str(payload.get("senderId") or "").strip()
        sender_name = str(payload.get("senderName") or "").strip() or sender_id
        event_id = str(payload.get("eventId") or payload.get("messageId") or "").strip()
        message_id = str(payload.get("messageId") or event_id).strip()
        is_group = bool(payload.get("isGroup"))
        msgtype = str(payload.get("msgtype") or "").strip()

        abm = AstrBotMessage()
        abm.type = MessageType.GROUP_MESSAGE if is_group else MessageType.FRIEND_MESSAGE
        abm.self_id = robot_id
        abm.session_id = make_session_id(robot_id, conversation_id)
        abm.message_id = message_id
        abm.timestamp = _parse_timestamp(payload.get("createdAt"))
        abm.sender = MessageMember(user_id=sender_id, nickname=sender_name)
        abm.raw_message = payload
        if is_group:
            abm.group = Group(
                group_id=conversation_id,
                group_name=conversation_name or None,
            )

        at_me = is_group and is_at_me(
            payload, mention_user_id=self._robot_mention_ids.get(robot_id, "")
        )
        abm.message = []
        if msgtype == "text":
            text = str(payload.get("content") or "")
            if at_me:
                # AstrBot's waking stage matches At.qq against self_id.  Using
                # robotId here makes an explicit Yuanmei atMe survive that
                # check even when iPad has stripped "@name" from content.
                abm.message.append(At(qq=robot_id, name=robot_name or None))
            abm.message.append(Plain(text=text))
            abm.message_str = text
        elif msgtype == "image":
            image_url = str(payload.get("imageUrl") or "").strip()
            if at_me:
                abm.message.append(At(qq=robot_id, name=robot_name or None))
            abm.message.append(Image.fromURL(image_url))
            abm.message_str = ""
        else:  # pragma: no cover - filtered in _accept_message_event
            raise ValueError("unsupported msgtype")

        force_wake = (
            is_group
            and self._group_trigger_mode == "all"
            and conversation_id in self._allowed_conversation_ids
        )
        event = YuanmeiMessageEvent(
            message_str=abm.message_str,
            message_obj=abm,
            platform_meta=self.meta(),
            session_id=abm.session_id,
            adapter=self,
            robot_id=robot_id,
            conversation_id=conversation_id,
            source_event_id=event_id,
            force_group_wake=force_wake,
        )
        event.set_extra("yuanmei_event_id", event_id)
        event.set_extra("yuanmei_robot_id", robot_id)
        event.set_extra("yuanmei_conversation_id", conversation_id)
        return event

    # ---------------------------------------------------------------- egress
    async def deliver_chain(
        self,
        *,
        robot_id: str,
        conversation_id: str,
        chain: list[Any],
        source_key: str | None,
    ) -> None:
        """Persist every Yuanmei payload first, then wait for the queue acks.

        A slow first chunk or a failed image upload must never prevent later
        chunks from being written to the durable outbox.
        """

        if not robot_id or not conversation_id:
            raise ValueError("robotId 和 conversationId 不能为空")

        is_group = str(conversation_id).startswith("R:")
        pending_text: list[str] = []
        pending_at: list[str] = []
        chunks: list[tuple[dict[str, Any], Image | None]] = []
        queued_ids: list[int] = []
        first_error: Exception | None = None

        def flush_text() -> None:
            text = "".join(pending_text)
            pending_text.clear()
            at_ids = self._normalize_at_ids(
                pending_at, is_group=is_group, robot_id=robot_id
            )
            pending_at.clear()
            if not text.strip():
                return
            for index, chunk in enumerate(split_text(text, self._text_chunk_size)):
                payload: dict[str, Any] = {
                    "robotId": robot_id,
                    "conversationId": conversation_id,
                    "type": "text",
                    "content": chunk,
                }
                if index == 0 and at_ids:
                    payload["atUserIds"] = at_ids
                chunks.append((payload, None))

        for component in chain:
            if isinstance(component, Plain):
                pending_text.append(str(getattr(component, "text", "") or ""))
            elif isinstance(component, AtAll):
                # Yuanmei's send API has no @all field; never silently broaden
                # a normal At into @all.
                logger.warning("猿媒BOT 不支持 @全体成员，已忽略该消息段")
            elif isinstance(component, At):
                qq = str(getattr(component, "qq", "") or "").strip()
                if is_group and qq and qq != "all":
                    pending_at.append(qq)
            elif isinstance(component, Image):
                flush_text()
                payload = {
                    "robotId": robot_id,
                    "conversationId": conversation_id,
                    "type": "image",
                }
                chunks.append((payload, component))
            else:
                logger.warning(
                    "猿媒BOT 适配器暂不支持消息段 %s，已忽略",
                    getattr(
                        getattr(component, "type", None),
                        "value",
                        type(component).__name__,
                    ),
                )
        flush_text()

        # Allocate every logical position before any image preparation can fail.
        keys = [
            self._outbound_key(source_key, sequence)
            for sequence in range(1, len(chunks) + 1)
        ]
        existing = (
            await asyncio.to_thread(
                self._store.get_outbox_by_keys, self._instance_id, keys
            )
            if source_key and keys
            else {}
        )
        # Older versions used a failed image's key for the next chunk. Detect
        # such conflicts before inserting any of the affected reply again.
        for key, (payload, image) in zip(keys, chunks):
            if key in existing:
                check_outbox_payload(
                    existing[key],
                    payload,
                    robot_id=robot_id,
                    conversation_id=conversation_id,
                    before_image_upload=image is not None,
                )

        for key, (payload, image) in zip(keys, chunks):
            image_sha256 = None
            if image is not None:
                try:
                    data, mime = await self._read_image(image)
                    image_sha256 = hashlib.sha256(data).hexdigest()
                    prior_job = existing.get(key)
                    if prior_job is not None and prior_job["image_sha256"] is not None:
                        check_outbox_payload(
                            prior_job,
                            payload,
                            robot_id=robot_id,
                            conversation_id=conversation_id,
                            image_sha256=image_sha256,
                        )
                        payload = json.loads(prior_job["payload_json"])
                    else:
                        payload["imageUrl"] = await self._upload_image(
                            data, mime, robot_id
                        )
                except OutboxPayloadConflict:
                    raise
                except Exception as exc:  # noqa: BLE001 - keep following segments
                    logger.error("猿媒BOT 图片准备失败，将继续发送后续文本: %s", exc)
                    if first_error is None:
                        first_error = exc
                    continue
            job = await asyncio.to_thread(
                self._store.enqueue_outbox,
                instance_id=self._instance_id,
                idem_key=key,
                robot_id=robot_id,
                conversation_id=conversation_id,
                payload=payload,
                image_sha256=image_sha256,
            )
            queued_ids.append(int(job["id"]))
            self._ensure_worker()
            self._outbox_wakeup.set()

        if queued_ids:
            deadline = asyncio.get_running_loop().time() + self._send_wait_seconds
            for job_id in queued_ids:
                try:
                    await self._wait_for_outbox(job_id, deadline=deadline)
                except Exception as exc:  # noqa: BLE001 - wait for every queued part
                    if first_error is None:
                        first_error = exc
        if first_error is not None:
            raise first_error

    def _outbound_key(self, source_key: str | None, sequence: int) -> str:
        if source_key:
            return make_idempotency_key(self._instance_id, source_key, sequence)
        return "astrbot-ym-" + uuid.uuid4().hex

    def _normalize_at_ids(
        self,
        values: Iterable[str],
        *,
        is_group: bool,
        robot_id: str,
    ) -> list[str]:
        if not is_group:
            return []
        result: list[str] = []
        for value in values:
            text = str(value or "").strip()
            if not text or text == "all" or text == robot_id:
                continue
            if text not in result:
                result.append(text)
            if len(result) >= MAX_AT_USER_IDS:
                break
        return result

    async def _read_image(self, component: Image) -> tuple[bytes, str]:
        try:
            path = Path(await component.convert_to_file_path())
            data = await asyncio.to_thread(path.read_bytes)
        except Exception as exc:
            raise RuntimeError(f"读取待发送图片失败: {exc}") from exc
        if not data:
            raise RuntimeError("待发送图片为空")
        if len(data) > MAX_IMAGE_BYTES:
            raise RuntimeError("图片超过猿媒 5MB 限制，未发送")
        mime = detect_image_mime(data)
        if mime is None:
            raise RuntimeError("猿媒仅支持 PNG/JPEG/GIF/WEBP 图片")
        return data, mime

    async def _upload_image(self, data: bytes, mime: str, robot_id: str) -> str:
        last_error: YuanmeiAPIError | None = None
        upload_attempts = 5
        for attempt in range(1, upload_attempts + 1):
            try:
                return await self._client.upload_image(data, mime, robot_id=robot_id)
            except YuanmeiAPIError as exc:
                last_error = exc
                if not exc.retryable or attempt >= upload_attempts:
                    break
                delay = max(exc.retry_after, min(30.0, 2.0 ** (attempt - 1)))
                await asyncio.sleep(delay)
        raise RuntimeError(f"图片上传到猿媒失败: {last_error or 'unknown error'}")

    async def _wait_for_outbox(self, outbox_id: int, *, deadline: float) -> SendAck:
        loop = asyncio.get_running_loop()
        while True:
            latest = await asyncio.to_thread(self._store.get_outbox, outbox_id)
            if latest is None:  # pragma: no cover - row cannot vanish while due
                raise RuntimeError("猿媒 outbox 任务丢失")
            if latest["status"] == "sent":
                return SendAck(
                    str(latest.get("message_id") or ""),
                    str(latest.get("provider_status") or "accepted"),
                )
            if latest["status"] == "failed":
                raise RuntimeError(
                    f"猿媒发送失败: {latest.get('last_error') or '未知错误'}"
                )
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError(
                    "猿媒发送仍在排队/重试；已落入 outbox，稍后可能送达，请查猿媒投递日志"
                )
            await asyncio.sleep(min(0.1, remaining))

    def _ensure_worker(self) -> None:
        if self._closed or self._shutdown_event.is_set():
            return
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = asyncio.create_task(
                self._outbox_loop(),
                name=f"yuanmei_outbox_{self._instance_id}",
            )

    async def _outbox_loop(self) -> None:
        last_prune = time.time()
        while not self._shutdown_event.is_set():
            try:
                job = await asyncio.to_thread(
                    self._store.claim_next_outbox,
                    now=time.time(),
                    instance_id=self._instance_id,
                )
                if job is None:
                    if time.time() - last_prune > 3600:
                        await asyncio.to_thread(
                            self._store.prune_terminal_outbox, now=time.time()
                        )
                        last_prune = time.time()
                    self._outbox_wakeup.clear()
                    try:
                        await asyncio.wait_for(
                            self._outbox_wakeup.wait(),
                            timeout=MAX_POLL_INTERVAL_SECONDS,
                        )
                    except TimeoutError:
                        pass
                    continue
                await self._process_outbox_job(job)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - keep the worker alive for later jobs
                logger.exception("猿媒BOT outbox worker 发生未预期错误")
                await asyncio.sleep(MAX_POLL_INTERVAL_SECONDS)

    async def _process_outbox_job(self, job: dict[str, Any]) -> None:
        outbox_id = int(job["id"])
        # claim_next_outbox() already consumed one attempt and recorded the
        # first-attempt wall clock before this HTTP request starts.
        attempt_number = int(job.get("attempts") or 0)
        now = time.time()
        if (
            attempt_number <= 0
        ):  # pragma: no cover - defensive, only claimed jobs arrive
            await asyncio.to_thread(
                self._store.mark_outbox_failed,
                outbox_id,
                error="outbox 任务未被正确领取，拒绝发送",
                attempts=0,
                now=now,
            )
            return
        first_attempt_at = job.get("first_attempt_at")
        if (
            first_attempt_at is not None
            and now - float(first_attempt_at) > IDEMPOTENCY_WINDOW_SECONDS
        ):
            await asyncio.to_thread(
                self._store.mark_outbox_failed,
                outbox_id,
                error="幂等键首次使用已超过猿媒 24 小时有效期，为避免重复发送不再自动重试",
                attempts=attempt_number,
                now=now,
            )
            return
        if attempt_number > self._max_send_attempts:
            await asyncio.to_thread(
                self._store.mark_outbox_failed,
                outbox_id,
                error="已达到发送最大尝试次数",
                attempts=attempt_number,
                now=now,
            )
            return
        try:
            payload = json.loads(str(job["payload_json"]))
            if not isinstance(payload, dict):
                raise TypeError("outbox payload is not an object")
        except (json.JSONDecodeError, ValueError, TypeError) as exc:
            await asyncio.to_thread(
                self._store.mark_outbox_failed,
                outbox_id,
                error=f"outbox payload 损坏: {exc}",
                attempts=attempt_number,
                now=now,
            )
            return

        try:
            ack = await self._client.send(payload, str(job["idem_key"]))
        except asyncio.CancelledError:
            raise
        except YuanmeiAPIError as exc:
            await self._record_outbox_failure(
                job,
                attempt_number,
                str(exc),
                retryable=exc.retryable,
                retry_after=exc.retry_after,
                now=time.time(),
            )
            return
        except Exception as exc:  # noqa: BLE001 - unexpected client failures are retryable
            logger.exception("猿媒BOT 发送任务出现未预期错误")
            await self._record_outbox_failure(
                job,
                attempt_number,
                f"{type(exc).__name__}: {exc}",
                retryable=True,
                retry_after=0.0,
                now=time.time(),
            )
            return

        ack_status = ack.status.strip().lower() or "pending"
        if ack_status not in {"pending", "accepted"}:
            reason = (
                f"猿媒返回状态 {ack.status}（messageId={ack.message_id}），"
                "不自动重发；请核对后人工处理"
            )
            await asyncio.to_thread(
                self._store.mark_outbox_failed,
                outbox_id,
                error=reason,
                attempts=attempt_number,
                now=time.time(),
            )
            logger.error(
                "猿媒BOT 发送未成功: messageId=%s status=%s duplicate=%s",
                ack.message_id,
                ack.status,
                ack.duplicate,
            )
            return
        await asyncio.to_thread(
            self._store.mark_outbox_sent,
            outbox_id,
            message_id=ack.message_id,
            provider_status=ack.status,
            attempts=attempt_number,
            now=time.time(),
        )
        logger.info(
            "猿媒BOT 发送请求已入队: robotId=%s conversationId=%s messageId=%s status=%s duplicate=%s",
            job.get("robot_id"),
            job.get("conversation_id"),
            ack.message_id or "<none>",
            ack.status,
            ack.duplicate,
        )

    async def _record_outbox_failure(
        self,
        job: dict[str, Any],
        attempt_number: int,
        error: str,
        *,
        retryable: bool,
        retry_after: float,
        now: float,
    ) -> None:
        outbox_id = int(job["id"])
        if retryable and attempt_number < self._max_send_attempts:
            base_delay = min(300.0, 5.0 * (2 ** (attempt_number - 1)))
            delay = min(300.0, max(base_delay, retry_after))
            await asyncio.to_thread(
                self._store.mark_outbox_retry,
                outbox_id,
                error=error,
                next_attempt_at=now + delay,
                attempts=attempt_number,
                now=now,
            )
            logger.warning(
                "猿媒BOT 发送失败（第 %s/%s 次），%.1f 秒后重试: %s",
                attempt_number,
                self._max_send_attempts,
                delay,
                error,
            )
            return
        await asyncio.to_thread(
            self._store.mark_outbox_failed,
            outbox_id,
            error=error,
            attempts=attempt_number,
            now=now,
        )
        logger.error(
            "猿媒BOT 发送已终止（尝试 %s 次）: %s",
            attempt_number,
            error,
        )
