"""Async HTTP client for Yuanmei BOT's outbound Open API.

Only the two endpoints needed by a platform adapter are wrapped:

* ``POST /api/v1/open/send`` — enqueue a message to a conversation.
* ``POST /api/v1/open/upload`` — turn local image bytes into a public URL.

The client deliberately does not retry requests itself.  Retries belong to the
outbox worker so that the same ``Idempotency-Key`` is reused across process
restarts and transient failures.
"""

from __future__ import annotations

import email.utils
import time
from dataclasses import dataclass
from datetime import UTC
from typing import Any
from urllib.parse import urlsplit

import httpx

SEND_PATH = "/api/v1/open/send"
UPLOAD_PATH = "/api/v1/open/upload"
MAX_RETRY_AFTER_SECONDS = 300.0


class YuanmeiAPIError(Exception):
    """A classified error returned by, or while calling, Yuanmei."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retryable: bool = False,
        retry_after: float = 0.0,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable
        self.retry_after = retry_after


@dataclass(frozen=True)
class SendAck:
    """An accepted send request.  ``accepted`` is not a delivery receipt."""

    message_id: str
    status: str
    duplicate: bool = False


def parse_retry_after(
    value: str | None,
    *,
    now: float | None = None,
) -> float:
    """Parse a Retry-After header into a bounded number of seconds."""

    if not value:
        return 0.0
    text = value.strip()
    try:
        seconds = float(text)
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(text)
        except (TypeError, ValueError, OverflowError):
            return 0.0
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        seconds = when.timestamp() - (time.time() if now is None else now)
    if seconds <= 0:
        return 0.0
    return min(seconds, MAX_RETRY_AFTER_SECONDS)


def is_retryable_status(status_code: int) -> bool:
    """Classify HTTP statuses with no body-specific retry meaning.

    HTTP 400 is only retryable when its message says the Yuanmei send queue is
    temporarily full; see :func:`is_queue_full_detail`.  Other 4xx responses
    indicate an authentication, permission, routing or payload problem.
    """

    if status_code in {400, 401, 403, 404, 405, 409, 413, 415, 422}:
        return False
    return status_code in {408, 425, 429} or status_code >= 500


def is_queue_full_detail(detail: str) -> bool:
    """Whether a 400 error text is Yuanmei's transient queue-full rejection."""

    text = str(detail or "")
    lowered = text.lower()
    return (
        "队列" in text
        or "待发送" in text
        or "queue" in lowered
        or "capacity" in lowered
    )


def _response_detail(response: httpx.Response) -> str:
    """Return a short, safe error description from an HTTP response."""

    try:
        data: Any = response.json()
    except ValueError:
        data = None
    if isinstance(data, dict):
        for key in ("error", "detail", "message"):
            value = data.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()[:300]
    text = response.text.strip() if response.text else ""
    return (text[:300] or response.reason_phrase or "empty response").strip()


class YuanmeiClient:
    """Thin async wrapper around Yuanmei's outbound API."""

    def __init__(
        self,
        *,
        api_base_url: str,
        api_token: str,
        timeout: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        base_url = str(api_base_url or "").strip().rstrip("/")
        parsed = urlsplit(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("猿媒 API Base URL 必须是有效的 HTTP(S) 地址")
        if parsed.scheme == "http" and parsed.hostname not in {
            "localhost",
            "127.0.0.1",
            "::1",
        }:
            raise ValueError(
                "猿媒 API Base URL 必须使用 HTTPS（本机 localhost 调试除外）"
            )
        self.base_url = base_url
        self._has_token = bool(str(api_token or "").strip())
        headers = {"Accept": "application/json"}
        if self._has_token:
            headers["Authorization"] = f"Bearer {str(api_token).strip()}"
        self._client = httpx.AsyncClient(
            base_url=base_url,
            timeout=httpx.Timeout(timeout, connect=min(10.0, timeout)),
            headers=headers,
            follow_redirects=False,
            transport=transport,
        )

    async def send(self, payload: dict[str, Any], idempotency_key: str) -> SendAck:
        """Ask Yuanmei to enqueue a message.

        A 200/202 response is an *acceptance* response.  The final delivery
        state must be checked in Yuanmei (its callback or send/status API).
        """

        if not self._has_token:
            raise YuanmeiAPIError("未配置猿媒 API Token", retryable=False)
        try:
            response = await self._client.post(
                SEND_PATH,
                json=payload,
                headers={"Idempotency-Key": idempotency_key},
            )
        except httpx.TimeoutException as exc:
            raise YuanmeiAPIError(
                "猿媒发送接口超时",
                retryable=True,
            ) from exc
        except httpx.HTTPError as exc:
            raise YuanmeiAPIError(
                f"猿媒发送接口网络错误（{type(exc).__name__}）",
                retryable=True,
            ) from exc

        status_code = response.status_code
        if status_code in {200, 202}:
            body: Any
            try:
                body = response.json()
            except ValueError as exc:
                raise YuanmeiAPIError(
                    "猿媒发送接口返回 2xx 但不是合法 JSON，结果未确认",
                    status_code=status_code,
                    retryable=True,
                ) from exc
            if not isinstance(body, dict) or body.get("ok") is not True:
                raise YuanmeiAPIError(
                    "猿媒发送接口返回 2xx 但响应格式异常，结果未确认",
                    status_code=status_code,
                    retryable=True,
                )
            message_id = body.get("messageId")
            if not isinstance(message_id, str) or not message_id.strip():
                raise YuanmeiAPIError(
                    "猿媒发送接口返回 2xx 但缺少 messageId，结果未确认",
                    status_code=status_code,
                    retryable=True,
                )
            return SendAck(
                message_id=message_id.strip(),
                status=str(body.get("status") or "pending"),
                duplicate=bool(body.get("duplicate", False)),
            )

        detail = _response_detail(response)
        raise YuanmeiAPIError(
            f"猿媒发送接口返回 HTTP {status_code}: {detail}",
            status_code=status_code,
            retryable=is_retryable_status(status_code)
            or (status_code == 400 and is_queue_full_detail(detail)),
            retry_after=parse_retry_after(response.headers.get("retry-after")),
        )

    async def upload_image(
        self,
        data: bytes,
        content_type: str,
        *,
        robot_id: str = "",
    ) -> str:
        """Upload image bytes and return Yuanmei's public URL."""

        if not self._has_token:
            raise YuanmeiAPIError("未配置猿媒 API Token", retryable=False)
        params = {"robotId": robot_id} if robot_id else None
        try:
            response = await self._client.post(
                UPLOAD_PATH,
                content=data,
                headers={"Content-Type": content_type},
                params=params,
            )
        except httpx.TimeoutException as exc:
            raise YuanmeiAPIError("猿媒图片上传接口超时", retryable=True) from exc
        except httpx.HTTPError as exc:
            raise YuanmeiAPIError(
                f"猿媒图片上传接口网络错误（{type(exc).__name__}）",
                retryable=True,
            ) from exc

        if 200 <= response.status_code < 300:
            try:
                body = response.json()
                url = body.get("url") if isinstance(body, dict) else None
            except ValueError:
                url = None
            if isinstance(url, str) and url.startswith(("http://", "https://")):
                return url
            raise YuanmeiAPIError(
                "猿媒图片上传接口未返回有效 url",
                status_code=response.status_code,
                retryable=False,
            )

        detail = _response_detail(response)
        raise YuanmeiAPIError(
            f"猿媒图片上传接口返回 HTTP {response.status_code}: {detail}",
            status_code=response.status_code,
            retryable=is_retryable_status(response.status_code)
            or (response.status_code == 400 and is_queue_full_detail(detail)),
            retry_after=parse_retry_after(response.headers.get("retry-after")),
        )

    async def close(self) -> None:
        await self._client.aclose()
