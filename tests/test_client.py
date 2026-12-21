from __future__ import annotations

import httpx
import pytest
from astrbot_plugin_yuanmei.yuanmei_client import (
    SEND_PATH,
    UPLOAD_PATH,
    YuanmeiAPIError,
    YuanmeiClient,
)


@pytest.mark.asyncio
async def test_client_send_success_sets_bearer_and_idempotency_header():
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["auth"] = request.headers.get("authorization")
        seen["key"] = request.headers.get("idempotency-key")
        seen["json"] = request.read().decode("utf-8")
        return httpx.Response(
            202,
            json={"ok": True, "messageId": "m-123", "status": "pending"},
        )

    client = YuanmeiClient(
        api_base_url="https://api.example.test",
        api_token="tok-abc",
        transport=httpx.MockTransport(handler),
    )
    try:
        ack = await client.send(
            {"conversationId": "R:1", "type": "text", "content": "hi"}, "idem-key-1"
        )
    finally:
        await client.close()

    assert seen["method"] == "POST"
    assert seen["path"] == SEND_PATH
    assert seen["auth"] == "Bearer tok-abc"
    assert seen["key"] == "idem-key-1"
    assert ack.message_id == "m-123"
    assert ack.status == "pending"
    assert ack.duplicate is False


@pytest.mark.asyncio
async def test_client_maps_429_to_retryable_error_with_retry_after():
    client = YuanmeiClient(
        api_base_url="https://api.example.test",
        api_token="tok",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                429,
                headers={"Retry-After": "7"},
                json={"error": "slow down"},
            )
        ),
    )
    try:
        with pytest.raises(YuanmeiAPIError) as exc_info:
            await client.send({"x": 1}, "idem")
    finally:
        await client.close()
    error = exc_info.value
    assert error.status_code == 429
    assert error.retryable is True
    assert error.retry_after == 7.0
    assert "slow down" in str(error)


@pytest.mark.asyncio
async def test_client_maps_401_to_non_retryable_error_without_token_leak():
    client = YuanmeiClient(
        api_base_url="https://api.example.test",
        api_token="super-secret-token-value",
        transport=httpx.MockTransport(
            lambda request: httpx.Response(401, json={"error": "bad token"})
        ),
    )
    try:
        with pytest.raises(YuanmeiAPIError) as exc_info:
            await client.send({"x": 1}, "idem")
    finally:
        await client.close()
    assert exc_info.value.retryable is False
    assert "super-secret-token-value" not in str(exc_info.value)


@pytest.mark.asyncio
async def test_client_upload_sends_raw_bytes_and_returns_url():
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        seen["robotId"] = request.url.params.get("robotId")
        seen["content_type"] = request.headers.get("content-type")
        seen["body"] = request.read()
        return httpx.Response(
            201, json={"ok": True, "url": "https://public.example.test/a.png"}
        )

    client = YuanmeiClient(
        api_base_url="https://api.example.test",
        api_token="tok",
        transport=httpx.MockTransport(handler),
    )
    try:
        url = await client.upload_image(
            b"\x89PNG\r\n\x1a\nbody", "image/png", robot_id="bot-1"
        )
    finally:
        await client.close()
    assert seen["path"] == UPLOAD_PATH
    assert seen["robotId"] == "bot-1"
    assert seen["content_type"] == "image/png"
    assert seen["body"] == b"\x89PNG\r\n\x1a\nbody"
    assert url == "https://public.example.test/a.png"


@pytest.mark.asyncio
async def test_client_distinguishes_400_queue_full_from_validation_error():
    async def call_with_error(error_text: str) -> YuanmeiAPIError:
        client = YuanmeiClient(
            api_base_url="https://api.example.test",
            api_token="tok",
            transport=httpx.MockTransport(
                lambda request: httpx.Response(400, json={"error": error_text})
            ),
        )
        try:
            with pytest.raises(YuanmeiAPIError) as exc_info:
                await client.send({"x": 1}, "idem")
            return exc_info.value
        finally:
            await client.close()

    queue_full = await call_with_error("待发送任务已达 100 条，请先处理队列")
    invalid = await call_with_error("conversationId 不能为空")
    assert queue_full.retryable is True
    assert invalid.retryable is False


@pytest.mark.asyncio
async def test_client_treats_malformed_2xx_as_retryable_unconfirmed_result():
    for response in (
        httpx.Response(202, text="<html>bad gateway</html>"),
        httpx.Response(202, json={"ok": True}),
        httpx.Response(200, json={"ok": False, "messageId": "m1"}),
        httpx.Response(202, json={"ok": True, "messageId": ""}),
    ):
        client = YuanmeiClient(
            api_base_url="https://api.example.test",
            api_token="tok",
            transport=httpx.MockTransport(lambda request, r=response: r),
        )
        try:
            with pytest.raises(YuanmeiAPIError) as exc_info:
                await client.send({"x": 1}, "idem")
        finally:
            await client.close()
        assert exc_info.value.retryable is True
        assert exc_info.value.status_code in {200, 202}


@pytest.mark.asyncio
async def test_client_requires_https_except_loopback():
    with pytest.raises(ValueError):
        YuanmeiClient(api_base_url="http://api.example.test", api_token="tok")
    client = YuanmeiClient(api_base_url="http://127.0.0.1:4318", api_token="tok")
    try:
        # Construction is enough for the validation branch; no network is used.
        assert client.base_url == "http://127.0.0.1:4318"
    finally:
        await client.close()
