from __future__ import annotations

import asyncio
import base64
import sqlite3
import time
from typing import Any

import pytest
import pytest_asyncio
from astrbot.api.message_components import At, AtAll, Image, Plain
from astrbot_plugin_yuanmei.yuanmei_adapter import (
    YuanmeiPlatformAdapter,
    make_idempotency_key,
)
from astrbot_plugin_yuanmei.yuanmei_client import SendAck, YuanmeiAPIError
from astrbot_plugin_yuanmei.yuanmei_store import OutboxPayloadConflict, YuanmeiStore

SECRET = "whsec_unit_test"


def base_config(tmp_path, **overrides: Any) -> dict[str, Any]:
    config: dict[str, Any] = {
        "id": "yuanmei_test",
        "webhook_uuid": "test-uuid-0123456789abcdef",
        "unified_webhook_mode": True,
        "yuanmei_api_base_url": "https://chatbot.example.test",
        "yuanmei_api_token": "test-token",
        "yuanmei_webhook_secret": SECRET,
        "yuanmei_send_wait_seconds": 2,
        "_yuanmei_state_db": str(tmp_path / "state.sqlite3"),
    }
    config.update(overrides)
    return config


@pytest_asyncio.fixture
async def adapter(tmp_path):
    instance = YuanmeiPlatformAdapter(base_config(tmp_path), {}, asyncio.Queue())
    yield instance
    await instance.terminate()


def install_fake_send(
    instance: YuanmeiPlatformAdapter, sent: list[tuple[dict, str]], *, error=None
):
    async def fake_send(payload, idem_key):
        sent.append((payload, idem_key))
        if error is not None:
            raise error
        return SendAck("m-test", "pending", False)

    instance._client.send = fake_send  # type: ignore[method-assign]


@pytest.mark.asyncio
async def test_text_send_uses_outbox_and_reuses_key_on_retry(adapter):
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)
    chain = [Plain(text="你好"), At(qq="wm-user-1"), Plain(text="！")]

    await adapter.deliver_chain(
        robot_id="bot-1",
        conversation_id="R:group-1",
        chain=chain,
        source_key="evt-1:1",
    )
    await adapter.deliver_chain(
        robot_id="bot-1",
        conversation_id="R:group-1",
        chain=chain,
        source_key="evt-1:1",
    )

    assert len(sent) == 1
    payload, key = sent[0]
    assert payload == {
        "robotId": "bot-1",
        "conversationId": "R:group-1",
        "type": "text",
        "content": "你好！",
        "atUserIds": ["wm-user-1"],
    }
    assert key.startswith("astrbot-ym-")
    assert len(key) <= 120


@pytest.mark.asyncio
async def test_long_text_is_split_into_stable_chunks(adapter):
    adapter._text_chunk_size = 1000
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)
    text = "甲" * 2100 + "乙" * 50

    await adapter.deliver_chain(
        robot_id="bot-1",
        conversation_id="R:group-1",
        chain=[Plain(text=text), At(qq="u1", name="用户")],
        source_key="evt-long:1",
    )

    assert len(sent) == 3
    assert "".join(p["content"] for p, _ in sent) == text
    assert all(p["type"] == "text" for p, _ in sent)
    assert {key for _, key in sent} and len({key for _, key in sent}) == 3
    assert "atUserIds" in sent[0][0]
    assert all("atUserIds" not in p for p, _ in sent[1:])


@pytest.mark.asyncio
async def test_atall_is_ignored_and_at_is_group_only(adapter):
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)

    await adapter.deliver_chain(
        robot_id="bot-1",
        conversation_id="R:group-1",
        chain=[
            Plain(text="通知"),
            AtAll(),
            At(qq="bot-1"),
            At(qq="bot-1"),
            At(qq="u1"),
        ],
        source_key="evt-at:1",
    )
    assert len(sent) == 1
    assert sent[0][0]["atUserIds"] == ["u1"]

    sent.clear()
    await adapter.deliver_chain(
        robot_id="bot-1",
        conversation_id="S:private-1",
        chain=[Plain(text="私聊"), At(qq="u1")],
        source_key="evt-at:2",
    )
    assert len(sent) == 1
    assert "atUserIds" not in sent[0][0]


@pytest.mark.asyncio
async def test_image_is_uploaded_then_sent_in_order(adapter, tmp_path):
    # A valid 1x1 transparent PNG.
    png = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )
    path = tmp_path / "tiny.png"
    path.write_bytes(png)

    sent: list[tuple[dict, str]] = []
    uploads: list[tuple[bytes, str, str]] = []
    install_fake_send(adapter, sent)

    async def fake_upload(data: bytes, content_type: str, *, robot_id: str = ""):
        uploads.append((data, content_type, robot_id))
        return "https://public.example.test/up.png"

    adapter._client.upload_image = fake_upload  # type: ignore[method-assign]

    await adapter.deliver_chain(
        robot_id="bot-1",
        conversation_id="R:group-1",
        chain=[Plain(text="见图"), Image.fromFileSystem(str(path)), Plain(text="完毕")],
        source_key="evt-image:1",
    )

    assert len(uploads) == 1
    assert uploads[0][1:] == ("image/png", "bot-1")
    assert [p["type"] for p, _ in sent] == ["text", "image", "text"]
    assert sent[0][0]["content"] == "见图"
    assert sent[1][0]["imageUrl"] == "https://public.example.test/up.png"
    assert sent[2][0]["content"] == "完毕"


@pytest.mark.asyncio
async def test_retryable_send_failure_keeps_same_key_then_succeeds(adapter):
    adapter._max_send_attempts = 4
    calls: list[tuple[dict, str]] = []
    attempt = {"n": 0}

    async def fake_send(payload, idem_key):
        calls.append((payload, idem_key))
        attempt["n"] += 1
        if attempt["n"] == 1:
            raise YuanmeiAPIError(
                "rate limited", status_code=429, retryable=True, retry_after=0
            )
        return SendAck("m-ok", "accepted", False)

    adapter._client.send = fake_send  # type: ignore[method-assign]
    job = adapter._store.enqueue_outbox(
        instance_id=adapter._instance_id,
        idem_key="astrbot-ym-testkey",
        robot_id="bot-1",
        conversation_id="R:group-1",
        payload={
            "robotId": "bot-1",
            "conversationId": "R:group-1",
            "type": "text",
            "content": "重试",
        },
        now=time.time(),
    )
    claimed = adapter._store.claim_next_outbox(now=time.time())
    assert claimed is not None and claimed["id"] == job["id"]
    await adapter._process_outbox_job(claimed)

    after_fail = adapter._store.get_outbox(job["id"])
    assert after_fail is not None
    assert after_fail["status"] == "pending"
    assert after_fail["attempts"] == 1
    assert after_fail["last_error"] == "rate limited"
    assert after_fail["next_attempt_at"] > time.time()

    claimed_again = adapter._store.claim_next_outbox(now=time.time() + 1000)
    assert claimed_again is not None and claimed_again["id"] == job["id"]
    await adapter._process_outbox_job(claimed_again)
    after_ok = adapter._store.get_outbox(job["id"])
    assert after_ok is not None
    assert after_ok["status"] == "sent"
    assert after_ok["message_id"] == "m-ok"
    assert after_ok["attempts"] == 2
    assert len(calls) == 2
    assert calls[0][1] == calls[1][1] == "astrbot-ym-testkey"


@pytest.mark.asyncio
async def test_permanent_send_failure_is_not_retried(adapter):
    async def fake_send(payload, idem_key):
        raise YuanmeiAPIError("bad token", status_code=401, retryable=False)

    adapter._client.send = fake_send  # type: ignore[method-assign]
    job = adapter._store.enqueue_outbox(
        instance_id=adapter._instance_id,
        idem_key="astrbot-ym-permanent",
        robot_id="bot-1",
        conversation_id="S:private-1",
        payload={
            "robotId": "bot-1",
            "conversationId": "S:private-1",
            "type": "text",
            "content": "失败",
        },
        now=time.time(),
    )
    claimed = adapter._store.claim_next_outbox(now=time.time())
    assert claimed is not None
    await adapter._process_outbox_job(claimed)
    after = adapter._store.get_outbox(job["id"])
    assert after is not None
    assert after["status"] == "failed"
    assert after["attempts"] == 1
    assert "bad token" in after["last_error"]


@pytest.mark.asyncio
async def test_store_inbound_dedupe_ttl_and_outbox_idempotency(tmp_path):
    store = YuanmeiStore(tmp_path / "store.sqlite3")
    try:
        assert store.record_inbound("k1", now=100.0, ttl_seconds=100) is True
        assert store.record_inbound("k1", now=101.0, ttl_seconds=100) is False
        assert store.record_inbound("k2", now=300.0, ttl_seconds=100) is True
        # k1 expired when the cleanup on k2 was executed.
        assert store.record_inbound("k1", now=300.0, ttl_seconds=100) is True

        job1 = store.enqueue_outbox(
            instance_id="i1",
            idem_key="key1",
            robot_id="b",
            conversation_id="R:1",
            payload={"a": 1},
            now=100.0,
        )
        job2 = store.enqueue_outbox(
            instance_id="i1",
            idem_key="key1",
            robot_id="b",
            conversation_id="R:1",
            payload={"a": 1},
            now=101.0,
        )
        assert job1["id"] == job2["id"]
        assert job2["payload_json"] == '{"a":1}'
        with pytest.raises(OutboxPayloadConflict):
            store.enqueue_outbox(
                instance_id="i1",
                idem_key="key1",
                robot_id="b",
                conversation_id="R:1",
                payload={"a": 999},
                now=101.0,
            )
        claimed = store.claim_next_outbox(now=100.0)
        assert claimed and claimed["status"] == "sending"
        assert store.reset_sending(now=102.0) == 1
        assert store.get_outbox(job1["id"])["status"] == "pending"
        store.mark_outbox_sent(
            job1["id"],
            message_id="m1",
            provider_status="pending",
            attempts=1,
            now=103.0,
        )
        assert store.get_outbox(job1["id"])["status"] == "sent"
    finally:
        store.close()


def test_store_upgrades_legacy_image_without_rebinding_its_key(tmp_path):
    path = tmp_path / "legacy.sqlite3"
    store = YuanmeiStore(path)
    route = {"instance_id": "i1", "robot_id": "b", "conversation_id": "R:1"}
    payload = {
        "robotId": "b",
        "conversationId": "R:1",
        "type": "image",
        "imageUrl": "https://public.example.test/original.png",
    }
    try:
        original = store.enqueue_outbox(**route, idem_key="key1", payload=payload)
    finally:
        store.close()

    with sqlite3.connect(path) as conn:
        conn.execute("ALTER TABLE outbox DROP COLUMN image_sha256")
    conn.close()

    store = YuanmeiStore(path)
    try:
        reused = store.enqueue_outbox(
            **route, idem_key="key1", payload=payload, image_sha256="digest"
        )
        assert reused["id"] == original["id"]
        assert reused["image_sha256"] is None
        with pytest.raises(OutboxPayloadConflict):
            store.enqueue_outbox(
                **route,
                idem_key="key1",
                payload={**payload, "imageUrl": "https://public.example.test/new.png"},
                image_sha256="digest",
            )
        assert store.get_outbox(original["id"]) == reused
    finally:
        store.close()


@pytest.mark.asyncio
async def test_all_chunks_are_persisted_before_waiting(adapter, monkeypatch):
    adapter._text_chunk_size = 1000
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)

    async def fail_wait(outbox_id, *, deadline):
        raise TimeoutError("simulated wait timeout")

    monkeypatch.setattr(adapter, "_wait_for_outbox", fail_wait)
    with pytest.raises(TimeoutError):
        await adapter.deliver_chain(
            robot_id="bot-1",
            conversation_id="R:group-1",
            chain=[Plain(text="甲" * 2100)],
            source_key="evt-timeout:1",
        )
    for _ in range(100):
        if len(sent) >= 3:
            break
        await asyncio.sleep(0.02)
    assert len(sent) == 3
    assert "".join(payload["content"] for payload, _ in sent) == "甲" * 2100


@pytest.mark.asyncio
async def test_failed_image_replay_sends_only_the_missing_image(adapter, tmp_path):
    png = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
    )
    path = tmp_path / "tiny.png"
    path.write_bytes(png)
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)
    upload_attempts = 0

    async def flaky_upload(data: bytes, content_type: str, *, robot_id: str = ""):
        nonlocal upload_attempts
        upload_attempts += 1
        if upload_attempts == 1:
            raise RuntimeError("simulated upload outage")
        return f"https://public.example.test/up-{upload_attempts}.png"

    adapter._client.upload_image = flaky_upload  # type: ignore[method-assign]
    reply = {
        "robot_id": "bot-1",
        "conversation_id": "R:group-1",
        "chain": [Plain(text="前"), Image.fromFileSystem(str(path)), Plain(text="后")],
        "source_key": "evt-upload-fail:1",
    }
    with pytest.raises(RuntimeError, match="simulated upload outage"):
        await adapter.deliver_chain(**reply)
    assert [p["content"] for p, _ in sent] == ["前", "后"]
    await adapter.deliver_chain(**reply)
    await adapter.deliver_chain(**reply)
    assert upload_attempts == 2
    assert [p["type"] for p, _ in sent] == ["text", "text", "image"]
    assert sent[2][0]["imageUrl"] == "https://public.example.test/up-2.png"
    assert [key for _, key in sent] == [
        make_idempotency_key(adapter._instance_id, reply["source_key"], i)
        for i in (1, 3, 2)
    ]

    path.write_bytes(png + b"different image bytes")
    with pytest.raises(OutboxPayloadConflict):
        await adapter.deliver_chain(**reply)
    assert len(sent) == 3
    assert upload_attempts == 2


@pytest.mark.asyncio
async def test_legacy_shifted_rows_do_not_lose_or_duplicate_queued_text(
    adapter, tmp_path
):
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)
    robot_id = "bot-1"
    conversation_id = "R:group-1"
    source_key = "evt-legacy-shift:1"
    # Legacy submissions used key 2 for the second text after image prep failed.
    rows = []
    for sequence, content in enumerate(("前", "后"), start=1):
        rows.append(
            adapter._store.enqueue_outbox(
                instance_id=adapter._instance_id,
                idem_key=make_idempotency_key(
                    adapter._instance_id, source_key, sequence
                ),
                robot_id=robot_id,
                conversation_id=conversation_id,
                payload={
                    "robotId": robot_id,
                    "conversationId": conversation_id,
                    "type": "text",
                    "content": content,
                },
            )
        )
    with pytest.raises(OutboxPayloadConflict):
        await adapter.deliver_chain(
            robot_id=robot_id,
            conversation_id=conversation_id,
            chain=[
                Plain(text="前"),
                Image.fromFileSystem(str(tmp_path / "not-read.png")),
                Plain(text="后"),
            ],
            source_key=source_key,
        )
    for row in rows:
        claimed = adapter._store.claim_next_outbox()
        assert claimed is not None and claimed["id"] == row["id"]
        await adapter._process_outbox_job(claimed)
    assert adapter._store.claim_next_outbox() is None
    assert [payload["content"] for payload, _ in sent] == ["前", "后"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "provider_status", ["failed", "uncertain", "blocked", "simulated"]
)
async def test_non_success_ack_status_is_never_recorded_as_sent(
    adapter, provider_status
):
    sent: list[tuple[dict, str]] = []

    async def fake_send(payload, idem_key):
        sent.append((payload, idem_key))
        return SendAck(f"m-{provider_status}", provider_status, True)

    adapter._client.send = fake_send  # type: ignore[method-assign]
    job = adapter._store.enqueue_outbox(
        instance_id=adapter._instance_id,
        idem_key=f"astrbot-ym-status-{provider_status}",
        robot_id="bot-1",
        conversation_id="R:group-1",
        payload={
            "robotId": "bot-1",
            "conversationId": "R:group-1",
            "type": "text",
            "content": "x",
        },
        now=time.time(),
    )
    claimed = adapter._store.claim_next_outbox(now=time.time())
    assert claimed is not None
    await adapter._process_outbox_job(claimed)
    after = adapter._store.get_outbox(job["id"])
    assert after is not None
    assert after["status"] == "failed"
    assert provider_status in after["last_error"]
    assert len(sent) == 1


@pytest.mark.asyncio
async def test_send_window_counts_from_first_attempt_not_queue_creation(adapter):
    sent: list[tuple[dict, str]] = []
    install_fake_send(adapter, sent)

    # Created 2 days ago but never attempted: the idempotency key is unused, so
    # the first attempt is still safe and must be allowed.
    long_ago = time.time() - 2 * 24 * 60 * 60
    fresh = adapter._store.enqueue_outbox(
        instance_id=adapter._instance_id,
        idem_key="astrbot-ym-never-attempted",
        robot_id="bot-1",
        conversation_id="R:group-1",
        payload={
            "robotId": "bot-1",
            "conversationId": "R:group-1",
            "type": "text",
            "content": "still send me",
        },
        now=long_ago,
    )
    claimed = adapter._store.claim_next_outbox(now=time.time())
    assert claimed is not None and claimed["id"] == fresh["id"]
    assert claimed["first_attempt_at"] is not None
    assert claimed["first_attempt_at"] > long_ago
    await adapter._process_outbox_job(claimed)
    after = adapter._store.get_outbox(fresh["id"])
    assert after is not None and after["status"] == "sent"
    assert len(sent) == 1

    # Simulate a first attempt more than 24 hours ago.  A retry now would be
    # outside Yuanmei's idempotency window, so it must not be sent.
    stale = adapter._store.enqueue_outbox(
        instance_id=adapter._instance_id,
        idem_key="astrbot-ym-stale-attempt",
        robot_id="bot-1",
        conversation_id="R:group-1",
        payload={
            "robotId": "bot-1",
            "conversationId": "R:group-1",
            "type": "text",
            "content": "do not resend",
        },
        now=0,
    )
    stale_claim = adapter._store.claim_next_outbox(now=0)
    assert stale_claim is not None and stale_claim["id"] == stale["id"]
    await adapter._process_outbox_job(stale_claim)
    stale_after = adapter._store.get_outbox(stale["id"])
    assert stale_after is not None and stale_after["status"] == "failed"
    assert "24 小时" in stale_after["last_error"]
    assert len(sent) == 1


def test_store_claims_are_isolated_by_instance_and_track_first_attempt(tmp_path):
    store = YuanmeiStore(tmp_path / "isolation.sqlite3")
    try:
        job_a = store.enqueue_outbox(
            instance_id="instance-a",
            idem_key="ka",
            robot_id="a",
            conversation_id="R:1",
            payload={"who": "a"},
            now=100.0,
        )
        job_b = store.enqueue_outbox(
            instance_id="instance-b",
            idem_key="kb",
            robot_id="b",
            conversation_id="R:2",
            payload={"who": "b"},
            now=100.0,
        )
        claimed_b = store.claim_next_outbox(now=101.0, instance_id="instance-b")
        assert claimed_b is not None and claimed_b["id"] == job_b["id"]
        assert claimed_b["attempts"] == 1
        assert claimed_b["first_attempt_at"] == 101.0

        claimed_a = store.claim_next_outbox(now=102.0, instance_id="instance-a")
        assert claimed_a is not None and claimed_a["id"] == job_a["id"]
        assert claimed_a["first_attempt_at"] == 102.0
        assert store.reset_sending(now=103.0, instance_id="instance-a") == 1
        assert store.get_outbox(job_a["id"])["status"] == "pending"
        assert store.get_outbox(job_b["id"])["status"] == "sending"
    finally:
        store.close()
