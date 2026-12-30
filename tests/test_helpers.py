from __future__ import annotations

import hashlib
import hmac
import json

import pytest
from astrbot_plugin_yuanmei.yuanmei_adapter import (
    detect_image_mime,
    is_at_me,
    make_idempotency_key,
    make_session_id,
    parse_session_id,
    split_text,
    verify_webhook_signature,
)
from astrbot_plugin_yuanmei.yuanmei_client import (
    is_queue_full_detail,
    is_retryable_status,
    parse_retry_after,
)


def sign(secret: str, timestamp: str, raw: bytes) -> str:
    return (
        "sha256="
        + hmac.new(
            secret.encode("utf-8"),
            timestamp.encode("ascii") + b"." + raw,
            hashlib.sha256,
        ).hexdigest()
    )


def test_signature_verifies_exact_raw_bytes_and_timestamp():
    secret = "whsec_test"
    raw = '{"event":"message.received","content":"中文"}'.encode()
    ts = "1700000000"
    signature = sign(secret, ts, raw)

    assert verify_webhook_signature(secret, ts, raw, signature, now=1700000001) is None
    assert (
        verify_webhook_signature(secret, ts, raw, signature, now=1700000301)
        == "timestamp_expired"
    )
    assert (
        verify_webhook_signature(secret, ts, raw, "sha256=" + "0" * 64, now=1700000001)
        == "signature_mismatch"
    )
    # Reserialized JSON is not the same byte sequence and must not verify.
    pretty = json.dumps(json.loads(raw.decode()), ensure_ascii=False, indent=2).encode()
    assert (
        verify_webhook_signature(secret, ts, pretty, signature, now=1700000001)
        == "signature_mismatch"
    )


def test_signature_missing_secret_and_bad_timestamp():
    assert verify_webhook_signature("", "1", b"{}", "x") == "missing_secret"
    assert (
        verify_webhook_signature("s", "not-a-number", b"{}", "x") == "timestamp_missing"
    )
    assert verify_webhook_signature("s", "١٢٣٤٥", b"{}", "x") == "timestamp_missing"


def test_split_text_respects_utf16_limit_and_keeps_content():
    text = "这是第一段。" * 120 + "\n\n" + "第二段😀" * 180
    chunks = split_text(text, 300)
    assert chunks
    assert all(len(chunk.encode("utf-16-le")) // 2 <= 300 for chunk in chunks)
    squashed_original = "".join(text.split())
    squashed_chunks = "".join("".join(chunks).split())
    assert squashed_chunks == squashed_original


def test_split_text_never_breaks_surrogate_pair_with_emoji_only():
    text = "😀" * 500
    chunks = split_text(text, 401)
    assert chunks
    assert "".join(chunks) == text
    assert all(len(chunk.encode("utf-16-le")) // 2 <= 401 for chunk in chunks)
    assert all("\ud800" <= char <= "\udfff" for char in "".join(chunks)) is False


def test_split_text_prefers_punctuation_or_newline():
    text = ("甲" * 45 + "。") * 5
    chunks = split_text(text, 50)
    assert chunks[0].endswith("。")


def test_detect_image_mime():
    assert detect_image_mime(b"\x89PNG\r\n\x1a\nxxxx") == "image/png"
    assert detect_image_mime(b"\xff\xd8\xff\xe0jpeg") == "image/jpeg"
    assert detect_image_mime(b"GIF89a----") == "image/gif"
    assert detect_image_mime(b"RIFF\x00\x00\x00\x00WEBPxxxx") == "image/webp"
    assert detect_image_mime(b"not an image") is None


def test_at_me_explicit_legacy_and_text_fallbacks():
    assert is_at_me({"atMe": True}) is True
    assert is_at_me({"atMe": False}) is False
    assert is_at_me({"atList": ["u1", "bot1"], "robotId": "bot1"}) is True
    assert is_at_me({"atList": [{"uin": "bot1"}], "robotId": "bot1"}) is True
    assert is_at_me({"atList": ["其他"], "robotId": "bot1"}) is False
    assert is_at_me({"robotName": "课程顾问", "content": "你好 @课程顾问 在吗"}) is True
    assert (
        is_at_me({"robotId": "bot1", "robotName": "课程顾问", "content": "没有at"})
        is False
    )


@pytest.mark.parametrize(
    ("at_list", "content", "expected"),
    [
        (["123456"], "课程怎么收费", True),
        ([{"user_id": "123456"}], "课程怎么收费", True),
        ([{"userId": "123456"}], "课程怎么收费", True),
        ([{"uin": 123456}], "课程怎么收费", True),
        (["1234567"], "课程怎么收费", False),
        ([{"user_id": "other", "name": "课程顾问"}], "@课程顾问 你好", False),
        ([{"name": "课程顾问"}], "@课程顾问 你好", False),
        ([], "@课程顾问小王 你好", False),
        ([], "@课程顾问-小王 你好", False),
        ([], "请联系 user@课程顾问", False),
        ([], "@课程顾问\u2005你好", True),
        ([], "你好 @课程顾问", True),
    ],
)
def test_old_at_me_uses_exact_member_id_or_text_token(at_list, content, expected):
    payload = {
        "robotId": "platform-uuid",
        "robotName": "课程顾问",
        "atMe": False,
        "atList": at_list,
        "content": content,
    }
    assert is_at_me(payload, mention_user_id="123456") is expected


@pytest.mark.parametrize("marker", ["all", "@all", "notify@all", "0", "@ALL", ""])
def test_at_me_ignores_at_all_or_empty_member_id(marker):
    payload = {"robotId": "platform-uuid", "atMe": False, "atList": [{"uin": marker}]}
    assert not is_at_me(payload, mention_user_id=marker)


def test_session_id_roundtrip_and_invalid():
    sid = make_session_id("bot1", "R:10949759080209864")
    assert sid == "bot1:R:10949759080209864"
    assert parse_session_id(sid) == ("bot1", "R:10949759080209864")
    assert parse_session_id("missing-colon") is None
    assert parse_session_id(":R:x") is None
    assert parse_session_id("bot1:") is None


def test_idempotency_key_is_stable_short_and_distinct():
    key1 = make_idempotency_key("instance", "event:1", 1)
    key2 = make_idempotency_key("instance", "event:1", 1)
    key3 = make_idempotency_key("instance", "event:1", 2)
    key4 = make_idempotency_key("other", "event:1", 1)
    assert key1 == key2
    assert len({key1, key3, key4}) == 3
    assert all(
        key.startswith("astrbot-ym-") and len(key) <= 120 for key in (key1, key3, key4)
    )


def test_retry_classification_and_retry_after():
    assert is_retryable_status(429) is True
    assert is_retryable_status(503) is True
    assert is_retryable_status(400) is False
    assert is_retryable_status(401) is False
    assert is_retryable_status(403) is False
    assert is_retryable_status(404) is False
    assert is_retryable_status(409) is False
    assert is_queue_full_detail("待发送任务已达 100 条，请先处理队列") is True
    assert is_queue_full_detail("待发送队列容量不足（现有 100 条待发）") is True
    assert is_queue_full_detail("invalid content") is False
    assert parse_retry_after("5") == 5.0
    assert parse_retry_after("9999") == 300.0
    now = 1700000000.0
    http_date = "Tue, 14 Nov 2023 22:13:30 GMT"
    # 2023-11-14T22:13:20Z corresponds to the fixed epoch above.
    parsed = parse_retry_after(http_date, now=now)
    assert 9.0 <= parsed <= 11.0
    assert parse_retry_after("garbage") == 0.0
    assert parse_retry_after(None) == 0.0
