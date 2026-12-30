"""SQLite state for the Yuanmei platform adapter.

Two pieces of state are made durable here:

* inbound event IDs, so a Yuanmei retry or manual replay never triggers a
  second model turn;
* an outbox of outbound messages, so a network error or process restart can
  retry the exact same payload with the exact same ``Idempotency-Key``.

All methods are small synchronous SQLite operations.  The async adapter calls
them through ``asyncio.to_thread`` so they do not block its event loop.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS inbound_seen (
    dedupe_key TEXT PRIMARY KEY,
    seen_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_inbound_seen_at
    ON inbound_seen (seen_at);

CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    instance_id TEXT NOT NULL,
    idem_key TEXT NOT NULL,
    robot_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    image_sha256 TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    first_attempt_at REAL,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    message_id TEXT NOT NULL DEFAULT '',
    provider_status TEXT NOT NULL DEFAULT '',
    last_error TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE (instance_id, idem_key)
);
CREATE INDEX IF NOT EXISTS idx_outbox_due
    ON outbox (status, next_attempt_at, id);
"""

TERMINAL_OUTBOX_STATUSES = ("sent", "failed")
DEFAULT_OUTBOX_RETENTION_SECONDS = 7 * 24 * 60 * 60


class OutboxPayloadConflict(RuntimeError):
    """An idempotency key already identifies a different payload."""


def check_outbox_payload(
    job: dict[str, Any],
    payload: dict[str, Any],
    *,
    robot_id: str,
    conversation_id: str,
    image_sha256: str | None = None,
    before_image_upload: bool = False,
) -> None:
    stored = json.loads(job["payload_json"])
    expected = payload.copy()
    stored_digest = job["image_sha256"]
    matching_digest = image_sha256 is not None and image_sha256 == stored_digest
    conflicting_digest = (
        image_sha256 is not None and stored_digest is not None and not matching_digest
    )
    if (
        isinstance(stored, dict)
        and expected.get("type") == stored.get("type") == "image"
        and (before_image_upload or matching_digest)
        and isinstance(stored.get("imageUrl"), str)
        and stored["imageUrl"]
    ):
        # Preflight compares the operation before media preparation. A known
        # byte digest can also match an image whose upload URL has changed.
        stored.pop("imageUrl")
        expected.pop("imageUrl", None)
    if (
        job["robot_id"] != robot_id
        or job["conversation_id"] != conversation_id
        or conflicting_digest
        or stored != expected
    ):
        raise OutboxPayloadConflict(
            f"猿媒 outbox 幂等键已关联不同的消息内容（任务 {job['id']}）"
        )


class YuanmeiStore:
    """Durable dedupe + outbox storage backed by a local SQLite file."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(_SCHEMA)
            # Serialize migrations when adapters open the same database together.
            self._conn.execute("BEGIN IMMEDIATE")
            with self._conn:
                columns = {
                    row["name"]
                    for row in self._conn.execute("PRAGMA table_info(outbox)")
                }
                if "first_attempt_at" not in columns:
                    self._conn.execute(
                        "ALTER TABLE outbox ADD COLUMN first_attempt_at REAL"
                    )
                if "image_sha256" not in columns:
                    self._conn.execute(
                        "ALTER TABLE outbox ADD COLUMN image_sha256 TEXT"
                    )

    # ------------------------------------------------------------------ inbound
    def record_inbound(
        self,
        dedupe_key: str,
        *,
        now: float | None = None,
        ttl_seconds: float = 7 * 24 * 60 * 60,
    ) -> bool:
        """Record an event ID; return True only the first time it is seen."""

        timestamp = time.time() if now is None else now
        with self._lock:
            cursor = self._conn.execute(
                "INSERT OR IGNORE INTO inbound_seen (dedupe_key, seen_at) "
                "VALUES (?, ?)",
                (dedupe_key, timestamp),
            )
            inserted = cursor.rowcount == 1
            self._conn.execute(
                "DELETE FROM inbound_seen WHERE seen_at < ?",
                (timestamp - ttl_seconds,),
            )
        return inserted

    def forget_inbound(self, dedupe_key: str) -> None:
        """Remove a dedupe entry when handing the event to AstrBot failed."""

        with self._lock:
            self._conn.execute(
                "DELETE FROM inbound_seen WHERE dedupe_key = ?",
                (dedupe_key,),
            )

    # ------------------------------------------------------------------- outbox
    def enqueue_outbox(
        self,
        *,
        instance_id: str,
        idem_key: str,
        robot_id: str,
        conversation_id: str,
        payload: dict[str, Any],
        image_sha256: str | None = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Insert a job or reuse the original row for the same logical payload."""

        timestamp = time.time() if now is None else now
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._conn.execute(
                "DELETE FROM outbox WHERE status IN ('sent', 'failed') AND updated_at < ?",
                (timestamp - DEFAULT_OUTBOX_RETENTION_SECONDS,),
            )
            self._conn.execute(
                "INSERT OR IGNORE INTO outbox "
                "(instance_id, idem_key, robot_id, conversation_id, payload_json, image_sha256, "
                " status, attempts, next_attempt_at, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, 0, ?, ?)",
                (
                    instance_id,
                    idem_key,
                    robot_id,
                    conversation_id,
                    payload_json,
                    image_sha256,
                    timestamp,
                    timestamp,
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM outbox WHERE instance_id = ? AND idem_key = ?",
                (instance_id, idem_key),
            ).fetchone()
        if row is None:  # pragma: no cover - a concurrent cleanup made it vanish
            raise RuntimeError("failed to enqueue Yuanmei outbox job")
        job = dict(row)
        check_outbox_payload(
            job,
            payload,
            robot_id=robot_id,
            conversation_id=conversation_id,
            image_sha256=image_sha256,
        )
        return job

    def get_outbox_by_keys(
        self, instance_id: str, keys: list[str]
    ) -> dict[str, dict[str, Any]]:
        """Find outstanding or retained jobs for the requested logical positions."""

        cutoff = time.time() - DEFAULT_OUTBOX_RETENTION_SECONDS
        jobs = {}
        with self._lock:
            for key in keys:
                row = self._conn.execute(
                    "SELECT * FROM outbox WHERE instance_id = ? AND idem_key = ? "
                    "AND (status NOT IN ('sent', 'failed') OR updated_at >= ?)",
                    (instance_id, key, cutoff),
                ).fetchone()
                if row is not None:
                    jobs[key] = dict(row)
        return jobs

    def get_outbox(self, outbox_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM outbox WHERE id = ?",
                (outbox_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def claim_next_outbox(
        self,
        *,
        now: float | None = None,
        instance_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Atomically claim the oldest due pending job for one adapter instance.

        ``attempts`` and ``first_attempt_at`` are incremented/set here, before
        the HTTP call.  That makes a crash after sending but before recording
        the result consume an attempt and preserve the 24-hour idempotency
        boundary (the key might already have reached Yuanmei).
        """

        timestamp = time.time() if now is None else now
        where = "status = 'pending' AND next_attempt_at <= ?"
        params: list[Any] = [timestamp]
        if instance_id is not None:
            where += " AND instance_id = ?"
            params.append(instance_id)
        with self._lock:
            row = self._conn.execute(
                f"SELECT * FROM outbox WHERE {where} ORDER BY id LIMIT 1",
                params,
            ).fetchone()
            if row is None:
                return None
            cursor = self._conn.execute(
                "UPDATE outbox SET status = 'sending', "
                "attempts = attempts + 1, "
                "first_attempt_at = COALESCE(first_attempt_at, ?), "
                "updated_at = ? WHERE id = ? AND status = 'pending'",
                (timestamp, timestamp, row["id"]),
            )
            if cursor.rowcount != 1:  # pragma: no cover - protected by lock
                return None
            updated = self._conn.execute(
                "SELECT * FROM outbox WHERE id = ?",
                (row["id"],),
            ).fetchone()
        return dict(updated) if updated is not None else None

    def reset_sending(
        self,
        *,
        now: float | None = None,
        instance_id: str | None = None,
    ) -> int:
        """Recover jobs interrupted by a crash or shutdown mid-send."""

        timestamp = time.time() if now is None else now
        where = "status = 'sending'"
        params: list[Any] = [timestamp]
        if instance_id is not None:
            where += " AND instance_id = ?"
            params.append(instance_id)
        with self._lock:
            cursor = self._conn.execute(
                f"UPDATE outbox SET status = 'pending', updated_at = ? WHERE {where}",
                params,
            )
        return max(0, cursor.rowcount)

    def prune_terminal_outbox(
        self,
        *,
        now: float | None = None,
        retention_seconds: float = DEFAULT_OUTBOX_RETENTION_SECONDS,
    ) -> int:
        """Delete old sent/failed rows so their message text is not kept forever."""

        timestamp = time.time() if now is None else now
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM outbox WHERE status IN ('sent', 'failed') AND updated_at < ?",
                (timestamp - retention_seconds,),
            )
        return max(0, cursor.rowcount)

    def mark_outbox_sent(
        self,
        outbox_id: int,
        *,
        message_id: str,
        provider_status: str,
        attempts: int,
        now: float | None = None,
    ) -> None:
        timestamp = time.time() if now is None else now
        with self._lock:
            self._conn.execute(
                "UPDATE outbox SET status = 'sent', message_id = ?, "
                "provider_status = ?, attempts = ?, last_error = '', updated_at = ? "
                "WHERE id = ?",
                (message_id, provider_status, attempts, timestamp, outbox_id),
            )

    def mark_outbox_retry(
        self,
        outbox_id: int,
        *,
        error: str,
        next_attempt_at: float,
        attempts: int,
        now: float | None = None,
    ) -> None:
        timestamp = time.time() if now is None else now
        with self._lock:
            self._conn.execute(
                "UPDATE outbox SET status = 'pending', last_error = ?, "
                "next_attempt_at = ?, attempts = ?, updated_at = ? WHERE id = ?",
                (error[:500], next_attempt_at, attempts, timestamp, outbox_id),
            )

    def mark_outbox_failed(
        self,
        outbox_id: int,
        *,
        error: str,
        attempts: int,
        now: float | None = None,
    ) -> None:
        timestamp = time.time() if now is None else now
        with self._lock:
            self._conn.execute(
                "UPDATE outbox SET status = 'failed', last_error = ?, "
                "attempts = ?, updated_at = ? WHERE id = ?",
                (error[:500], attempts, timestamp, outbox_id),
            )

    # --------------------------------------------------------------------- misc
    def close(self) -> None:
        with self._lock:
            self._conn.close()
