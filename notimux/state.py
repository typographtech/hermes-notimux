"""Durable local subscription state for the notimux Hermes plugin.

State is profile-scoped through Hermes's plugin storage. It records only
connector facts: sources, targets, cursors, delivery receipts, and errors. It
never stores occurrence payloads -- notimux's durable log remains the outbox --
and it never stores credentials.
"""

from __future__ import annotations

import re
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS notimux_subscriptions (
    subscription_id TEXT PRIMARY KEY,
    event_name TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    transport TEXT NOT NULL,
    description TEXT,
    status TEXT NOT NULL,
    cursor TEXT,
    last_event_id TEXT,
    last_error TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    last_ack_at REAL
);

CREATE TABLE IF NOT EXISTS notimux_receipts (
    subscription_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    delivered_at REAL NOT NULL,
    PRIMARY KEY (subscription_id, event_id)
);
"""

VALID_SUBSCRIPTION_ID = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
VALID_DEDICATED_REF = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")
VALID_TRANSPORTS = frozenset({"auto", "stream", "poll"})


class StateError(ValueError):
    """Raised for invalid subscription identifiers or state values."""


@dataclass(frozen=True)
class SubscriptionRecord:
    subscription_id: str
    event_name: str
    stream_id: str
    target_kind: str
    target_ref: str
    transport: str
    description: str | None
    status: str
    cursor: str | None
    last_event_id: str | None
    last_error: str | None
    consecutive_failures: int
    created_at: float
    updated_at: float
    last_ack_at: float | None

    def to_mapping(self) -> dict[str, Any]:
        return {
            "id": self.subscription_id,
            "event_name": self.event_name,
            "stream_id": self.stream_id,
            "target": {"kind": self.target_kind, "ref": self.target_ref},
            "transport": self.transport,
            "description": self.description,
            "status": self.status,
            "cursor_set": self.cursor is not None,
            "last_event_id": self.last_event_id,
            "last_error": self.last_error,
            "consecutive_failures": self.consecutive_failures,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "last_ack_at": self.last_ack_at,
        }


class StateStore:
    """SQLite-backed state store.

    A single plugin process owns one connection. All mutations are serialized
    with a process-local lock so tool handlers and delivery workers cannot
    interleave transactions.
    """

    def __init__(self, connection: sqlite3.Connection, *, receipt_retention_s: float = 7 * 86400):
        self._lock = threading.RLock()
        self._db = connection
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA busy_timeout=10000")
        self._db.executescript(_SCHEMA)
        self._db.commit()
        self._receipt_retention_s = receipt_retention_s

    @classmethod
    def open(cls, db_path: str | Path, **kwargs: Any) -> StateStore:
        path = Path(db_path).expanduser()
        path.parent.mkdir(parents=True, exist_ok=True)
        return cls(sqlite3.connect(str(path), check_same_thread=False), **kwargs)

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def _now(self) -> float:
        return time.time()

    def _record_from_row(self, row: sqlite3.Row | tuple[Any, ...]) -> SubscriptionRecord:
        return SubscriptionRecord(
            subscription_id=row[0],
            event_name=row[1],
            stream_id=row[2],
            target_kind=row[3],
            target_ref=row[4],
            transport=row[5],
            description=row[6],
            status=row[7],
            cursor=row[8],
            last_event_id=row[9],
            last_error=row[10],
            consecutive_failures=int(row[11]),
            created_at=float(row[12]),
            updated_at=float(row[13]),
            last_ack_at=float(row[14]) if row[14] is not None else None,
        )

    def list_subscriptions(self) -> list[SubscriptionRecord]:
        with self._lock:
            rows = self._db.execute(
                "SELECT subscription_id, event_name, stream_id, target_kind, target_ref, "
                "transport, description, status, cursor, last_event_id, last_error, "
                "consecutive_failures, created_at, updated_at, last_ack_at "
                "FROM notimux_subscriptions ORDER BY subscription_id"
            ).fetchall()
            return [self._record_from_row(row) for row in rows]

    def get_subscription(self, subscription_id: str) -> SubscriptionRecord | None:
        with self._lock:
            row = self._db.execute(
                "SELECT subscription_id, event_name, stream_id, target_kind, target_ref, "
                "transport, description, status, cursor, last_event_id, last_error, "
                "consecutive_failures, created_at, updated_at, last_ack_at "
                "FROM notimux_subscriptions WHERE subscription_id=?",
                (subscription_id,),
            ).fetchone()
            return self._record_from_row(row) if row is not None else None

    def upsert_subscription(
        self,
        *,
        subscription_id: str,
        event_name: str,
        stream_id: str,
        target_kind: str,
        target_ref: str,
        transport: str = "auto",
        description: str | None = None,
        reset_cursor: bool = False,
    ) -> SubscriptionRecord:
        if not VALID_SUBSCRIPTION_ID.fullmatch(subscription_id):
            raise StateError(
                "subscription id must match ^[a-z][a-z0-9_-]{0,63}$"
            )
        if not stream_id:
            raise StateError("stream id is required")
        if target_kind == "dedicated_session" and not VALID_DEDICATED_REF.fullmatch(target_ref):
            raise StateError(
                "dedicated session label must match ^[a-z][a-z0-9_-]{0,63}$"
            )
        if not target_ref:
            raise StateError("target reference is required")
        if transport not in VALID_TRANSPORTS:
            raise StateError("transport must be auto, stream, or poll")

        now = self._now()
        with self._lock:
            existing = self.get_subscription(subscription_id)
            if existing is None:
                self._db.execute(
                    "INSERT INTO notimux_subscriptions "
                    "(subscription_id, event_name, stream_id, target_kind, target_ref, "
                    "transport, description, status, cursor, last_event_id, last_error, "
                    "consecutive_failures, created_at, updated_at, last_ack_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,0,?,?,NULL)",
                    (
                        subscription_id,
                        event_name,
                        stream_id,
                        target_kind,
                        target_ref,
                        transport,
                        description,
                        "active",
                        None,
                        None,
                        None,
                        now,
                        now,
                    ),
                )
            else:
                cursor = None if reset_cursor else existing.cursor
                last_event_id = None if reset_cursor else existing.last_event_id
                if reset_cursor:
                    self._db.execute(
                        "DELETE FROM notimux_receipts WHERE subscription_id=?",
                        (subscription_id,),
                    )
                self._db.execute(
                    "UPDATE notimux_subscriptions SET event_name=?, stream_id=?, "
                    "target_kind=?, target_ref=?, transport=?, description=?, "
                    "status='active', cursor=?, last_event_id=?, last_error=NULL, "
                    "consecutive_failures=0, updated_at=? WHERE subscription_id=?",
                    (
                        event_name,
                        stream_id,
                        target_kind,
                        target_ref,
                        transport,
                        description,
                        cursor,
                        last_event_id,
                        now,
                        subscription_id,
                    ),
                )
            self._db.commit()
            record = self.get_subscription(subscription_id)
        if record is None:  # pragma: no cover - database invariant
            raise StateError("subscription disappeared during upsert")
        return record

    def pause_subscription(self, subscription_id: str) -> SubscriptionRecord | None:
        with self._lock:
            self._db.execute(
                "UPDATE notimux_subscriptions SET status='stopped', updated_at=? "
                "WHERE subscription_id=?",
                (self._now(), subscription_id),
            )
            self._db.commit()
            return self.get_subscription(subscription_id)

    def remove_subscription(self, subscription_id: str) -> bool:
        with self._lock:
            cursor = self._db.execute(
                "DELETE FROM notimux_subscriptions WHERE subscription_id=?",
                (subscription_id,),
            )
            removed = cursor.rowcount > 0
            if removed:
                self._db.execute(
                    "DELETE FROM notimux_receipts WHERE subscription_id=?",
                    (subscription_id,),
                )
            self._db.commit()
            return removed

    def receipt_seen(self, subscription_id: str, event_id: str) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM notimux_receipts WHERE subscription_id=? AND event_id=?",
                (subscription_id, event_id),
            ).fetchone()
            return row is not None

    def record_receipt(self, subscription_id: str, event_id: str) -> None:
        """Record a receipt without advancing the delivery cursor.

        Used for transport control notices that may share a poll result or
        active stream frame with an occurrence that has not been admitted yet.
        """

        now = self._now()
        with self._lock:
            with self._db:
                self._db.execute(
                    "INSERT OR IGNORE INTO notimux_receipts "
                    "(subscription_id, event_id, delivered_at) VALUES (?,?,?)",
                    (subscription_id, event_id, now),
                )
                updated = self._db.execute(
                    "UPDATE notimux_subscriptions SET updated_at=? WHERE subscription_id=?",
                    (now, subscription_id),
                )
                if updated.rowcount != 1:
                    raise StateError(f"unknown subscription: {subscription_id}")

    def record_delivery(
        self, subscription_id: str, event_id: str, cursor: str
    ) -> None:
        """Atomically record one accepted delivery and advance the cursor."""

        now = self._now()
        with self._lock:
            with self._db:
                self._db.execute(
                    "INSERT OR IGNORE INTO notimux_receipts "
                    "(subscription_id, event_id, delivered_at) VALUES (?,?,?)",
                    (subscription_id, event_id, now),
                )
                updated = self._db.execute(
                    "UPDATE notimux_subscriptions SET cursor=?, last_event_id=?, "
                    "status='active', last_error=NULL, consecutive_failures=0, "
                    "updated_at=?, last_ack_at=? WHERE subscription_id=?",
                    (cursor, event_id, now, now, subscription_id),
                )
                if updated.rowcount != 1:
                    raise StateError(f"unknown subscription: {subscription_id}")

    def advance_cursor(self, subscription_id: str, cursor: str) -> None:
        """Advance a cursor after an accepted empty poll or control notice."""

        now = self._now()
        with self._lock:
            with self._db:
                updated = self._db.execute(
                    "UPDATE notimux_subscriptions SET cursor=?, status='active', "
                    "last_error=NULL, consecutive_failures=0, updated_at=? "
                    "WHERE subscription_id=?",
                    (cursor, now, subscription_id),
                )
                if updated.rowcount != 1:
                    raise StateError(f"unknown subscription: {subscription_id}")

    def record_failure(self, subscription_id: str, error: str, *, terminal: bool = False) -> None:
        now = self._now()
        status = "error" if terminal else "active"
        with self._lock:
            with self._db:
                updated = self._db.execute(
                    "UPDATE notimux_subscriptions SET status=?, last_error=?, "
                    "consecutive_failures=consecutive_failures+1, updated_at=? "
                    "WHERE subscription_id=?",
                    (status, error[:500], now, subscription_id),
                )
                if updated.rowcount != 1:
                    raise StateError(f"unknown subscription: {subscription_id}")

    def prune_receipts(self) -> int:
        cutoff = self._now() - self._receipt_retention_s
        with self._lock:
            cursor = self._db.execute(
                "DELETE FROM notimux_receipts WHERE delivered_at < ?", (cutoff,)
            )
            self._db.commit()
            return cursor.rowcount

    def active_count(self) -> int:
        with self._lock:
            row = self._db.execute(
                "SELECT COUNT(*) FROM notimux_subscriptions WHERE status='active'"
            ).fetchone()
            return int(row[0])
