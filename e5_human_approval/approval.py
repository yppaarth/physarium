"""Durable, payload-bound human approval requests backed by SQLite."""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
import hashlib
import sqlite3
import time
from typing import Callable
from uuid import uuid4


class ApprovalError(ValueError):
    """Raised when an approval request is invalid or cannot be approved."""


@dataclass(frozen=True)
class ApprovalRequest:
    request_id: str
    payload_hash: str
    expires_at: float
    status: str
    approved_at: float | None = None


def payload_hash(payload: str | bytes) -> str:
    """Hash the exact payload bytes (strings are encoded as UTF-8)."""
    if isinstance(payload, str):
        payload = payload.encode("utf-8")
    if not isinstance(payload, bytes):
        raise TypeError("payload must be str or bytes")
    return hashlib.sha256(payload).hexdigest()


class ApprovalStore:
    """Create, approve, and validate requests using a durable SQLite database.

    Expiration is enforced whenever a request is read or changed, and by
    ``expire_due`` for callers that want an explicit periodic sweep.
    """

    def __init__(self, database: str, clock: Callable[[], float] = time.time):
        self._database = database
        self._clock = clock
        with closing(self._connect()) as connection:
            connection.execute(
                """CREATE TABLE IF NOT EXISTS approvals (
                    request_id TEXT PRIMARY KEY,
                    payload_hash TEXT NOT NULL,
                    expires_at REAL NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'expired')),
                    approved_at REAL
                )"""
            )

    def create_request(self, payload: str | bytes, ttl_seconds: float) -> ApprovalRequest:
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        now = self._clock()
        request = ApprovalRequest(
            request_id=str(uuid4()),
            payload_hash=payload_hash(payload),
            expires_at=now + ttl_seconds,
            status="pending",
        )
        with closing(self._connect()) as connection:
            connection.execute(
                "INSERT INTO approvals (request_id, payload_hash, expires_at, status) "
                "VALUES (?, ?, ?, 'pending')",
                (request.request_id, request.payload_hash, request.expires_at),
            )
        return request

    def approve(self, request_id: str) -> ApprovalRequest:
        now = self._clock()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._expire_due(connection, now)
            cursor = connection.execute(
                "UPDATE approvals SET status = 'approved', approved_at = ? "
                "WHERE request_id = ? AND status = 'pending' AND expires_at > ?",
                (now, request_id, now),
            )
            if cursor.rowcount != 1:
                # Preserve any expiry transition even when this approval loses.
                connection.commit()
                raise ApprovalError("request is missing, expired, or already approved")
            connection.commit()
        return self.get_request(request_id)

    def validate(self, request_id: str, payload: str | bytes) -> bool:
        """Return true only for the approved exact payload before expiry."""
        now = self._clock()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._expire_due(connection, now)
            row = connection.execute(
                "SELECT payload_hash, expires_at, status FROM approvals WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            connection.commit()
        return bool(
            row
            and row["status"] == "approved"
            and row["expires_at"] > now
            and row["payload_hash"] == payload_hash(payload)
        )

    def get_request(self, request_id: str) -> ApprovalRequest | None:
        now = self._clock()
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._expire_due(connection, now)
            row = connection.execute(
                "SELECT request_id, payload_hash, expires_at, status, approved_at "
                "FROM approvals WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            connection.commit()
        return ApprovalRequest(*row) if row else None

    def expire_due(self) -> int:
        """Mark all pending requests past expiry as expired; return the count."""
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            count = self._expire_due(connection, self._clock())
            connection.commit()
            return count

    def _expire_due(self, connection: sqlite3.Connection, now: float) -> int:
        cursor = connection.execute(
            "UPDATE approvals SET status = 'expired' "
            "WHERE status = 'pending' AND expires_at <= ?",
            (now,),
        )
        return cursor.rowcount

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self._database, timeout=30, isolation_level=None)
        connection.row_factory = sqlite3.Row
        return connection
