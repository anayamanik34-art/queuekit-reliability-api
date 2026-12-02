"""SQLite persistence and state transitions for QueueKit."""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

DEFAULT_LEASE_SECONDS = 300
MAX_RETRY_DELAY_SECONDS = 300


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


def now_utc() -> datetime:
    """Current time; a single seam so tests can control the clock."""
    return datetime.now(UTC)


def stamp(moment: datetime) -> str:
    """Fixed-width UTC timestamp, so string comparison in SQL matches time order."""
    return moment.astimezone(UTC).isoformat(timespec="seconds")


def utc_now() -> str:
    return stamp(now_utc())


def lease_seconds() -> int:
    raw = os.environ.get("QUEUEKIT_LEASE_SECONDS", str(DEFAULT_LEASE_SECONDS))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError("QUEUEKIT_LEASE_SECONDS must be an integer") from exc
    if not 1 <= value <= 86_400:
        raise ValueError("QUEUEKIT_LEASE_SECONDS must be between 1 and 86400")
    return value


def database_path() -> Path:
    return Path(os.environ.get("QUEUEKIT_DB_PATH", "./data/queuekit.sqlite3")).expanduser()


def connect() -> sqlite3.Connection:
    path = database_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, timeout=5, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 5000")
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


@contextmanager
def transaction() -> Iterator[sqlite3.Connection]:
    """Open a write transaction that commits on success and always rolls back on error."""
    connection = connect()
    try:
        connection.execute("BEGIN IMMEDIATE")
        yield connection
        connection.commit()
    except BaseException:
        if connection.in_transaction:
            connection.rollback()
        raise
    finally:
        connection.close()


def initialize() -> None:
    with closing(connect()) as connection:
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                idempotency_key TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                result_json TEXT,
                status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed')),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                max_attempts INTEGER NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
                available_at TEXT NOT NULL,
                lease_expires_at TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        # Forward migration for databases created by v0.1, which had no lease column.
        columns = {row["name"] for row in connection.execute("PRAGMA table_info(jobs)")}
        if "lease_expires_at" not in columns:
            connection.execute("ALTER TABLE jobs ADD COLUMN lease_expires_at TEXT")
        connection.execute("CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(status, available_at, created_at)")
        connection.execute("CREATE INDEX IF NOT EXISTS jobs_leases ON jobs(status, lease_expires_at)")


def to_job(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "kind": row["kind"],
        "payload": json.loads(row["payload_json"]),
        "result": json.loads(row["result_json"]) if row["result_json"] is not None else None,
        "status": row["status"],
        "attempts": row["attempts"],
        "max_attempts": row["max_attempts"],
        "available_at": row["available_at"],
        "lease_expires_at": row["lease_expires_at"],
        "last_error": row["last_error"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def canonical_json(value: dict[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _fetch(connection: sqlite3.Connection, job_id: str) -> sqlite3.Row:
    row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise NotFound("Job not found")
    return row


def create_job(
    kind: str, payload: dict[str, Any], idempotency_key: str, max_attempts: int
) -> tuple[dict[str, Any], bool]:
    now = utc_now()
    job_id = str(uuid.uuid4())
    payload_json = canonical_json(payload)
    with transaction() as connection:
        existing = connection.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
        if existing:
            same_request = (
                existing["kind"] == kind
                and existing["payload_json"] == payload_json
                and existing["max_attempts"] == max_attempts
            )
            if not same_request:
                raise Conflict("Idempotency-Key was already used with a different request body")
            return to_job(existing), False
        connection.execute(
            """INSERT INTO jobs (id, idempotency_key, kind, payload_json, status, max_attempts,
               available_at, created_at, updated_at) VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?)""",
            (job_id, idempotency_key, kind, payload_json, max_attempts, now, now, now),
        )
        return to_job(_fetch(connection, job_id)), True


def get_job(job_id: str) -> dict[str, Any]:
    with closing(connect()) as connection:
        return to_job(_fetch(connection, job_id))


def list_jobs(status: str | None, limit: int) -> list[dict[str, Any]]:
    with closing(connect()) as connection:
        if status is None:
            rows = connection.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        else:
            rows = connection.execute(
                "SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?", (status, limit)
            ).fetchall()
    return [to_job(row) for row in rows]


def recover_expired_leases(connection: sqlite3.Connection, now: str) -> int:
    """Return abandoned 'running' jobs to the queue, or fail them if out of attempts.

    A worker that crashes after claiming a job never calls complete/fail. Without a
    lease, that job would stay 'running' forever. Must be called inside a transaction.
    """
    requeued = connection.execute(
        """UPDATE jobs SET status = 'queued', available_at = ?, lease_expires_at = NULL,
               last_error = 'lease expired before the worker reported a result', updated_at = ?
           WHERE status = 'running' AND lease_expires_at <= ? AND attempts < max_attempts""",
        (now, now, now),
    ).rowcount
    exhausted = connection.execute(
        """UPDATE jobs SET status = 'failed', lease_expires_at = NULL,
               last_error = 'lease expired and no attempts remain', updated_at = ?
           WHERE status = 'running' AND lease_expires_at <= ? AND attempts >= max_attempts""",
        (now, now),
    ).rowcount
    return requeued + exhausted


def claim_next_job() -> dict[str, Any] | None:
    """Atomically claim the oldest available queued job, or return None when idle."""
    moment = now_utc()
    now = stamp(moment)
    lease_until = stamp(moment + timedelta(seconds=lease_seconds()))
    with transaction() as connection:
        recover_expired_leases(connection, now)
        candidate = connection.execute(
            """SELECT id FROM jobs
               WHERE status = 'queued' AND available_at <= ?
               ORDER BY available_at ASC, created_at ASC, rowid ASC
               LIMIT 1""",
            (now,),
        ).fetchone()
        if candidate is None:
            return None
        job_id = candidate["id"]
        cursor = connection.execute(
            """UPDATE jobs SET status = 'running', attempts = attempts + 1,
                   lease_expires_at = ?, updated_at = ?
               WHERE id = ? AND status = 'queued' AND available_at <= ?""",
            (lease_until, now, job_id, now),
        )
        if cursor.rowcount != 1:
            raise Conflict("Job is no longer ready to claim")
        return to_job(_fetch(connection, job_id))


def claim_job(job_id: str) -> dict[str, Any]:
    moment = now_utc()
    now = stamp(moment)
    lease_until = stamp(moment + timedelta(seconds=lease_seconds()))
    with transaction() as connection:
        recover_expired_leases(connection, now)
        cursor = connection.execute(
            """UPDATE jobs SET status = 'running', attempts = attempts + 1,
                   lease_expires_at = ?, updated_at = ?
               WHERE id = ? AND status = 'queued' AND available_at <= ?""",
            (lease_until, now, job_id, now),
        )
        claimed = cursor.rowcount == 1
        row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    # Raise only after commit, so lease recovery is persisted even when this claim loses.
    if row is None:
        raise NotFound("Job not found")
    if not claimed:
        raise Conflict("Job is not ready to claim")
    return to_job(row)


def complete_job(job_id: str, result: dict[str, Any]) -> dict[str, Any]:
    now = utc_now()
    result_json = canonical_json(result)
    with transaction() as connection:
        cursor = connection.execute(
            """UPDATE jobs SET status = 'completed', result_json = ?, last_error = NULL,
                   lease_expires_at = NULL, updated_at = ?
               WHERE id = ? AND status = 'running'""",
            (result_json, now, job_id),
        )
        row = _fetch(connection, job_id)
        if cursor.rowcount != 1:
            raise Conflict(f"Job cannot complete from status {row['status']!r}")
        return to_job(row)


def retry_delay_seconds(attempts: int) -> int:
    """Exponential backoff: 1s, 2s, 4s, ... capped at five minutes."""
    return min(MAX_RETRY_DELAY_SECONDS, 2 ** max(0, attempts - 1))


def fail_job(job_id: str, error: str, retryable: bool) -> dict[str, Any]:
    moment = now_utc()
    now = stamp(moment)
    with transaction() as connection:
        row = _fetch(connection, job_id)
        if row["status"] != "running":
            raise Conflict(f"Job cannot fail from status {row['status']!r}")
        will_retry = retryable and row["attempts"] < row["max_attempts"]
        delay = retry_delay_seconds(row["attempts"]) if will_retry else 0
        connection.execute(
            """UPDATE jobs SET status = ?, last_error = ?, available_at = ?,
                   lease_expires_at = NULL, updated_at = ? WHERE id = ?""",
            ("queued" if will_retry else "failed", error[:2000], stamp(moment + timedelta(seconds=delay)), now, job_id),
        )
        return to_job(_fetch(connection, job_id))


def database_ready() -> bool:
    try:
        with closing(connect()) as connection:
            connection.execute("SELECT 1 FROM jobs LIMIT 1").fetchall()
    except (sqlite3.Error, OSError):
        return False
    return True
