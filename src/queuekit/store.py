"""SQLite persistence and state transitions for QueueKit."""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class NotFound(Exception):
    pass


class Conflict(Exception):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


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
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        connection.execute("CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(status, available_at, created_at)")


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
        "last_error": row["last_error"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def create_job(kind: str, payload: dict[str, Any], idempotency_key: str, max_attempts: int) -> tuple[dict[str, Any], bool]:
    now = utc_now()
    job_id = str(uuid.uuid4())
    payload_json = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    connection = connect()
    try:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute("SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
        if existing:
            same_request = existing["kind"] == kind and existing["payload_json"] == payload_json
            connection.commit()
            if not same_request:
                raise Conflict("Idempotency-Key was already used with a different request body")
            return to_job(existing), False
        connection.execute(
            """INSERT INTO jobs (id, idempotency_key, kind, payload_json, status, max_attempts,
               available_at, created_at, updated_at) VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?)""",
            (job_id, idempotency_key, kind, payload_json, max_attempts, now, now, now),
        )
        row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        connection.commit()
        return to_job(row), True
    except Exception:
        if connection.in_transaction:
            connection.rollback()
        raise
    finally:
        connection.close()


def get_job(job_id: str) -> dict[str, Any]:
    with closing(connect()) as connection:
        row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise NotFound("Job not found")
    return to_job(row)


def list_jobs(status: str | None, limit: int) -> list[dict[str, Any]]:
    with closing(connect()) as connection:
        if status is None:
            rows = connection.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        else:
            rows = connection.execute(
                "SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?", (status, limit)
            ).fetchall()
    return [to_job(row) for row in rows]


def claim_job(job_id: str) -> dict[str, Any]:
    now = utc_now()
    with closing(connect()) as connection:
        connection.execute("BEGIN IMMEDIATE")
        cursor = connection.execute(
            """UPDATE jobs SET status = 'running', attempts = attempts + 1, updated_at = ?
               WHERE id = ? AND status = 'queued' AND available_at <= ?""",
            (now, job_id, now),
        )
        if cursor.rowcount != 1:
            row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            connection.commit()
            if row is None:
                raise NotFound("Job not found")
            raise Conflict("Job is not ready to claim")
        row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        connection.commit()
    return to_job(row)


def complete_job(job_id: str, result: dict[str, Any]) -> dict[str, Any]:
    now = utc_now()
    result_json = json.dumps(result, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    with closing(connect()) as connection:
        cursor = connection.execute(
            """UPDATE jobs SET status = 'completed', result_json = ?, last_error = NULL, updated_at = ?
               WHERE id = ? AND status = 'running'""",
            (result_json, now, job_id),
        )
        if cursor.rowcount != 1:
            _raise_state_error(connection, job_id)
        row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    return to_job(row)


def fail_job(job_id: str, error: str, retryable: bool) -> dict[str, Any]:
    now_dt = datetime.now(timezone.utc)
    now = now_dt.isoformat(timespec="seconds")
    connection = connect()
    try:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise NotFound("Job not found")
        if row["status"] != "running":
            raise Conflict(f"Job cannot fail from status {row['status']!r}")
        will_retry = retryable and row["attempts"] < row["max_attempts"]
        delay_seconds = min(300, 2 ** max(0, row["attempts"] - 1)) if will_retry else 0
        next_time = datetime.fromtimestamp(now_dt.timestamp() + delay_seconds, timezone.utc).isoformat(timespec="seconds")
        status = "queued" if will_retry else "failed"
        connection.execute(
            "UPDATE jobs SET status = ?, last_error = ?, available_at = ?, updated_at = ? WHERE id = ?",
            (status, error[:2000], next_time, now, job_id),
        )
        updated = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        connection.commit()
        return to_job(updated)
    except Exception:
        if connection.in_transaction:
            connection.rollback()
        raise
    finally:
        connection.close()


def _raise_state_error(connection: sqlite3.Connection, job_id: str) -> None:
    row = connection.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise NotFound("Job not found")
    raise Conflict(f"Job cannot complete from status {row['status']!r}")


def database_ready() -> bool:
    with closing(connect()) as connection:
        connection.execute("SELECT 1").fetchone()
    return True
