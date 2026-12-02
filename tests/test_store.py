"""State-machine tests for the SQLite store, using a fake clock."""

from __future__ import annotations

import sqlite3
import threading
from contextlib import closing

import pytest

from queuekit import store
from queuekit.store import Conflict, NotFound


def make_job(key: str = "k1", max_attempts: int = 3) -> dict:
    job, created = store.create_job("email", {"to": "a@example.com"}, key, max_attempts)
    assert created
    return job


def test_create_is_idempotent_for_identical_requests(clock) -> None:
    first = make_job()
    again, created = store.create_job("email", {"to": "a@example.com"}, "k1", 3)
    assert created is False
    assert again["id"] == first["id"]


def test_payload_key_order_does_not_matter(clock) -> None:
    store.create_job("email", {"a": 1, "b": 2}, "k1", 3)
    _, created = store.create_job("email", {"b": 2, "a": 1}, "k1", 3)
    assert created is False


@pytest.mark.parametrize(
    ("kind", "payload", "attempts"),
    [("sms", {"to": "a@example.com"}, 3), ("email", {"to": "b@example.com"}, 3), ("email", {"to": "a@example.com"}, 5)],
)
def test_reusing_key_with_different_request_conflicts(clock, kind, payload, attempts) -> None:
    make_job()
    with pytest.raises(Conflict, match="Idempotency-Key"):
        store.create_job(kind, payload, "k1", attempts)


def test_happy_path_claim_then_complete(clock) -> None:
    job = make_job()
    claimed = store.claim_job(job["id"])
    assert claimed["status"] == "running"
    assert claimed["attempts"] == 1
    assert claimed["lease_expires_at"] == "2026-01-01T09:01:00+00:00"
    done = store.complete_job(job["id"], {"sent": True})
    assert done["status"] == "completed"
    assert done["result"] == {"sent": True}
    assert done["lease_expires_at"] is None


def test_cannot_claim_twice(clock) -> None:
    job = make_job()
    store.claim_job(job["id"])
    with pytest.raises(Conflict, match="not ready"):
        store.claim_job(job["id"])


def test_unknown_job_is_not_found(clock) -> None:
    for action in (store.get_job, store.claim_job):
        with pytest.raises(NotFound):
            action("00000000-0000-0000-0000-000000000000")
    with pytest.raises(NotFound):
        store.complete_job("00000000-0000-0000-0000-000000000000", {})
    with pytest.raises(NotFound):
        store.fail_job("00000000-0000-0000-0000-000000000000", "x", True)


def test_complete_requires_running(clock) -> None:
    job = make_job()
    with pytest.raises(Conflict, match="cannot complete from status 'queued'"):
        store.complete_job(job["id"], {})


def test_retryable_failure_backs_off_exponentially(clock) -> None:
    job = make_job(max_attempts=3)
    store.claim_job(job["id"])
    failed = store.fail_job(job["id"], "smtp timeout", retryable=True)
    assert failed["status"] == "queued"
    assert failed["available_at"] == "2026-01-01T09:00:01+00:00"
    with pytest.raises(Conflict):
        store.claim_job(job["id"])  # not yet available
    clock.advance(1)
    store.claim_job(job["id"])
    second = store.fail_job(job["id"], "smtp timeout", retryable=True)
    assert second["available_at"] == "2026-01-01T09:00:03+00:00"  # 2-second delay


def test_retries_stop_at_max_attempts(clock) -> None:
    job = make_job(max_attempts=2)
    for _ in range(2):
        store.claim_job(job["id"])
        result = store.fail_job(job["id"], "boom", retryable=True)
        clock.advance(10)
    assert result["status"] == "failed"
    assert result["attempts"] == 2


def test_non_retryable_failure_is_terminal(clock) -> None:
    job = make_job(max_attempts=5)
    store.claim_job(job["id"])
    assert store.fail_job(job["id"], "bad address", retryable=False)["status"] == "failed"


def test_error_messages_are_truncated(clock) -> None:
    job = make_job()
    store.claim_job(job["id"])
    assert len(store.fail_job(job["id"], "x" * 5000, retryable=False)["last_error"]) == 2000


@pytest.mark.parametrize(("attempts", "delay"), [(1, 1), (2, 2), (5, 16), (9, 256), (10, 300), (30, 300)])
def test_retry_delay_is_capped(attempts: int, delay: int) -> None:
    assert store.retry_delay_seconds(attempts) == delay


def test_expired_lease_returns_job_to_queue(clock) -> None:
    job = make_job(max_attempts=3)
    store.claim_job(job["id"])  # worker "crashes" and never reports back
    clock.advance(61)
    reclaimed = store.claim_job(job["id"])
    assert reclaimed["status"] == "running"
    assert reclaimed["attempts"] == 2
    assert "lease expired" in reclaimed["last_error"]


def test_expired_lease_without_attempts_left_fails_job(clock) -> None:
    job = make_job(max_attempts=1)
    store.claim_job(job["id"])
    clock.advance(61)
    with pytest.raises(Conflict):
        store.claim_job(job["id"])
    final = store.get_job(job["id"])
    assert final["status"] == "failed"
    assert final["last_error"] == "lease expired and no attempts remain"


def test_lease_recovery_persists_even_when_claim_loses(clock) -> None:
    abandoned = make_job("a")
    other = make_job("b")
    store.claim_job(abandoned["id"])
    store.claim_job(other["id"])
    clock.advance(61)
    store.complete_job(other["id"], {})
    with pytest.raises(Conflict):
        store.claim_job(other["id"])  # this claim fails...
    assert store.get_job(abandoned["id"])["status"] == "queued"  # ...but recovery committed


def test_list_jobs_filters_and_limits(clock) -> None:
    for index in range(5):
        make_job(f"k{index}")
        clock.advance(1)
    store.claim_job(store.list_jobs("queued", 1)[0]["id"])
    assert len(store.list_jobs(None, 3)) == 3
    assert len(store.list_jobs("running", 100)) == 1
    assert len(store.list_jobs("queued", 100)) == 4


def test_only_one_concurrent_claim_wins() -> None:
    job = make_job()
    barrier = threading.Barrier(8)
    outcomes: list[str] = []

    def worker() -> None:
        barrier.wait()
        try:
            store.claim_job(job["id"])
            outcomes.append("won")
        except Conflict:
            outcomes.append("lost")

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert outcomes.count("won") == 1
    assert store.get_job(job["id"])["attempts"] == 1


def test_initialize_migrates_v01_schema(tmp_path, monkeypatch) -> None:
    legacy = tmp_path / "legacy.sqlite3"
    with closing(sqlite3.connect(legacy)) as connection:
        connection.execute(
            """CREATE TABLE jobs (id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE, kind TEXT NOT NULL,
               payload_json TEXT NOT NULL, result_json TEXT, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
               max_attempts INTEGER NOT NULL, available_at TEXT NOT NULL, last_error TEXT,
               created_at TEXT NOT NULL, updated_at TEXT NOT NULL)"""
        )
        connection.commit()
    monkeypatch.setenv("QUEUEKIT_DB_PATH", str(legacy))
    store.initialize()
    store.initialize()  # idempotent
    job = make_job()
    assert store.claim_job(job["id"])["lease_expires_at"] is not None


@pytest.mark.parametrize("value", ["0", "abc", "100000"])
def test_lease_setting_is_validated(monkeypatch, value: str) -> None:
    monkeypatch.setenv("QUEUEKIT_LEASE_SECONDS", value)
    with pytest.raises(ValueError, match="QUEUEKIT_LEASE_SECONDS"):
        store.lease_seconds()


def test_database_ready_reports_failure(monkeypatch, tmp_path) -> None:
    assert store.database_ready() is True
    monkeypatch.setenv("QUEUEKIT_DB_PATH", str(tmp_path / "empty.sqlite3"))
    assert store.database_ready() is False  # no jobs table yet


def test_claim_next_returns_oldest_available_job(clock) -> None:
    first = make_job("first")
    clock.advance(1)
    second = make_job("second")

    claimed_first = store.claim_next_job()
    claimed_second = store.claim_next_job()

    assert claimed_first["id"] == first["id"]
    assert claimed_first["status"] == "running"
    assert claimed_first["attempts"] == 1
    assert claimed_second["id"] == second["id"]
    assert store.claim_next_job() is None


def test_claim_next_skips_a_retry_until_its_backoff_expires(clock) -> None:
    retry = make_job("retry")
    store.claim_job(retry["id"])
    store.fail_job(retry["id"], "temporary", retryable=True)
    ready = make_job("ready")

    assert store.claim_next_job()["id"] == ready["id"]
    clock.advance(1)
    assert store.claim_next_job()["id"] == retry["id"]


def test_claim_next_recovers_expired_leases(clock) -> None:
    job = make_job(max_attempts=3)
    store.claim_job(job["id"])
    clock.advance(61)

    recovered = store.claim_next_job()

    assert recovered["id"] == job["id"]
    assert recovered["status"] == "running"
    assert recovered["attempts"] == 2
    assert "lease expired" in recovered["last_error"]


def test_only_one_concurrent_claim_next_wins() -> None:
    make_job()
    barrier = threading.Barrier(8)
    outcomes: list[str | None] = []

    def worker() -> None:
        barrier.wait()
        job = store.claim_next_job()
        outcomes.append(job["id"] if job else None)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    claimed = [job_id for job_id in outcomes if job_id is not None]
    assert len(claimed) == 1
    assert store.get_job(claimed[0])["attempts"] == 1
