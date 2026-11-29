"""Shared fixtures: an isolated database per test, a controllable clock, and a live server."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from queuekit import store
from queuekit.app import build_server


@pytest.fixture(autouse=True)
def isolated_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "queuekit.sqlite3"
    monkeypatch.setenv("QUEUEKIT_DB_PATH", str(path))
    monkeypatch.setenv("QUEUEKIT_LEASE_SECONDS", "60")
    store.initialize()
    return path


class Clock:
    """A fake clock tests can move forward explicitly."""

    def __init__(self) -> None:
        self.now = datetime(2026, 1, 1, 9, 0, 0, tzinfo=UTC)

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture()
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    fake = Clock()
    monkeypatch.setattr(store, "now_utc", fake)
    return fake


class Api:
    def __init__(self, base: str) -> None:
        self.base = base

    def request(
        self, method: str, path: str, body: Any = None, headers: dict[str, str] | None = None, raw: bytes | None = None
    ) -> tuple[int, dict[str, Any]]:
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(self.base + path, data=data, method=method, headers=headers or {})
        if data is not None and "Content-Type" not in req.headers:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read())

    def create(self, key: str, kind: str = "email", payload: dict | None = None, **extra: Any):
        body = {"kind": kind, "payload": payload or {"to": "a@example.com"}, **extra}
        return self.request("POST", "/jobs", body, {"Idempotency-Key": key})


@pytest.fixture()
def api() -> Iterator[Api]:
    server = build_server("127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        yield Api(f"http://127.0.0.1:{server.server_port}")
    finally:
        server.shutdown()
        server.server_close()
