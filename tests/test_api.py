"""HTTP-level tests against a real server bound to a free local port."""

from __future__ import annotations

import io

import pytest

from queuekit.app import read_json


def test_health(api) -> None:
    assert api.request("GET", "/health") == (200, {"status": "ok", "database": "ready"})


def test_health_reports_503_when_database_unavailable(api, monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("QUEUEKIT_DB_PATH", str(tmp_path / "missing" / "db.sqlite3"))
    status, body = api.request("GET", "/health")
    assert status == 503
    assert body == {"status": "unavailable"}


def test_full_lifecycle(api) -> None:
    status, body = api.create("invoice-1", max_attempts=2)
    assert status == 201 and body["created"] is True
    job_id = body["job"]["id"]

    assert api.request("POST", f"/jobs/{job_id}/claim", raw=b"")[0] == 200  # empty body is fine
    status, body = api.request("POST", f"/jobs/{job_id}/complete", {"result": {"sent": True}})
    assert status == 200 and body["job"]["status"] == "completed"
    assert api.request("GET", f"/jobs/{job_id}")[1]["job"]["result"] == {"sent": True}


def test_idempotent_replay_returns_200(api) -> None:
    first = api.create("key-1")
    replay = api.create("key-1")
    assert first[0] == 201 and replay[0] == 200
    assert replay[1]["created"] is False
    assert replay[1]["job"]["id"] == first[1]["job"]["id"]


def test_idempotency_conflict_returns_409(api) -> None:
    api.create("key-1")
    status, body = api.create("key-1", payload={"to": "someone-else@example.com"})
    assert status == 409
    assert "Idempotency-Key" in body["error"]


def test_missing_idempotency_key_names_the_header(api) -> None:
    status, body = api.request("POST", "/jobs", {"kind": "email", "payload": {}})
    assert status == 400
    assert body["error"].startswith("Idempotency-Key header must be")


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ({"payload": {}}, "kind must be"),
        ({"kind": "email", "payload": []}, "payload must be a JSON object"),
        ({"kind": "email", "payload": {}, "max_attempts": 0}, "max_attempts"),
        ({"kind": "email", "payload": {}, "max_attempts": True}, "max_attempts"),
        ({"kind": "x" * 101, "payload": {}}, "kind must be"),
    ],
)
def test_create_validation(api, body, message) -> None:
    status, response = api.request("POST", "/jobs", body, {"Idempotency-Key": "k"})
    assert status == 400 and message in response["error"]


@pytest.mark.parametrize(
    ("raw", "message"),
    [(b"{not json", "valid UTF-8 JSON"), (b"[1]", "JSON object"), (b'{"n": NaN}', "valid UTF-8 JSON")],
)
def test_malformed_bodies_are_400(api, raw, message) -> None:
    status, body = api.request("POST", "/jobs", raw=raw, headers={"Idempotency-Key": "k"})
    assert status == 400 and message in body["error"]


def test_state_conflicts_are_409(api) -> None:
    job_id = api.create("k")[1]["job"]["id"]
    status, body = api.request("POST", f"/jobs/{job_id}/complete", {})
    assert status == 409 and "queued" in body["error"]


def test_fail_validation(api) -> None:
    job_id = api.create("k")[1]["job"]["id"]
    api.request("POST", f"/jobs/{job_id}/claim", {})
    assert api.request("POST", f"/jobs/{job_id}/fail", {"error": "x", "retryable": "yes"})[0] == 400
    status, body = api.request("POST", f"/jobs/{job_id}/fail", {"error": "x", "retryable": True})
    assert status == 200 and body["job"]["status"] == "queued"


@pytest.mark.parametrize(
    "query",
    ["?status=done", "?limit=0", "?limit=101", "?limit=ten"],
)
def test_list_validation(api, query) -> None:
    assert api.request("GET", "/jobs" + query)[0] == 400


def test_list_returns_items(api) -> None:
    api.create("a")
    api.create("b")
    status, body = api.request("GET", "/jobs?status=queued&limit=1")
    assert status == 200 and body["limit"] == 1 and len(body["items"]) == 1


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/nope"),
        ("GET", "/jobs/00000000-0000-0000-0000-000000000000"),
        ("POST", "/jobs/00000000-0000-0000-0000-000000000000/claim"),
        ("POST", "/jobs/not-a-uuid/claim"),
        ("POST", "/elsewhere"),
    ],
)
def test_not_found(api, method, path) -> None:
    assert api.request(method, path, {} if method == "POST" else None)[0] == 404


class StubHandler:
    """Just enough of BaseHTTPRequestHandler for read_json."""

    def __init__(self, length: str, body: bytes = b"") -> None:
        self.headers = {"Content-Length": length}
        self.rfile = io.BytesIO(body)
        self.close_connection = False


@pytest.mark.parametrize("length", [str(2 * 1024 * 1024), "-1", "abc"])
def test_bad_content_length_is_rejected_and_connection_closed(length: str) -> None:
    # Tested without a socket: the server deliberately does not read an oversized body,
    # and closing the connection then races with the client on some platforms.
    handler = StubHandler(length)
    with pytest.raises(ValueError, match="1 MiB|integer"):
        read_json(handler)
    assert handler.close_connection is True


def test_lenient_read_drains_and_ignores_body() -> None:
    handler = StubHandler("9", b"not json!")
    assert read_json(handler, strict=False) == {}
    assert handler.rfile.read() == b""


def test_claim_next_endpoint_returns_oldest_ready_job(api) -> None:
    first = api.create("first")[1]["job"]
    second = api.create("second")[1]["job"]

    status, body = api.request("POST", "/jobs/claim", raw=b"")

    assert status == 200
    assert body["job"]["id"] == first["id"]
    assert body["job"]["status"] == "running"
    assert api.request("POST", "/jobs/claim", {})[1]["job"]["id"] == second["id"]


def test_claim_next_endpoint_returns_null_when_queue_is_idle(api) -> None:
    assert api.request("POST", "/jobs/claim", {}) == (200, {"job": None})
