"""Small JSON HTTP API for a persistent job queue."""

from __future__ import annotations

import json
import logging
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlsplit

from queuekit.store import (
    Conflict,
    NotFound,
    claim_job,
    claim_next_job,
    complete_job,
    create_job,
    database_ready,
    fail_job,
    get_job,
    initialize,
    list_jobs,
)

LOG = logging.getLogger("queuekit")
MAX_BODY_BYTES = 1_048_576
JOB_ID = re.compile(r"^/jobs/([0-9a-f-]{36})(?:/(claim|complete|fail))?$")


def reject_nonstandard_constant(value: str) -> None:
    raise ValueError(f"Invalid JSON number: {value}")


def response(handler: BaseHTTPRequestHandler, status: int, body: dict[str, Any]) -> None:
    encoded = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(encoded)))
    handler.send_header("Cache-Control", "no-store")
    handler.end_headers()
    handler.wfile.write(encoded)


def read_json(handler: BaseHTTPRequestHandler, strict: bool = True) -> dict[str, Any]:
    """Read and parse the request body; with strict=False the body is drained and ignored."""
    raw_length = handler.headers.get("Content-Length", "0")
    try:
        length = int(raw_length)
    except ValueError as exc:
        handler.close_connection = True
        raise ValueError("Content-Length must be an integer") from exc
    if length < 0 or length > MAX_BODY_BYTES:
        # The body is not read, so the connection cannot be reused safely.
        handler.close_connection = True
        raise ValueError("Request body must be no larger than 1 MiB")
    if length == 0:
        return {}
    raw = handler.rfile.read(length)
    if not strict:
        return {}
    try:
        data = json.loads(raw, parse_constant=reject_nonstandard_constant)
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
        raise ValueError("Request body must contain valid UTF-8 JSON") from exc
    if not isinstance(data, dict):
        raise ValueError("Request body must be a JSON object")
    return data


def required_string(data: dict[str, Any], key: str, maximum: int) -> str:
    value = data.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError(f"{key} must be a non-empty string of at most {maximum} characters")
    return value.strip()


class Handler(BaseHTTPRequestHandler):
    server_version = "QueueKit/0.2"

    def log_message(self, format: str, *args: Any) -> None:
        LOG.info("%s - %s", self.address_string(), format % args)

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        try:
            if parsed.path == "/health":
                if database_ready():
                    response(self, 200, {"status": "ok", "database": "ready"})
                else:
                    response(self, 503, {"status": "unavailable"})
                return
            if parsed.path == "/jobs":
                query = parse_qs(parsed.query, strict_parsing=False)
                status_values = query.get("status", [None])
                status = status_values[-1]
                if status not in (None, "queued", "running", "completed", "failed"):
                    raise ValueError("status must be queued, running, completed, or failed")
                limit_values = query.get("limit", ["50"])
                try:
                    limit = int(limit_values[-1])
                except ValueError as exc:
                    raise ValueError("limit must be an integer from 1 to 100") from exc
                if not 1 <= limit <= 100:
                    raise ValueError("limit must be an integer from 1 to 100")
                response(self, 200, {"items": list_jobs(status, limit), "limit": limit})
                return
            match = JOB_ID.fullmatch(parsed.path)
            if match and match.group(2) is None:
                response(self, 200, {"job": get_job(match.group(1))})
                return
            response(self, 404, {"error": "Not found"})
        except ValueError as exc:
            response(self, 400, {"error": str(exc)})
        except NotFound as exc:
            response(self, 404, {"error": str(exc)})
        except Exception:
            LOG.exception("Unhandled error while serving GET %s", parsed.path)
            response(self, 500, {"error": "Internal server error"})

    def do_POST(self) -> None:
        parsed = urlsplit(self.path)
        try:
            if parsed.path == "/jobs":
                data = read_json(self)
                kind = required_string(data, "kind", 100)
                payload = data.get("payload")
                if not isinstance(payload, dict):
                    raise ValueError("payload must be a JSON object")
                key = required_string(
                    {"Idempotency-Key header": self.headers.get("Idempotency-Key", "")}, "Idempotency-Key header", 128
                )
                attempts = data.get("max_attempts", 3)
                if isinstance(attempts, bool) or not isinstance(attempts, int) or not 1 <= attempts <= 10:
                    raise ValueError("max_attempts must be an integer from 1 to 10")
                job, created = create_job(kind, payload, key, attempts)
                response(self, 201 if created else 200, {"job": job, "created": created})
                return

            if parsed.path == "/jobs/claim":
                read_json(self)
                response(self, 200, {"job": claim_next_job()})
                return

            match = JOB_ID.fullmatch(parsed.path)
            if not match or match.group(2) is None:
                # Consume the body first: replying with unread bytes in the socket makes some
                # TCP stacks reset the connection, so the client never sees the 404.
                read_json(self, strict=False)
                response(self, 404, {"error": "Not found"})
                return
            job_id, action = match.groups()
            data = read_json(self)
            if action == "claim":
                job = claim_job(job_id)
            elif action == "complete":
                result = data.get("result", {})
                if not isinstance(result, dict):
                    raise ValueError("result must be a JSON object")
                job = complete_job(job_id, result)
            else:
                error = required_string(data, "error", 2000)
                retryable = data.get("retryable", False)
                if not isinstance(retryable, bool):
                    raise ValueError("retryable must be a boolean")
                job = fail_job(job_id, error, retryable)
            response(self, 200, {"job": job})
        except ValueError as exc:
            response(self, 400, {"error": str(exc)})
        except NotFound as exc:
            response(self, 404, {"error": str(exc)})
        except Conflict as exc:
            response(self, 409, {"error": str(exc)})
        except Exception:
            LOG.exception("Unhandled error while serving POST %s", parsed.path)
            response(self, 500, {"error": "Internal server error"})


def build_server(host: str, port: int) -> ThreadingHTTPServer:
    """Create a ready-to-serve server; port 0 picks a free port (used by tests)."""
    initialize()
    return ThreadingHTTPServer((host, port), Handler)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    host = os.environ.get("QUEUEKIT_HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "8000"))
    server = build_server(host, port)
    LOG.info("QueueKit listening on port %s", server.server_port)
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        LOG.info("Shutting down")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
