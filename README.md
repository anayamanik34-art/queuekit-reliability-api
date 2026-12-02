# QueueKit

[![CI](https://github.com/anayamanik34-art/queuekit-reliability-api/actions/workflows/quality.yml/badge.svg)](https://github.com/anayamanik34-art/queuekit-reliability-api/actions/workflows/quality.yml)

## Architecture

See [the architecture and failure-flow notes](docs/architecture.md) for the service boundary, persistence model, worker lease lifecycle, and operational trade-offs. The [claim-next design decision](docs/decisions/claim-next.md) explains the new atomic worker pull endpoint.

**A compact, persistent job-queue API with explicit state transitions.** It uses only Python's standard library: `ThreadingHTTPServer` for HTTP and SQLite for durable local state. The project demonstrates API boundaries, idempotent submission, safe SQL parameters, atomic worker claims, retry limits, and predictable failure responses in a small runnable service.

## Start locally

Requires Python 3.11 or newer.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -e .
$env:QUEUEKIT_DB_PATH = ".\data\queuekit.sqlite3"
queuekit
```

The service listens on `http://localhost:8000`. To run it in the background as a container, use `docker compose up --build`; the database is stored in a named volume.

## API

Create a job (the idempotency key is required):

```bash
curl -i -X POST http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: invoice-2026-00041' \
  -d '{"kind":"invoice-email","payload":{"invoice_id":"00041"},"max_attempts":3}'
```

The first request returns `201 Created`; repeating the same key and body returns the original job. Reusing a key with a different body returns `409 Conflict`.

Workers can atomically claim the oldest ready job with one request. It returns `{"job": null}` when the queue has no ready work:

```bash
curl -i -X POST http://localhost:8000/jobs/claim \
  -H 'Content-Type: application/json' -d '{}'
```

This avoids listing queued jobs and then racing to claim each one. The claim, attempt increment, and lease assignment happen in one SQLite write transaction.

A worker that already knows a job ID can still claim it directly. After either claim path, complete or fail the job:

```bash
curl -X POST http://localhost:8000/jobs/JOB_ID/claim -H 'Content-Type: application/json' -d '{}'
curl -X POST http://localhost:8000/jobs/JOB_ID/complete -H 'Content-Type: application/json' -d '{"result":{"sent":true}}'
curl -X POST http://localhost:8000/jobs/JOB_ID/fail -H 'Content-Type: application/json' -d '{"error":"temporary mail provider issue","retryable":true}'
```

`GET /jobs`, `GET /jobs/{id}`, and `GET /health` are also available. List filtering accepts `status` and a `limit` from 1 to 100. Job bodies are capped at 1 MiB. Retryable failures use exponential delay, capped at five minutes; attempts stop at the job's configured maximum (1–10).

## Worker leases (crash recovery)

A claim gives the worker a lease (`lease_expires_at`, default 300 seconds, set with `QUEUEKIT_LEASE_SECONDS`). If a worker crashes and never reports back, the next claim request recovers the abandoned job: it returns to `queued` while attempts remain, or becomes `failed` with `last_error = "lease expired and no attempts remain"`. Databases created by v0.1 are migrated automatically on start.

## Operational choices

- SQLite runs in WAL mode with a busy timeout. Each request gets its own connection; worker claims are serialized in a short `BEGIN IMMEDIATE` transaction so only one claimant wins (verified by a concurrent-claim test).
- `GET /health` returns `503` when the database is unreachable, so orchestrators can restart or drain the instance.
- SQL values are passed as parameters. Responses omit idempotency keys and return stable JSON error shapes.
- The container runs as a non-root user, keeps state in a mounted volume, and uses a read-only root filesystem.
- No external HTTP service or background worker is launched automatically. A separate worker can call `POST /jobs/claim` to atomically reserve available work, then call the completion/failure endpoint.

## Testing

```bash
python -m pip install -e ".[dev]"
ruff check .
pytest --cov=queuekit     # 65 tests: state machine, HTTP API, leases, migration, concurrency, claim-next
```

Tests use an isolated SQLite file per test, a fake clock for backoff and lease timing, and a real server bound to a free port. CI runs them on Python 3.11–3.13, then builds the Docker image and smoke-tests it.

## Changelog

- **0.2.0**: worker leases with automatic recovery of abandoned jobs, v0.1 schema migration, `503` health response on database failure, `max_attempts` included in the idempotency check, clearer missing-header error, empty-body claims accepted, request bodies drained before 404 replies (fixes connection resets seen by clients), a 59-test pytest suite and container smoke test in CI.
- **0.1.0**: initial API, idempotent submission, atomic claims and bounded retries.

## Scope

This is a portfolio reference service, not a distributed production queue. The API has no authentication and is intended for local demonstration; do not expose it directly to an untrusted network. SQLite and the built-in HTTP server keep the operational footprint small; a multi-host deployment would need a shared database, authentication/authorization, rate limiting, and metrics. Job payloads are caller-owned JSON data and are not executed by QueueKit.

## License

MIT. See [`LICENSE`](LICENSE).

## Screenshots and examples

QueueKit is an HTTP API with no graphical interface. The API examples above show job creation, claiming, completion, and failure; the test suite documents state transitions and recovery behavior.

## Business value

Explicit job states, idempotent submissions, bounded retries, and lease recovery illustrate practical safeguards for background work where duplicate or abandoned jobs can create operational confusion.

## Tech stack

Python 3.11+ standard library · ThreadingHTTPServer · SQLite · Docker Compose (optional).
