# QueueKit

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

Workers claim a ready job, then complete or fail it:

```bash
curl -X POST http://localhost:8000/jobs/JOB_ID/claim -H 'Content-Type: application/json' -d '{}'
curl -X POST http://localhost:8000/jobs/JOB_ID/complete -H 'Content-Type: application/json' -d '{"result":{"sent":true}}'
curl -X POST http://localhost:8000/jobs/JOB_ID/fail -H 'Content-Type: application/json' -d '{"error":"temporary mail provider issue","retryable":true}'
```

`GET /jobs`, `GET /jobs/{id}`, and `GET /health` are also available. List filtering accepts `status` and a `limit` from 1 to 100. Job bodies are capped at 1 MiB. Retryable failures use exponential delay, capped at five minutes; attempts stop at the job's configured maximum (1–10).

## Operational choices

- SQLite runs in WAL mode with a busy timeout. Each request gets its own connection; worker claims are serialized in a short `BEGIN IMMEDIATE` transaction so only one claimant wins.
- SQL values are passed as parameters. Responses omit idempotency keys and return stable JSON error shapes.
- The container runs as a non-root user, keeps state in a mounted volume, and uses a read-only root filesystem.
- No external HTTP service or background worker is launched automatically. A separate worker can poll `GET /jobs?status=queued`, claim work, and call the completion/failure endpoint.

## Scope

This is a portfolio reference service, not a distributed production queue. The API has no authentication and is intended for local demonstration; do not expose it directly to an untrusted network. SQLite and the built-in HTTP server keep the operational footprint small; a multi-host deployment would need a shared database, authentication/authorization, rate limiting, and metrics. Job payloads are caller-owned JSON data and are not executed by QueueKit.

## License

MIT. See [`LICENSE`](LICENSE).
