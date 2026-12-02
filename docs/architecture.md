# QueueKit Architecture

## System boundary

QueueKit is a small single-process HTTP API backed by a local SQLite database. It persists job state and exposes it to clients and separately operated workers.

    API client -> ThreadingHTTPServer -> request validation -> SQLite store
                                                        -> job state transitions
    worker     -> GET queued jobs -> claim lease -> complete or fail

QueueKit does not launch worker processes or execute payloads. A worker is an external client that polls the API and performs the work appropriate to its own environment.

## Request and state flow

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant API
    participant SQLite
    participant Worker
    Client->>API: POST /jobs + Idempotency-Key
    API->>SQLite: Validate and insert in transaction
    SQLite-->>API: New job or existing matching job
    API-->>Client: 201 created or 200 replay
    Worker->>API: POST /jobs/claim
    API->>SQLite: Select oldest ready job and assign lease in one transaction
    SQLite-->>Worker: Job and lease expiry (or null when idle)
    Worker->>API: Complete or report failure
    API->>SQLite: Persist result or bounded retry
    Note over API,SQLite: Expired leases are recovered on a later claim
```

The diagram shows the normal request path; an idempotency-key reuse with a different body returns a conflict.

## Request and state flow

1. A client submits a job with an Idempotency-Key.
2. The API validates the JSON body and key, then stores the job and key in SQLite.
3. Repeating the same key and body returns the original job. Reusing a key with a different body returns a conflict.
4. A worker can claim a known ID or call `POST /jobs/claim`. The claim-next path selects the oldest ready job and assigns its lease in the same immediate transaction, so listing and claiming are not separate race-prone steps.
5. The worker reports completion or failure. Retryable failures are queued with bounded exponential delay until the configured attempt limit.
6. A later claim request recovers an expired lease, re-queuing the job when attempts remain and failing it when they do not.

## Design note: claim-next

The worker pull endpoint is intentionally a single SQLite operation from the caller's perspective. `BEGIN IMMEDIATE` serializes writers while QueueKit recovers expired leases, selects the oldest due job, increments its attempt, and sets its lease. If no job is due, it returns an empty result without changing a job. The API returns HTTP 200 with `{"job": null}` for an idle queue.

This favors a small, correct single-host worker API over client-side polling followed by a separate claim-by-ID call. It does not add fairness across job kinds, worker identities, or multi-host coordination; SQLite and the current service boundary remain single-host.

The store and HTTP tests cover due-time ordering, retry backoff, expired-lease recovery, empty queues, and concurrent claimants.

## Persistence and consistency

- SQLite runs in WAL mode with a busy timeout.
- Each request uses its own database connection.
- State changes are committed through explicit transactions.
- SQL values are parameterized.
- The idempotency key is not returned in API responses.
- A health check reports an unavailable database as an unhealthy service.

## Operational trade-offs

SQLite and the Python standard-library HTTP server keep the demo dependency-light and easy to run locally. The design is intentionally single-host. A multi-host deployment would require shared coordination/storage, authentication and authorization, request limits, monitoring, and deployment-specific worker management.

## Security boundary

The API has no authentication. Bind it to localhost for local review. Job payloads are caller-owned JSON and are stored as data; QueueKit does not execute them. Do not expose the service to an untrusted network.

## Verification

The GitHub Actions workflow runs linting, the store/API/concurrency test suites across Python 3.11–3.13, then builds and smoke-tests the container. See [quality.yml](../.github/workflows/quality.yml).
