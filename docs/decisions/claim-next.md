# Design decision: atomic claim-next

**Status:** Accepted

## Context

A worker that lists queued jobs and then claims a selected ID needs at least two requests. Another worker can claim the same job between those requests, causing wasted polling and conflict handling.

## Decision

Add `POST /jobs/claim`. In one SQLite `BEGIN IMMEDIATE` transaction, QueueKit recovers expired leases, selects the oldest available queued job, increments its attempt, and assigns a lease. If no job is ready, it returns HTTP 200 with `{"job": null}`. Existing claim-by-ID remains available.

## Consequences

- Workers can reserve work with one request and do not need to coordinate through list results.
- SQLite write serialization ensures concurrent workers cannot receive the same job.
- Selection is ordered by availability time and creation time, then by SQLite insertion order for same-second FIFO tie-breaking.
- This is still a single-host queue. It does not provide worker identity, per-kind fairness, or distributed coordination.

## Verification

Store tests cover ordering, delayed retries, expired leases, and concurrent claimers. HTTP tests cover the response contract for claimed and idle queues. The CI workflow runs these tests across Python 3.11–3.13.
