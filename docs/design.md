# Design

This document is the implementation-level map of the service.

## Core runtime flow

The service runs the same pattern in every replica:

```mermaid
flowchart TD
  A["Dispatcher goroutine"] --> B["Claim due endpoints from PostgreSQL"]
  B --> C["Admission channel"]
  C --> D["Worker goroutines"]
  D --> E["Outbound HTTP check"]
  E --> F["Fenced completion transaction"]
  F --> G["Authoritative result/history tables"]
```

### What each stage does

- The dispatcher claims due endpoints in short transactions using row locks.
- The admission channel is the small queue of work the pod has already accepted but has not started yet.
- Workers execute HTTP checks outside any database transaction.
- Completion is fenced by lease owner/token/deadline so a late worker cannot overwrite newer authoritative state.

### Why locks and leases are both necessary

Row locks and leases solve different problems and both are required.

- The row lock is the scheduling lock. It prevents two replicas from claiming the same due row at the same time while the dispatcher is choosing work.
- The lease is the execution lock. It protects the time after a row is claimed and before the result is written back.
- The lease token, owner, and deadline make completion safe. If a worker is late, restarted, or replaced by another pod, the database rejects the stale completion instead of letting it overwrite the latest state.

That split is what lets the service scale horizontally without a global coordinator. The database decides who gets the work, and the lease decides whether the result is still valid when the worker finishes.

### A simple example

Suppose endpoint `A` is due at 10:00:00.

1. The dispatcher on Pod 1 reads PostgreSQL and locks the row for endpoint `A`.
2. Pod 1 marks that row with a lease owner, lease token, and lease deadline.
3. Pod 1 sends the HTTP request to the target.
4. When the request finishes, Pod 1 writes the result back to PostgreSQL.

If Pod 2 also tries to claim endpoint `A` at the same time, it cannot get the row lock, so it skips that row.

If Pod 1 finishes too late, after the lease deadline, PostgreSQL rejects the write because the lease is no longer valid. That prevents an old result from overwriting a newer one.

Writing the result back means writing the check outcome, timestamps, and any state change into the database tables.

### What happens when HPA scales or a pod crashes

#### HPA scales up

If the HPA adds another pod, the new pod starts running the same dispatcher loop.

- it claims different due rows
- it does not steal rows already leased by another pod
- the extra capacity helps drain backlog faster

Example: if Pod 1 is busy and Pod 2 starts, Pod 2 picks up other due endpoints that Pod 1 has not claimed yet.

#### HPA scales down

If the HPA removes a pod, that pod stops taking new work.

- work it has already claimed is still protected by its lease
- if the pod finishes in time, it writes the result normally
- if it disappears before finishing, the lease expires and another pod can reclaim the row later

Example: Pod 1 is terminated while it is checking endpoint `A`. The row stays owned by Pod 1 until the lease expires, and then another pod can claim it.

#### Pod crashes

If a pod crashes after claiming work:

- the lease is still visible in PostgreSQL
- the crashed pod cannot write the result
- after the lease expires, a healthy pod can claim the row again

Example: Pod 1 crashes after sending the HTTP request but before writing the result. The old lease expires, Pod 2 reclaims the row, and Pod 2 runs the check again.

## Tuning knobs

The chart and process expose a small set of scheduler knobs. These values are not arbitrary feature flags; they are the service’s capacity model:

| Setting | Where it lives | What it controls |
|---|---|---|
| `checker.workerCount` | Helm `values.yaml` → `WORKER_COUNT` | How many checks one pod may run at once. |
| `checker.outboundRPS` | Helm `values.yaml` → `OUTBOUND_RPS` | How fast one pod may start new outbound checks. |
| `checker.maxClaimBatchSize` | Helm `values.yaml` → `MAX_CLAIM_BATCH_SIZE` | How many due rows the dispatcher tries to claim in one database call. |
| `checker.requestTimeout` | Helm `values.yaml` → `REQUEST_TIMEOUT` | How long one HTTP check may run before it is treated as timed out. |
| `checker.pollJitter` | Helm `values.yaml` → `POLL_JITTER` | Small random delay that prevents all pods from polling at the same instant. |
| `checker.emptyPollMaxBackoff` | Helm `values.yaml` → `EMPTY_POLL_MAX_BACKOFF` | Maximum wait after a poll finds no work. |
| `checker.dbRetryInitial` | Helm `values.yaml` → `DB_RETRY_INITIAL` | First retry delay when PostgreSQL is slow or briefly unavailable. |
| `checker.dbRetryMax` | Helm `values.yaml` → `DB_RETRY_MAX` | Largest retry delay for database operations. |

Lease duration is fixed in code at 15 seconds. Poll interval is fixed at 1 second. Those constants define the hard envelope around all the knobs above:

- `workerCount` and `outboundRPS` must fit inside the lease, because the worker still has to write the result before the deadline.
- `maxClaimBatchSize` must be large enough to keep the dispatcher busy, but not so large that one replica grabs too much work.
- `pollJitter` and `emptyPollMaxBackoff` keep claim traffic smooth instead of bursty.
- `dbRetryInitial` and `dbRetryMax` decide how the service behaves when PostgreSQL is slow or briefly unavailable.

The practical rule is simple: the tuning values are coupled. You tune them as a set, not one by one.

### Simple tuning example

Say one pod has:

- `WORKER_COUNT=20`
- `OUTBOUND_RPS=10`
- `MAX_CLAIM_BATCH_SIZE=20`
- `REQUEST_TIMEOUT=5s`
- `POLL_JITTER=200ms`
- `EMPTY_POLL_MAX_BACKOFF=2s`
- `DB_RETRY_INITIAL=200ms`
- `DB_RETRY_MAX=2s`

What that means in practice:

1. The dispatcher polls PostgreSQL every second, but the jitter makes each pod wake up at a slightly different moment.
2. When due rows exist, the dispatcher claims up to 20 of them in one database call.
3. The pod can run at most 20 checks at once, but it may only start 10 checks per second because of the outbound rate limit.
4. Each check has up to 5 seconds to finish, including the HTTP call and the write back to PostgreSQL.
5. If there is no work, the pod backs off for up to 2 seconds instead of hammering the database.
6. If PostgreSQL is slow or temporarily unavailable, the pod retries quickly at first and then backs off up to 2 seconds.

This is why the knobs have to be read together:

- if `WORKER_COUNT` is high but `OUTBOUND_RPS` is low, the pod has idle worker slots but starts requests slowly
- if `MAX_CLAIM_BATCH_SIZE` is too small, the dispatcher keeps making extra database calls
- if `REQUEST_TIMEOUT` is too close to the 15-second lease, the pod may finish the HTTP work but still lose time needed to write the result
- if `DB_RETRY_MAX` is too high, a short database problem can make the pod wait longer than necessary

## Runtime failure boundaries

The service is built to fail safely:

- database down → readiness fails and scheduling backs off until PostgreSQL is available again
- worker crashes after lease acquisition → the lease eventually expires and another pod can reclaim the row and retry the check
- stale completion → fenced completion rejects it, so an old worker cannot overwrite a newer result
- outbound pacing too aggressive → work slows down, but the service does not overrun the target or skip correctness

### Recovery behavior

- PostgreSQL outages pause readiness and claim processing until the database returns
- pod restarts do not lose work ownership because the lease remains visible in the database
- late workers do not overwrite newer results because the fenced completion is rejected
- throttling recovers by reclaiming rows later rather than by sending more traffic

The service prefers delayed checks over incorrect checks.
