# Scaling to 50,000 endpoints across 3 regions

Before reading this document, also read [design.md](design.md) for the service architecture and [retention.md](retention.md) for the cleanup job details.

This document answers the assignment question directly: how to run the service at 50,000 endpoints with 30-second intervals across 3 regions.

The practical deployment assumption is 20,000 endpoints per region. That gives about 60,000 total regional capacity, which covers the 50,000 target and leaves room for uneven regional splits and rollout overlap. It does not imply automatic cross-region failover.

## Compute and scheduling

Each region runs its own copy of the service:

- one API
- one dispatcher
- one worker pool
- one PostgreSQL database

There is no shared cross-region scheduler. Each region owns a disjoint set of endpoints.

### Work rate

At 50,000 endpoints and a 30-second interval, the whole service must start:

```text
50,000 / 30 = 1,666.67 checks per second
```

If each region is provisioned for 20,000 endpoints, then one region must be able to start:

```text
20,000 / 30 = 666.67 checks per second
```

Across 3 regions, that is:

```text
666.67 × 3 = 2,000 checks per second of regional capacity
```

That is more than the 50,000-endpoint target requires, so the system has headroom for uneven splits and rollout overlap. It does not imply automatic cross-region failover.

### How the load is actually carried

The service does not expect one pod to carry 50,000 endpoints. It carries the load in two steps:

1. each region owns about 20,000 endpoints
2. each region spreads that work across many pods

If one region is at its planned size:

- it must sustain `666.67` checks per second
- if it runs 10 application pods, each pod is responsible for about `66.67` checks per second
- if it runs 20 application pods, each pod is responsible for about `33.33` checks per second

Endpoints are registered against the regional API that should own them. This service does not do automatic geo-routing or move endpoints between regions on its own.

The scheduler caps keep those pods bounded:

| Setting | What it bounds |
|---|---|
| `WORKER_COUNT` | Maximum checks a pod can execute at the same time |
| `OUTBOUND_RPS` | Maximum new outbound checks a pod can start per second |
| `MAX_CLAIM_BATCH_SIZE` | Maximum due rows the dispatcher claims in one poll |
| `REQUEST_TIMEOUT` | Maximum time a single check can use before lease expiry becomes risky |
| `POLL_JITTER` | How much the pods are spread out in time before polling |
| `EMPTY_POLL_MAX_BACKOFF` | How slowly a quiet dispatcher backs off |
| `DB_RETRY_INITIAL` / `DB_RETRY_MAX` | How aggressively the service retries PostgreSQL work |

The lease duration is fixed at 15 seconds, so every check must still finish, and write back, inside that window. Row locks keep claim conflicts safe. Leases keep late completions from overwriting newer state.

### Why the knobs are set this way

- `WORKER_COUNT=20` gives one pod enough parallelism to stay busy without becoming a bottleneck
- `OUTBOUND_RPS=10` is a safe example of a per-pod pacing limit for a modest rollout or a loaded test, not the full 20k-per-region production posture
- `MAX_CLAIM_BATCH_SIZE=20` keeps each database claim small enough to avoid over-grabbing work
- `REQUEST_TIMEOUT=5s` leaves room for the HTTP call, response handling, and DB write before the 15-second lease expires
- `POLL_JITTER=200ms` prevents every pod from waking up and polling PostgreSQL at the same instant
- `EMPTY_POLL_MAX_BACKOFF=2s` avoids wasting CPU when a region is quiet
- `DB_RETRY_INITIAL=200ms` and `DB_RETRY_MAX=2s` keep short PostgreSQL interruptions from turning into long stalls

That combination lets the region scale out horizontally while keeping PostgreSQL as the correctness gate instead of letting one pod flood the database.

For the 50,000-endpoint target, the limiter is not the bottleneck. In that posture, `OUTBOUND_RPS` is either left at `0` in the chart so the built-in limiter is disabled, or it is raised to a value that matches measured per-pod capacity. The real capacity limit becomes the smaller of:

- how many checks the pod can keep in flight
- how fast the pod is allowed to start new checks

So the doc now uses `OUTBOUND_RPS=10` only as an example of a sane capped rollout, not as the final 50k operating number.

### How to read the capacity equation

The clean way to think about scale is:

```text
required pods ≈ regional_checks_per_second / effective_starts_per_pod_per_second
```

The effective per-pod start rate is bounded by whichever is smaller:

- worker capacity, which is roughly `WORKER_COUNT / average_check_duration`
- outbound pacing, which is `OUTBOUND_RPS` when that limiter is enabled

That is why the doc talks about both concurrency and outbound rate. One controls how many checks are in flight. The other controls how quickly new checks are started. Both matter when the region gets busy.

### Database pressure, locks, and leases

The database is part of the control plane, not just storage. Every check cycle uses PostgreSQL for:

- claiming due rows with row locks
- writing lease ownership when a pod accepts work
- writing the final result when the worker finishes
- refreshing scheduler and retention state

That creates pressure in three places:

1. claim contention when many pods want the same due rows
2. write pressure when many workers finish around the same time
3. background pressure from retention and maintenance work

When PostgreSQL is slow or under stress, the service should degrade safely:

- row locks still prevent duplicate claims
- leases still prevent stale completions from overwriting newer state
- polling backoff slows new claim traffic instead of flooding the database
- bounded claim batches stop one dispatcher from taking too much work
- readiness fails when the database cannot be probed, so traffic does not pile onto a bad dependency

Application scaling helps because it spreads work across more pods, so each pod claims fewer rows and writes fewer completions. That reduces per-pod contention, but it does not remove database pressure by itself. PostgreSQL still has to serialize the claims and accept the writes, so the knobs exist to keep that pressure bounded.

## Data storage and retention

Each region keeps its own PostgreSQL database. That database stores:

- endpoint configuration
- check results
- state transitions
- lease state used by the scheduler

Retention is handled by a separate CronJob. It does two jobs:

1. delete old `check_results` and `state_transitions` rows by age
2. delete all history for endpoints that have been disabled long enough

The tables grow at different speeds:

- `endpoints` stays relatively small
- `check_results` grows fastest
- `state_transitions` grows slower but still needs pruning

Retention keeps the history tables from dominating storage, vacuum work, and query latency.

A rough database picture for the 50k target looks like this:

- `endpoints` stores one configuration row per endpoint, so about `50,000` rows total across the system
- `check_results` grows the fastest because every endpoint produces one new result every 30 seconds
- `state_transitions` grows more slowly, because it only changes when the state changes

The raw result volume is:

- `50,000 / 30 ≈ 1,666.67` new check result rows per second system-wide
- `1,666.67 * 86,400 ≈ 144 million` check result rows per day system-wide
- `20,000 / 30 ≈ 666.67` new check result rows per second per region at the planned 20k regional size
- `666.67 * 86,400 ≈ 57.6 million` check result rows per day per region at the planned 20k regional size

That is why the retention job matters: without age-based pruning, the history tables would grow too quickly for practical storage, vacuum, and query behavior.

## Production posture versus repository defaults

The repository defaults are intentionally conservative for local and evaluation use:

- HPA is off by default
- `OUTBOUND_RPS` is `0` by default in the chart, so the built-in rate limiter is disabled unless you turn it on
- the bundled PostgreSQL in the chart is a single instance, not the 50k regional database shape

For the 50k deployment, you would:

- turn on the regional application replicas you need
- size the external or managed PostgreSQL per region
- enable outbound pacing only if you want the built-in limiter to enforce it
- validate the real deployment with lag, backlog, pool-wait, and claim-error metrics instead of assuming CPU is the whole story

## Failure modes and recovery

The system is designed to recover without losing correctness:

- if PostgreSQL is down, readiness fails and the dispatcher backs off
- if a pod dies after claiming work, the lease expires and another pod can reclaim the row
- if a worker finishes too late, fenced completion rejects the stale write
- if outbound throttling is too aggressive, the backlog grows but the service does not overload the target

The operator should respond to the cause, not just the symptom:

- fix PostgreSQL first
- then inspect lag and claim errors
- then check worker saturation
- then review outbound rate limiting

## Deployment topology

```mermaid
flowchart LR
  U["Endpoint registrations"] --> R1["Region 1 API + Scheduler + Workers + PostgreSQL"]
  U --> R2["Region 2 API + Scheduler + Workers + PostgreSQL"]
  U --> R3["Region 3 API + Scheduler + Workers + PostgreSQL"]

  R1 --> O1["Region 1 observability"]
  R2 --> O2["Region 2 observability"]
  R3 --> O3["Region 3 observability"]
```

Operationally:

- each region owns a disjoint subset of endpoints
- each region computes due work independently
- one region failing does not break the others
- there is no shared write path across regions

This keeps the design simple and avoids cross-region claim conflicts.

Important non-goals:

- no automatic cross-region failover
- no shared global queue
- no cross-region history store
- no lease renewal protocol
- no multi-master PostgreSQL

### Placement inside a region

Inside each region, the app pods should spread across different failure domains when the cluster has them.

| Cluster shape | Placement rule | Why it matters |
|---|---|---|
| Single-AZ cluster | use a PodDisruptionBudget and avoid packing every replica onto one node | A node drain or restart should not remove all capacity at once |
| Multi-AZ cluster | use pod anti-affinity and topology spread across `topology.kubernetes.io/zone` | A zone outage should leave at least one replica in the region |

Practical rules:

- use pod anti-affinity so replicas do not all land on the same node
- use topology spread across `topology.kubernetes.io/zone` so the pods spread across AZs when the cluster has them
- use a PodDisruptionBudget so voluntary disruptions do not remove too many pods at once

The goal is to keep one node loss in a single-AZ cluster, or one zone loss in a multi-AZ cluster, from taking down every replica in that region.

For PostgreSQL, use a managed Multi-AZ deployment in the region. The application pods can fail over and keep running when one zone disappears, but the database must also survive that zone loss.
