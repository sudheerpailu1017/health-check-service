# Architecture decisions and tradeoffs

## Datastore choice

PostgreSQL is the source of truth for:

- endpoint configuration
- check results
- state transitions
- lease ownership
- scheduler claim state

That choice keeps scheduling, fencing, and history in one transactional boundary.

The tradeoff is intentional:

- one database gives us atomic claim, lease, completion, and history updates
- a queue would split those concerns and require extra fencing logic
- cross-region failover is not automatic because the regions are independent stacks with their own databases

## Why not startup migrations

The service validates schema shape at startup but does not mutate schema. That keeps runtime behavior deterministic and pushes DDL to an explicit operator step.

## Why the API uses a static bearer token

It is the smallest secure boundary for the MVP. The token is easy to inject through Kubernetes Secrets and easy to verify in curl or Swagger. A production microservice integration would normally move to JWT or OIDC.

## Why separate observability infrastructure

Prometheus and Grafana are installed independently from the app so an operator can reuse an existing observability stack or run the addon separately.

## Tradeoffs

- Pros:
  - simple transactional consistency
  - no external queue required
  - clear lease fencing
  - easy local reproduction
- Cons:
  - PostgreSQL is a hard dependency
  - horizontal scale is bounded by database throughput
  - scheduler correctness depends on lease discipline
  - multi-region operation requires deliberate endpoint placement
  - there is no automatic cross-region takeover
