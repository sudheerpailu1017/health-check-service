# Runbook: checks stopped

Use this runbook when checks appear to have stopped, slowed down, or gone stale.

## First checks

1. Confirm the pod is running and ready.
2. Confirm `/readyz` is healthy.
3. Confirm `healthcheck_db_up == 1`.
4. Confirm `healthcheck_due_endpoints` and `healthcheck_scheduler_lag_seconds` are moving the way the workload would predict.
5. Confirm `healthcheck_checks_in_flight` is below `healthcheck_worker_capacity` unless the region is intentionally saturated.

## Common causes

- PostgreSQL unreachable
- missing or wrong database Secret
- scheduler claim failures
- worker saturation
- outbound rate limiting
- lease expiry after pod restart or node loss
- PostgreSQL pool saturation or waits

## Safe remediation order

1. fix database reachability
2. fix Secret wiring
3. inspect claim errors, pool waits, and lag
4. check worker saturation and outbound throttling
5. only then consider scaling or restarting

## Commands

Always scope commands to the affected namespace.

```sh
NAMESPACE=${NAMESPACE:-health-check}
kubectl -n "$NAMESPACE" get pods
kubectl -n "$NAMESPACE" get svc
kubectl -n "$NAMESPACE" describe deploy/health-check-service
kubectl -n "$NAMESPACE" logs deployment/health-check-service --since=10m
curl -sf http://127.0.0.1:8080/readyz
curl -sf http://127.0.0.1:8080/metrics | grep '^healthcheck_'
```

## How to tell the failure mode

- If `/readyz` fails and `healthcheck_db_up == 0`, start with PostgreSQL reachability and Secret wiring.
- If `/readyz` is healthy but `healthcheck_scheduler_lag_seconds` rises and `healthcheck_due_endpoints` stays high, the scheduler is behind or saturated.
- If `healthcheck_checks_in_flight` stays near `healthcheck_worker_capacity`, the worker pool is saturated.
- If pool wait metrics rise, PostgreSQL is the bottleneck even if the pod is still running.
- If checks slow down but correctness stays intact, outbound throttling is probably the limiter.
