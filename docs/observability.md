# Monitoring, alerting, and logging

## Metrics

The service exports low-cardinality Prometheus metrics only. These are the main families and what they mean:

| Metric | Type | Meaning |
|---|---|---|
| `healthcheck_checks_total` | Counter | Counts finished checks, split by outcome and error type. |
| `healthcheck_check_duration_seconds` | Histogram | Measures how long checks take. |
| `healthcheck_checks_in_flight` | Gauge | Counts checks that the worker pool has accepted but not finished yet. |
| `healthcheck_worker_capacity` | Gauge | Shows the configured maximum number of concurrent checks per pod. |
| `healthcheck_due_endpoints` | Gauge | Counts endpoints that are due to be checked right now. |
| `healthcheck_enabled_endpoints` | Gauge | Counts endpoints that are enabled right now. |
| `healthcheck_scheduler_lag_seconds` | Gauge | Shows how late the oldest due endpoint is. |
| `healthcheck_db_up` | Gauge | Shows whether the latest PostgreSQL probe succeeded (`1`) or failed (`0`). |
| `healthcheck_db_pool_*` | Counter and gauge mix | Shows PostgreSQL connection pool usage and waiting. |
| `healthcheck_lease_expired_total` | Counter | Counts expired leases that were later reclaimed. |
| `healthcheck_lease_lost_total` | Counter | Counts stale completions that were rejected because ownership was lost. |
| `healthcheck_result_persist_errors_total` | Counter | Counts result write failures. |
| `healthcheck_scheduler_claim_errors_total` | Counter | Counts claim failures while the dispatcher is picking work. |
| `healthcheck_outbound_throttled_total` | Counter | Counts checks that were held back by the outbound rate limiter. |

`healthcheck_enabled_endpoints` is refreshed by a periodic sampler, so it may lag a little behind an endpoint create or delete request.

## Grafana and Prometheus

The app chart publishes the scrape target and alert rule through `ServiceMonitor` and `PrometheusRule`. The observability addon runs Prometheus and Grafana separately. Prometheus scrapes the service and evaluates alerts, while Grafana displays the dashboard from `deploy/observability/grafana/health-check-service-dashboard.json`.

## Logging

Structured logs are sanitized:

Zap is the logger used by the service. The logging wrapper sits on top of Zap and removes sensitive values before they are written.

- bearer tokens are redacted
- raw `DATABASE_URL` is not logged
- response bodies are not logged
- raw endpoint URLs are not logged in completion logs

The logging boundary is designed so that operators can correlate events without exposing secrets.

## Alerts

Alerting is implemented in the Helm chart as a `PrometheusRule`, but it is disabled by default.

Current rules in the chart:

- `HealthCheckServiceDatabaseDown` when `healthcheck_db_up == 0`
- `HealthCheckServiceSchedulerLagWarning` when lag is above 10 seconds
- `HealthCheckServiceSchedulerLagCritical` when lag is above 30 seconds
- `HealthCheckServicePersistenceFailuresWarning` when result persistence starts failing
- `HealthCheckServicePersistenceFailuresCritical` when persistence failures keep happening
- `HealthCheckServiceDBPoolSaturation` when the DB pool stays above 80% used
- `HealthCheckServiceDBPoolWaits` when pool waits keep rising
- `HealthCheckServiceLeaseExpirations` when lease expirations keep increasing

The chart value that turns these rules on or off is:

- `observability.prometheusRule.enabled`
