# Data retention

Retention is not part of the main service process. It is a separate Helm CronJob.

## What it deletes

The retention job has two sequential actions:

1. age-based cleanup of old `check_results` and `state_transitions`
2. full history wipe for endpoints that have been disabled long enough

It never deletes endpoint rows. Permanent endpoint removal still happens through `DELETE /api/v1/endpoints/{id}` on a disabled endpoint.

## Required prerequisite

Before enabling retention, apply `migrations/002_retention_indexes.sql`. The indexes are there to keep the batched deletes from becoming full-table scans.

## Helm knobs

| Knob | Meaning |
|---|---|
| `retention.enabled` | Turns the retention CronJob on or off. |
| `retention.schedule` | Cron expression that decides when the job runs, such as `0 3 * * *` for 03:00 UTC. |
| `retention.historyDays` | Age window for individual `check_results` and `state_transitions` rows. Rows older than this are removed by Job 1. |
| `retention.disabledHistoryDays` | Disabled-age window for endpoints. If an endpoint has been disabled longer than this, Job 2 deletes all of its history. |
| `retention.batchSize` | Maximum rows deleted per batch so cleanup stays bounded. |

The time comparison uses the database clock at runtime. In other words, the job compares each row against PostgreSQL `now()` when the CronJob runs.

## Cron flow

```mermaid
flowchart TD
  A["Cron schedule"] --> B["Retention Job pod"]
  B --> C["Age-based deletes"]
  B --> D["Disabled-endpoint history wipe"]
  C --> E["Batch until empty"]
  D --> E
  E --> F["Summary logged"]
```

## Safe operational model

- Suspend the CronJob to pause future runs.
- Re-enable it once the database issue is fixed.
- Use the runbook if the job times out or finds schema drift.
