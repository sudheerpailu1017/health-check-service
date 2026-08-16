# Health Check Service

A regional HTTP health-check service backed by PostgreSQL. It stores endpoint configuration, schedules checks with leases, records history, and exposes metrics and alerts for operators.

Start here:

- [Installation](docs/installation.md)
- [API reference](docs/api-reference.md)
- [Testing](docs/testing.md)
- [Design](docs/design.md)
- [Scaling to 50,000 endpoints across 3 regions](docs/scaling-50k-3-regions.md)
- [Data retention](docs/retention.md)
- [Monitoring, alerting, and logging](docs/observability.md)
- [Runbook: checks stopped](docs/runbook-stops.md)
- [Architecture decisions and tradeoffs](docs/architecture-decisions.md)

If you want the implementation-level contract, start with [docs/design.md](docs/design.md) and [docs/api-reference.md](docs/api-reference.md).