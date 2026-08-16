# Testing

This repository has three layers of test coverage.

## Unit and package tests

These cover pure Go behavior, request handling, scheduling logic, observability wiring, and repository helpers.

Run:

```bash
make test
make test-race
```

## Local end-to-end tests

`make test-e2e` runs the service against a real PostgreSQL instance and a small local HTTP dependency server. It does not mock the application boundary. The database must already be reachable through `TEST_DATABASE_URL` before the suite starts; the harness applies and drops schema state, but it does not bootstrap PostgreSQL itself.

The e2e suite verifies these cases:

| Case | What it checks |
|---|---|
| Endpoint lifecycle | Create, disable, enable, and delete behavior for real endpoints |
| Readiness during PostgreSQL pause/recovery | `/readyz` fails while PostgreSQL is unavailable and recovers when it comes back |
| Timeout classification | Slow target responses are reported as timeouts, not generic failures |
| Wrong expected status | A response that returns the wrong HTTP status is classified correctly |
| DNS failure handling | Unresolvable or invalid target names are reported as DNS-like failures |
| History APIs | Check history is stored and returned in the expected order |
| Transition APIs | State changes are recorded and returned in the expected order |

Typical run:

```bash
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:55432/healthcheck?sslmode=disable' \
GOCACHE=/private/tmp/hcs-gocache \
make test-e2e
```

The test harness applies the schema scripts, starts the service, and drives the API from the outside. The small HTTP server is there only to simulate target behavior such as success, timeout, wrong status, and DNS-like failure in a controlled way.

## Integration tests

`go test -tags=integration ./test/integration/...` exercises the repository against a real PostgreSQL database and the repository fakes used in the integration layer. These tests are slower than unit tests and are meant to verify the SQL-level behavior, not just the Go interfaces.

## Minikube validation

These are the Kubernetes-level validation scripts:

- `bash test/e2e/minikube-multipod.sh`
- `bash test/e2e/minikube-hpa.sh`

They load a local image into Minikube, install the umbrella chart, apply the schema prerequisites, enable the app, and validate multi-replica behavior plus HPA behavior.

## Helm rendering and runbook checks

Additional static checks:

- `bash test/e2e/helm_test.sh`
- `sh docs/runbooks/checks-stopped_test.sh`

These verify chart wiring and runbook correctness without starting the full application.
