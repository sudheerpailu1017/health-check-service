# Installation

This service ships as one application chart plus an optional bundled PostgreSQL subchart. The intended production shape is still the same chart, but with PostgreSQL externalized through a Secret and the app enabled only after schema prerequisites are applied.

## What must exist before startup

The application never runs migrations on startup. PostgreSQL must already be reachable, and the numbered SQL files must already be applied in ascending order:

1. `migrations/001_initial_schema.sql`
2. `migrations/002_retention_indexes.sql` when retention is enabled
3. any future `migrations/NNN_*.sql` files, exactly once each

That rule is true for local development, Minikube, and production.

## Minikube install

If you want the full Kubernetes path, start here. The Helm chart is an umbrella chart with optional bundled PostgreSQL.

Bundled PostgreSQL staged install:

```bash
kubectl create namespace health-check
kubectl -n health-check create secret generic health-check-service-auth \
  --from-literal=api-bearer-token='0123456789abcdef0123456789abcdef'

helm dependency build deploy/helm/health-check-service

helm upgrade --install health-check-service deploy/helm/health-check-service \
  --namespace health-check \
  --create-namespace \
  --set application.enabled=false \
  --set postgresql.enabled=true
```

After PostgreSQL is ready, apply the numbered SQL files:

```bash
kubectl -n health-check rollout status statefulset/health-check-service-postgresql --timeout=180s

for sql_file in migrations/[0-9][0-9][0-9]_*.sql; do
  kubectl -n health-check exec -i statefulset/health-check-service-postgresql -- \
    psql -v ON_ERROR_STOP=1 -U healthcheck -d healthcheck < "$sql_file"
done
```

Then enable the application in the same release:

```bash
helm upgrade health-check-service deploy/helm/health-check-service \
  --namespace health-check \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth
```

## Local database setup

Use this only when PostgreSQL is already reachable on your machine, either because you started a local PostgreSQL instance or because you port-forwarded the Minikube PostgreSQL pod to `127.0.0.1`. If you already ran the Minikube install above, the bundled PostgreSQL prerequisite is already satisfied; this section is mainly for external databases or a separate local PostgreSQL instance.

The bundled Minikube chart uses the `healthcheck` database and user. The examples below use `postgres:postgres` only for a local or external PostgreSQL instance that you control.

Apply the base schema:

```bash
DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/healthcheck?sslmode=disable' \
make db-setup
```

Apply a later migration when it exists:

```bash
DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/healthcheck?sslmode=disable' \
SQL_FILE=migrations/002_retention_indexes.sql \
make db-apply-script
```

The first command can fail with “type already exists” if you rerun it against the same database. That is expected: the schema scripts are one-time prerequisites, not idempotent app startup hooks.

## Swagger UI

Swagger UI is launched separately from the service:

```bash
bash scripts/serve-swagger-ui.sh
```

The launcher auto-detects whether the API is already answering on `127.0.0.1:8080`. If not, it starts a local port-forward and serves Swagger UI at:

`http://127.0.0.1:8088/docs/swagger-ui/index.html`

## Local run

Set the database URL and bearer token, then start the process:

```bash
export DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/healthcheck?sslmode=disable'
export API_BEARER_TOKEN='0123456789abcdef0123456789abcdef'
go run ./cmd/health-check-service
```

The process listens on `:8080` by default. Public probes are:

- `GET /healthz`
- `GET /readyz`
- `GET /metrics`
