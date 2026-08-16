# API reference

The service exposes two surfaces:

- public probes and metrics
- authenticated `/api/v1` endpoint management and history

## Authentication

Every `/api/v1` route requires a static bearer token.

- The token must be at least 32 UTF-8 characters.
- In Kubernetes, the token is expected in a Secret.
- This is an MVP choice. A production microservice call path would usually use JWT or OIDC.

The token is not used to talk to PostgreSQL. PostgreSQL authentication is separate and comes from `DATABASE_URL`.

## Public routes

- `GET /healthz` — process liveness
- `GET /readyz` — readiness and database probe
- `GET /metrics` — Prometheus exposition

## Endpoint lifecycle routes

- `POST /api/v1/endpoints`
  - registers a new endpoint
  - validates URL, interval, and expected status
  - returns `201` and the created endpoint
- `GET /api/v1/endpoints`
  - lists endpoints in descending creation order
  - accepts `limit=1..200`
  - does not require a cursor anymore
- `GET /api/v1/endpoints/{id}`
  - fetches one endpoint by UUID
- `POST /api/v1/endpoints/{id}/disable`
  - disables scheduling for the endpoint
  - preserves history and current state
- `POST /api/v1/endpoints/{id}/enable`
  - re-enables scheduling
  - schedules an immediate refresh
- `DELETE /api/v1/endpoints/{id}`
  - permanently deletes a disabled endpoint
  - cascades history and transitions

## History routes

- `GET /api/v1/endpoints/{id}/history`
  - returns check history in descending keyset order
  - uses `from` inclusive and `to` exclusive
  - accepts optional `cursor` and `limit`
- `GET /api/v1/endpoints/{id}/transitions`
  - returns state transitions in descending keyset order
  - uses the same `[from,to)` window and keyset style

## Why the cursor exists on history and transitions

The list endpoints are intentionally page-number based and return the newest endpoints first. History and transition streams are different: they are time-ordered audit trails. The cursor keeps pagination stable when rows share close timestamps and when new rows arrive while a client is paging.

That is why the API has:

- no cursor for `GET /api/v1/endpoints`
- a cursor for `history` and `transitions`

## Swagger usage

Use the local Swagger launcher:

```bash
bash scripts/serve-swagger-ui.sh
```

Then open:

`http://127.0.0.1:8088/docs/swagger-ui/index.html`

The UI reads the repo’s OpenAPI document from `api/openapi.yaml`. If a local API is already present on `127.0.0.1:8080`, Swagger uses that. Otherwise it starts a port-forward to the service.

## Example calls

Check the public probes:

```bash
curl -sS http://127.0.0.1:8080/healthz
curl -sS http://127.0.0.1:8080/readyz
curl -sS http://127.0.0.1:8080/metrics >/dev/null
```

Create an endpoint:

```bash
curl -sS -X POST http://127.0.0.1:8080/api/v1/endpoints \
  -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  -H 'Content-Type: application/json' \
  -d '{"name":"google.com","url":"https://google.com","interval_seconds":30,"expected_status_code":200}'
```

List endpoints:

```bash
curl -sS -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints?limit=50'
```

Read one endpoint:

```bash
curl -sS -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints/<endpoint-id>'
```

Disable an endpoint:

```bash
curl -sS -X POST -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints/<endpoint-id>/disable'
```

Enable an endpoint:

```bash
curl -sS -X POST -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints/<endpoint-id>/enable'
```

Delete a disabled endpoint:

```bash
curl -sS -X DELETE -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints/<endpoint-id>'
```

Read history:

```bash
curl -sS -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints/<endpoint-id>/history?from=2026-08-16T00:00:00Z&to=2026-08-17T00:00:00Z&limit=50'
```

Read transitions:

```bash
curl -sS -H 'Authorization: Bearer 0123456789abcdef0123456789abcdef' \
  'http://127.0.0.1:8080/api/v1/endpoints/<endpoint-id>/transitions?from=2026-08-16T00:00:00Z&to=2026-08-17T00:00:00Z&limit=50'
```
