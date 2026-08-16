#!/usr/bin/env bash
set -euo pipefail

namespace="${NAMESPACE:-health-check}"
release="${RELEASE_NAME:-health-check-service}"
image_ref="${HCS_IMAGE:-health-check-service:test}"
chart_dir="deploy/helm/health-check-service"
token_secret="health-check-service-auth"
local_port="${LOCAL_PORT:-18080}"
keep_namespace="${KEEP_NAMESPACE:-0}"

cleanup() {
  if [[ -n "${port_forward_pid:-}" ]]; then
    kill "${port_forward_pid}" >/dev/null 2>&1 || true
    wait "${port_forward_pid}" 2>/dev/null || true
  fi
  if [[ "${keep_namespace}" != "1" ]]; then
    kubectl delete namespace "${namespace}" --ignore-not-found >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

require() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing required command: $1" >&2
    exit 1
  }
}

require kubectl
require helm
require minikube
require openssl
require python3

kubectl delete namespace "${namespace}" --ignore-not-found >/dev/null 2>&1 || true
deadline=$((SECONDS + 180))
until ! kubectl get namespace "${namespace}" >/dev/null 2>&1; do
  test "$SECONDS" -lt "$deadline"
  sleep 2
done

api_request() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local response_file
  response_file="$(mktemp)"
  if [[ -n "${body}" ]]; then
    http_code="$(curl -sS -o "${response_file}" -w '%{http_code}' \
      -X "${method}" \
      -H "Authorization: Bearer ${token}" \
      -H 'Content-Type: application/json' \
      -d "${body}" \
      "http://127.0.0.1:${local_port}${path}")"
  else
    http_code="$(curl -sS -o "${response_file}" -w '%{http_code}' \
      -X "${method}" \
      -H "Authorization: Bearer ${token}" \
      "http://127.0.0.1:${local_port}${path}")"
  fi
  if [[ "${http_code}" -lt 200 || "${http_code}" -ge 300 ]]; then
    echo "request ${method} ${path} failed with HTTP ${http_code}" >&2
    cat "${response_file}" >&2
    rm -f "${response_file}"
    return 1
  fi
  cat "${response_file}"
  rm -f "${response_file}"
}

minikube image load "${image_ref}"

kubectl create namespace "${namespace}" >/dev/null 2>&1 || true
token="$(openssl rand -hex 32)"
kubectl -n "${namespace}" create secret generic "${token_secret}" \
  --from-literal=api-bearer-token="${token}" \
  --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install "${release}" "${chart_dir}" \
  --namespace "${namespace}" \
  --set application.enabled=false \
  --set postgresql.enabled=true

kubectl -n "${namespace}" rollout status statefulset/"${release}"-postgresql --timeout=180s

for sql_file in migrations/[0-9][0-9][0-9]_*.sql; do
  kubectl -n "${namespace}" exec -i statefulset/"${release}"-postgresql -- \
    psql -v ON_ERROR_STOP=1 -U healthcheck -d healthcheck < "${sql_file}"
done

helm upgrade "${release}" "${chart_dir}" \
  --namespace "${namespace}" \
  --reuse-values \
  --set application.enabled=true \
  --set auth.existingSecret="${token_secret}" \
  --set checker.workerCount=2 \
  --set checker.maxClaimBatchSize=2 \
  --set application.image.repository="${image_ref%:*}" \
  --set application.image.tag="${image_ref##*:}" \
  --set application.image.pullPolicy=IfNotPresent

kubectl -n "${namespace}" rollout status deployment/"${release}" --timeout=180s

kubectl apply -n "${namespace}" -f - <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: multipod-target
spec:
  replicas: 1
  selector:
    matchLabels:
      app: multipod-target
  template:
    metadata:
      labels:
        app: multipod-target
    spec:
      containers:
        - name: http-echo
          image: hashicorp/http-echo:1.0.0
          args:
            - -text=ok
            - -listen=:8080
          ports:
            - containerPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: multipod-target
spec:
  selector:
    app: multipod-target
  ports:
    - port: 80
      targetPort: 8080
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: multipod-target-slow
spec:
  replicas: 1
  selector:
    matchLabels:
      app: multipod-target-slow
  template:
    metadata:
      labels:
        app: multipod-target-slow
    spec:
      containers:
        - name: slow-http
          image: python:3.12-alpine
          command: ["/bin/sh", "-c"]
          args:
            - |
              cat >/tmp/server.py <<'PY'
              import time
              from http.server import BaseHTTPRequestHandler, HTTPServer
              class Handler(BaseHTTPRequestHandler):
                  def do_GET(self):
                      time.sleep(10)
                      self.send_response(200)
                      self.end_headers()
                      self.wfile.write(b"ok")
                  def log_message(self, format, *args):
                      pass
              HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
              PY
              python /tmp/server.py
          ports:
            - containerPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: multipod-target-slow
spec:
  selector:
    app: multipod-target-slow
  ports:
    - port: 80
      targetPort: 8080
YAML

kubectl -n "${namespace}" rollout status deployment/multipod-target --timeout=180s
kubectl -n "${namespace}" rollout status deployment/multipod-target-slow --timeout=180s

kubectl -n "${namespace}" port-forward service/"${release}" "${local_port}:80" >/tmp/${release}-port-forward.log 2>&1 &
port_forward_pid=$!

deadline=$((SECONDS + 60))
until curl -sf http://127.0.0.1:${local_port}/readyz >/dev/null 2>&1; do
  test "$SECONDS" -lt "$deadline"
  sleep 2
done

kubectl -n "${namespace}" scale deployment "${release}" --replicas=3
kubectl -n "${namespace}" rollout status deployment/"${release}" --timeout=180s

for i in $(seq 1 60); do
  api_request POST /api/v1/endpoints \
    "{\"url\":\"http://multipod-target/?probe=${i}\",\"interval_seconds\":5,\"expected_status_code\":200,\"name\":\"example-${i}\"}" >/dev/null
done

deadline=$((SECONDS + 120))
participants=0
until [ "${participants}" -ge 2 ]; do
  duplicate_rows="$(
    kubectl -n "${namespace}" exec statefulset/"${release}"-postgresql -- \
      psql -U healthcheck -d healthcheck -Atqc "
        SELECT count(*)
        FROM (
          SELECT endpoint_id, scheduled_for, count(*)
          FROM check_results
          GROUP BY endpoint_id, scheduled_for
          HAVING count(*) > 1
        ) duplicates;
      "
  )"
  test "${duplicate_rows}" = "0"

  participants="$({
    for pod in $(kubectl -n "${namespace}" get pods -l app.kubernetes.io/name=health-check-service -o name); do
      if kubectl -n "${namespace}" logs "${pod}" --since=5m | grep -q '"msg":"check_completed"'; then
        echo "${pod}"
      fi
    done
  } | sort -u | wc -l | tr -d ' ')"

  if [ "${participants}" -ge 2 ]; then
    break
  fi

  test "$SECONDS" -lt "$deadline"
  sleep 5
done

metrics="$(curl -sf http://127.0.0.1:${local_port}/metrics)"
python3 - "${metrics}" <<'PY'
import re, sys
metrics = sys.argv[1]
match = re.findall(r'^healthcheck_scheduler_lag_seconds(?:\{.*\})?\s+([0-9.]+)$', metrics, re.M)
if not match:
    raise SystemExit("scheduler lag metric missing")
if max(float(v) for v in match) >= 10:
    raise SystemExit("scheduler lag metric is >= 10")
PY

before_scale_time="$(date -u +%s)"
kubectl -n "${namespace}" scale deployment "${release}" --replicas=1
kubectl -n "${namespace}" rollout status deployment/"${release}" --timeout=180s

for i in $(seq 1 2); do
  api_request POST /api/v1/endpoints \
    "{\"url\":\"http://multipod-target-slow/?crash_probe=${i}\",\"interval_seconds\":30,\"expected_status_code\":200,\"name\":\"crash-example-${i}\"}" >/dev/null
done

deadline=$((SECONDS + 60))
zero_grace_pod=""
until [ -n "${zero_grace_pod}" ]; do
  test "$SECONDS" -lt "$deadline"
  zero_grace_pod="$(
    kubectl -n "${namespace}" exec statefulset/"${release}"-postgresql -- \
      psql -U healthcheck -d healthcheck -Atqc "
        SELECT lease_owner
        FROM endpoints
        WHERE url LIKE 'http://multipod-target-slow/%'
          AND lease_owner IS NOT NULL
        ORDER BY lease_until DESC
        LIMIT 1;
      "
  )"
  if [ -n "${zero_grace_pod}" ]; then
    break
  fi
  sleep 2
done

kubectl -n "${namespace}" delete pod "${zero_grace_pod}" --grace-period=0 --force --wait=false
kubectl -n "${namespace}" wait --for=condition=ready pod -l app.kubernetes.io/name=health-check-service --timeout=180s

kill "${port_forward_pid}" >/dev/null 2>&1 || true
wait "${port_forward_pid}" 2>/dev/null || true
kubectl -n "${namespace}" port-forward service/"${release}" "${local_port}:80" >/tmp/${release}-port-forward.log 2>&1 &
port_forward_pid=$!
deadline=$((SECONDS + 60))
until curl -sf http://127.0.0.1:${local_port}/readyz >/dev/null 2>&1; do
  test "$SECONDS" -lt "$deadline"
  sleep 2
done

sleep 20

lease_expired_metric="$(curl -sf http://127.0.0.1:${local_port}/metrics | awk '/^healthcheck_lease_expired_total / {print $2}')"
python3 - "${lease_expired_metric:-0}" <<'PY'
import sys
value = float(sys.argv[1] or "0")
if value < 1:
    raise SystemExit("lease expired metric did not increase")
PY

post_crash_duplicates="$(
  kubectl -n "${namespace}" exec statefulset/"${release}"-postgresql -- \
    psql -U healthcheck -d healthcheck -Atqc "
      SELECT count(*)
      FROM (
        SELECT endpoint_id, scheduled_for, count(*)
        FROM check_results
        GROUP BY endpoint_id, scheduled_for
        HAVING count(*) > 1
      ) duplicates;
    "
)"
test "${post_crash_duplicates}" = "0"

echo "minikube multipod validation passed for image ${image_ref}"
