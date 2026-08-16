#!/usr/bin/env bash
set -euo pipefail

namespace="${NAMESPACE:-health-check}"
release="${RELEASE_NAME:-health-check-service}"
image_ref="${HCS_IMAGE:-health-check-service:test}"
chart_dir="deploy/helm/health-check-service"
token_secret="health-check-service-auth"
load_deployment="hpa-load"
local_port="${LOCAL_PORT:-18081}"
keep_namespace="${KEEP_NAMESPACE:-0}"

cleanup() {
  if [[ -n "${port_forward_pid:-}" ]]; then
    kill "${port_forward_pid}" >/dev/null 2>&1 || true
    wait "${port_forward_pid}" 2>/dev/null || true
  fi
  kubectl -n "${namespace}" delete deployment "${load_deployment}" --ignore-not-found >/dev/null 2>&1 || true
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

minikube addons enable metrics-server >/dev/null
deadline=$((SECONDS + 180))
until kubectl top nodes >/dev/null 2>&1; do
  test "$SECONDS" -lt "$deadline"
  sleep 5
done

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
  --set autoscaling.enabled=true \
  --set autoscaling.minReplicas=1 \
  --set autoscaling.maxReplicas=3 \
  --set autoscaling.targetCPUUtilizationPercentage=70 \
  --set autoscaling.behavior.scaleDown.stabilizationWindowSeconds=30 \
  --set resources.requests.cpu=10m \
  --set resources.limits.cpu=250m \
  --set application.image.repository="${image_ref%:*}" \
  --set application.image.tag="${image_ref##*:}" \
  --set application.image.pullPolicy=IfNotPresent

kubectl -n "${namespace}" rollout status deployment/"${release}" --timeout=180s

kubectl apply -n "${namespace}" -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ${load_deployment}
spec:
  replicas: 6
  selector:
    matchLabels:
      app: ${load_deployment}
  template:
    metadata:
      labels:
        app: ${load_deployment}
    spec:
      containers:
        - name: load
          image: busybox:1.37
          env:
            - name: TOKEN
              valueFrom:
                secretKeyRef:
                  name: ${token_secret}
                  key: api-bearer-token
          command: ["/bin/sh", "-c"]
          args:
            - |
              while true; do
                wget -qO /dev/null --header="Authorization: Bearer \$TOKEN" "http://${release}/api/v1/endpoints?limit=200"
              done
YAML

deadline=$((SECONDS + 240))
until current_cpu="$(kubectl -n "${namespace}" get hpa "${release}" -o jsonpath='{.status.currentMetrics[0].resource.current.averageUtilization}' 2>/dev/null)" && \
      test -n "${current_cpu:-}"; do
  test "$SECONDS" -lt "$deadline"
  sleep 5
done

deadline=$((SECONDS + 240))
until replicas="$(kubectl -n "${namespace}" get hpa "${release}" -o jsonpath='{.status.currentReplicas}')" && \
      test "${replicas:-0}" -ge 2; do
  test "$SECONDS" -lt "$deadline"
  sleep 5
done

kubectl -n "${namespace}" scale deployment "${load_deployment}" --replicas=0
deadline=$((SECONDS + 240))
until replicas="$(kubectl -n "${namespace}" get hpa "${release}" -o jsonpath='{.status.currentReplicas}')" && \
      test "${replicas:-0}" -eq 1; do
  test "$SECONDS" -lt "$deadline"
  sleep 5
done

kubectl -n "${namespace}" wait --for=condition=ready pod -l app.kubernetes.io/name=health-check-service --timeout=180s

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

echo "minikube HPA validation passed for image ${image_ref}"
