#!/usr/bin/env bash
set -euo pipefail

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

expect_helm_template_failure() {
  local description=$1
  shift
  if helm template health-check-service deploy/helm/health-check-service "$@" >/dev/null 2>&1; then
    echo "expected failure: ${description}" >&2
    exit 1
  fi
}

pod_template_config_checksum() {
  local release=$1
  shift
  helm template "$release" deploy/helm/health-check-service "$@" \
    --show-only templates/deployment.yaml \
    | awk '$1 == "checksum/config:" { gsub(/"/, "", $2); print $2; exit }'
}

assert_configmap_env() {
  local file=$1
  local key=$2
  local want=$3
  local got
  got="$(awk -v key="${key}:" '$1 == key { gsub(/"/, "", $2); print $2; exit }' "$file")"
  if [[ "$got" != "$want" ]]; then
    echo "ConfigMap ${key}=${got}, want ${want}" >&2
    exit 1
  fi
}

assert_deployment_configmap_outbound_rps_wiring() {
  local release=$1
  local expected_outbound_rps=$2
  shift 2
  local deployment_file="$tmp_dir/${release}-deployment.yaml"
  local configmap_file="$tmp_dir/${release}-configmap.yaml"

  helm template "$release" deploy/helm/health-check-service "$@" \
    --show-only templates/deployment.yaml > "$deployment_file"
  helm template "$release" deploy/helm/health-check-service "$@" \
    --show-only templates/configmap.yaml > "$configmap_file"

  local config_map_ref configmap_name outbound_rps config_checksum
  config_map_ref="$(awk '
    /configMapRef:/ { in_ref=1; next }
    in_ref && $1 == "name:" { gsub(/"/, "", $2); print $2; exit }
  ' "$deployment_file")"
  configmap_name="$(awk '$1 == "name:" { gsub(/"/, "", $2); print $2; exit }' "$configmap_file")"
  outbound_rps="$(awk '$1 == "OUTBOUND_RPS:" { gsub(/"/, "", $2); print $2; exit }' "$configmap_file")"
  config_checksum="$(awk '$1 == "checksum/config:" { gsub(/"/, "", $2); print $2; exit }' "$deployment_file")"

  if [[ -z "$config_map_ref" || -z "$configmap_name" || -z "$outbound_rps" ]]; then
    echo "failed to extract deployment/configmap wiring for release ${release}" >&2
    exit 1
  fi
  if [[ ! "$config_checksum" =~ ^[0-9a-f]{64}$ ]]; then
    echo "deployment pod template checksum/config=${config_checksum} is not a sha256 digest for release ${release}" >&2
    exit 1
  fi
  if [[ "$config_map_ref" != "$configmap_name" ]]; then
    echo "deployment configMapRef=${config_map_ref} does not match ConfigMap name=${configmap_name}" >&2
    exit 1
  fi
  if [[ "$outbound_rps" != "$expected_outbound_rps" ]]; then
    echo "ConfigMap OUTBOUND_RPS=${outbound_rps}, want ${expected_outbound_rps}" >&2
    exit 1
  fi
}

rendered_default="$tmp_dir/health-check-rendered.yaml"
rendered_app="$tmp_dir/health-check-app.yaml"
rendered_hpa="$tmp_dir/health-check-optional-hpa.yaml"
rendered_external="$tmp_dir/health-check-external-db.yaml"

helm template health-check-service deploy/helm/health-check-service > "$rendered_default"
! grep -q 'kind: Deployment' "$rendered_default"
grep -q 'kind: StatefulSet' "$rendered_default"
grep -q 'name: health-check-service-postgresql' "$rendered_default"

helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  > "$rendered_app"
grep -q 'kind: Deployment' "$rendered_app"
grep -q 'replicas: 1' "$rendered_app"
! grep -q 'kind: HorizontalPodAutoscaler' "$rendered_app"
grep -q 'runAsNonRoot: true' "$rendered_app"
grep -q 'terminationGracePeriodSeconds: 15' "$rendered_app"
grep -q 'SHUTDOWN_TIMEOUT' "$rendered_app"
grep -q '10s' "$rendered_app"
grep -q 'OUTBOUND_RPS' "$rendered_app"
grep -q 'OUTBOUND_RPS: "0"' "$rendered_app"

assert_deployment_configmap_outbound_rps_wiring health-check-service 0 \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth

assert_deployment_configmap_outbound_rps_wiring prod-east 0 \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set fullnameOverride=custom-hcs-prod-east

rendered_outbound_rps="$tmp_dir/health-check-outbound-rps.yaml"
helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.outboundRPS=10 \
  > "$rendered_outbound_rps"
grep -q 'OUTBOUND_RPS: "10"' "$rendered_outbound_rps"

assert_deployment_configmap_outbound_rps_wiring health-check-service 10 \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.outboundRPS=10

helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.outboundRPS=10 \
  --show-only templates/configmap.yaml \
  | grep -q 'OUTBOUND_RPS: "10"'

default_config_checksum="$(pod_template_config_checksum health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth)"
repeated_config_checksum="$(pod_template_config_checksum health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth)"
outbound_rps_config_checksum="$(pod_template_config_checksum health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.outboundRPS=10)"

if [[ -z "$default_config_checksum" ]]; then
  echo 'deployment pod template is missing a checksum/config annotation' >&2
  exit 1
fi
if [[ "$default_config_checksum" != "$repeated_config_checksum" ]]; then
  echo "checksum/config is not deterministic: ${default_config_checksum} then ${repeated_config_checksum}" >&2
  exit 1
fi
if [[ "$default_config_checksum" == "$outbound_rps_config_checksum" ]]; then
  echo 'checksum/config did not change when checker.outboundRPS changed, so a Helm upgrade would not roll pods' >&2
  exit 1
fi

# --reuse-values upgrades can omit newly added keys; missing outboundRPS must still render "0".
rendered_missing_outbound="$tmp_dir/health-check-missing-outbound-rps.yaml"
helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set-json 'checker={"workerCount":20,"maxClaimBatchSize":20,"requestTimeout":"5s","pollJitter":"200ms","emptyPollMaxBackoff":"2s","dbRetryInitial":"200ms","dbRetryMax":"2s"}' \
  > "$rendered_missing_outbound"
grep -q 'OUTBOUND_RPS: "0"' "$rendered_missing_outbound"

values_file="deploy/helm/health-check-service/values.yaml"
if grep -q 'leaseDuration:' "$values_file"; then
  echo "values.yaml still exposes dead checker.leaseDuration" >&2
  exit 1
fi
if grep -q 'pollInterval:' "$values_file"; then
  echo "values.yaml still exposes dead checker.pollInterval" >&2
  exit 1
fi

rendered_custom_checker="$tmp_dir/health-check-custom-checker.yaml"
helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.workerCount=7 \
  --set checker.outboundRPS=3 \
  --set checker.maxClaimBatchSize=4 \
  --set checker.requestTimeout=3s \
  --set checker.pollJitter=100ms \
  --set checker.emptyPollMaxBackoff=1s \
  --set checker.dbRetryInitial=300ms \
  --set checker.dbRetryMax=1500ms \
  --show-only templates/configmap.yaml \
  > "$rendered_custom_checker"

assert_configmap_env "$rendered_custom_checker" WORKER_COUNT 7
assert_configmap_env "$rendered_custom_checker" OUTBOUND_RPS 3
assert_configmap_env "$rendered_custom_checker" MAX_CLAIM_BATCH_SIZE 4
assert_configmap_env "$rendered_custom_checker" REQUEST_TIMEOUT 3s
assert_configmap_env "$rendered_custom_checker" POLL_JITTER 100ms
assert_configmap_env "$rendered_custom_checker" EMPTY_POLL_MAX_BACKOFF 1s
assert_configmap_env "$rendered_custom_checker" DB_RETRY_INITIAL 300ms
assert_configmap_env "$rendered_custom_checker" DB_RETRY_MAX 1500ms

if grep -q 'LEASE_DURATION' "$rendered_custom_checker"; then
  echo 'rendered ConfigMap must not expose LEASE_DURATION' >&2
  exit 1
fi
if grep -q 'POLL_INTERVAL' "$rendered_custom_checker"; then
  echo 'rendered ConfigMap must not expose POLL_INTERVAL' >&2
  exit 1
fi

grep -q 'topology.kubernetes.io/zone' "$rendered_app"
grep -q 'name: health-check-service-auth' "$rendered_app"
grep -q 'key: api-bearer-token' "$rendered_app"

helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set autoscaling.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  > "$rendered_hpa"
grep -q 'kind: HorizontalPodAutoscaler' "$rendered_hpa"
grep -q 'minReplicas: 1' "$rendered_hpa"
grep -q 'maxReplicas: 3' "$rendered_hpa"

helm template health-check-service deploy/helm/health-check-service \
  --set postgresql.enabled=false \
  --set database.existingSecret=external-postgresql \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  > "$rendered_external"
! grep -q 'kind: StatefulSet' "$rendered_external"
! grep -q 'name: health-check-service-postgresql' "$rendered_external"
grep -q 'name: external-postgresql' "$rendered_external"

if helm template health-check-service deploy/helm/health-check-service \
  --set postgresql.enabled=false \
  --set-string database.existingSecret='' >/dev/null 2>&1; then
  echo 'expected external database mode without an existing Secret to fail' >&2
  exit 1
fi

if helm template health-check-service deploy/helm/health-check-service \
  --set application.enabled=true \
  --set-string auth.existingSecret='' >/dev/null 2>&1; then
  echo 'expected enabled application without an authentication Secret to fail' >&2
  exit 1
fi

expect_helm_template_failure 'string checker.outboundRPS=ten' \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set-string checker.outboundRPS=ten

expect_helm_template_failure 'fractional checker.outboundRPS=1.5' \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.outboundRPS=1.5

expect_helm_template_failure 'negative checker.outboundRPS=-1' \
  --set application.enabled=true \
  --set auth.existingSecret=health-check-service-auth \
  --set checker.outboundRPS=-1

if grep -R -E 'migrate|migration|/migrations|initContainers|helm.sh/hook' "$rendered_default" "$rendered_app" "$rendered_hpa" "$rendered_external" >/dev/null 2>&1; then
  echo 'expected rendered chart to omit migration jobs, init containers, hooks, and schema file mounts' >&2
  exit 1
fi
