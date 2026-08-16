#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
port="${PORT:-8088}"
api_port="${API_PORT:-8080}"
api_host="${API_HOST:-127.0.0.1}"
namespace="${K8S_NAMESPACE:-health-check}"
service_name="${K8S_SERVICE_NAME:-health-check-service}"
port_forward_log="${PORT_FORWARD_LOG:-/tmp/health-check-service-swagger-port-forward.log}"
port_forward_pid_file="${PORT_FORWARD_PID_FILE:-/tmp/health-check-service-swagger-port-forward.pid}"

cd "${repo_root}"

if curl -fsS "http://${api_host}:${api_port}/api/openapi.yaml" >/dev/null 2>&1; then
  echo "Found local API at http://${api_host}:${api_port}"
else
  if [[ -f "${port_forward_pid_file}" ]] && kill -0 "$(cat "${port_forward_pid_file}")" 2>/dev/null; then
    echo "Reusing existing port-forward from $(cat "${port_forward_pid_file}")"
  else
    echo "Starting port-forward to service/${service_name} in namespace ${namespace}"
    kubectl -n "${namespace}" port-forward "service/${service_name}" "${api_port}:80" >"${port_forward_log}" 2>&1 &
    echo $! > "${port_forward_pid_file}"
    sleep 2
  fi
fi

echo "Swagger UI available at: http://127.0.0.1:${port}/docs/swagger-ui/index.html"
echo "Swagger API base: http://${api_host}:${api_port}"
HCS_SWAGGER_API_BASE_URL="http://${api_host}:${api_port}" python3 "${repo_root}/scripts/swagger-ui-proxy.py" "${port}" "${repo_root}"
