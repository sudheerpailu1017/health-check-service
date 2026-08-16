#!/bin/sh
set -eu

runbook=${1:-docs/runbooks/checks-stopped.md}

if ! grep -Fqx 'NAMESPACE=${NAMESPACE:-health-check}' "$runbook"; then
	echo 'runbook must define NAMESPACE=${NAMESPACE:-health-check}' >&2
	exit 1
fi

kubectl_count=$(grep -Ec '^[[:space:]]*kubectl[[:space:]]' "$runbook" || true)
namespaced_count=$(grep -Fc 'kubectl -n "$NAMESPACE"' "$runbook" || true)
# Namespace creation is the one command that cannot be namespace-scoped.
creation_count=$(grep -Ec '^[[:space:]]*kubectl[[:space:]]+create[[:space:]]+namespace[[:space:]]' "$runbook" || true)

if [ "$kubectl_count" -eq 0 ] || [ "$((kubectl_count - creation_count))" -ne "$namespaced_count" ]; then
	echo "every runbook kubectl command except namespace creation must use: kubectl -n \"\$NAMESPACE\"" >&2
	exit 1
fi
