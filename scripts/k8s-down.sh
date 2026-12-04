#!/usr/bin/env bash
set -euo pipefail
CLUSTER="${CLUSTER:-imagehost}"
if [[ "${K8S_CONTEXT:-kind-$CLUSTER}" == kind-* ]]; then
  kind delete cluster --name "$CLUSTER"
else
  kubectl delete namespace imagehost --ignore-not-found
fi
