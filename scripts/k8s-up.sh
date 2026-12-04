#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER="${CLUSTER:-imagehost}"
NS=imagehost
ROWS="${ROWS:-200000}"
CONTEXT="${K8S_CONTEXT:-kind-$CLUSTER}"
METRICS_SERVER_URL="https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml"

need() { command -v "$1" >/dev/null || { echo "missing: $1 ($2)"; exit 1; }; }
need docker "Docker Desktop"
need kubectl "brew install kubectl"

if [[ "$CONTEXT" == kind-* ]]; then
  need kind "brew install kind"
  if ! kind get clusters | grep -qx "$CLUSTER"; then
    kind create cluster --name "$CLUSTER" --config k8s/kind.yaml
  fi
fi
kubectl config use-context "$CONTEXT" >/dev/null
K="kubectl -n $NS"

echo "==> building images"
docker build -q -t imagehost/server:sis4 --target server .
docker build -q -t imagehost/tools:sis4 --target tools .
if [[ "$CONTEXT" == kind-* ]]; then
  kind load docker-image --name "$CLUSTER" imagehost/server:sis4 imagehost/tools:sis4
fi

echo "==> metrics-server (needed by HPA)"
if ! kubectl -n kube-system get deploy metrics-server >/dev/null 2>&1; then
  kubectl apply -f "$METRICS_SERVER_URL"
  kubectl -n kube-system patch deploy metrics-server --type=json \
    -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'
fi

echo "==> config maps from the same files docker compose uses"
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
$K create configmap pg-hba --from-file=pg_hba.conf=docker/postgres/pg_hba.conf --dry-run=client -o yaml | $K apply -f -
$K create configmap replica-scripts --from-file=replica-entrypoint.sh=docker/postgres/replica-entrypoint.sh --dry-run=client -o yaml | $K apply -f -
$K create configmap pgbouncer-config --from-file=docker/pgbouncer/pgbouncer.ini --from-file=docker/pgbouncer/userlist.txt --dry-run=client -o yaml | $K apply -f -

echo "==> manifests"
kubectl apply -k k8s
for s in statefulset/postgres statefulset/postgres-replica deploy/pgbouncer deploy/redis statefulset/kafka deploy/api deploy/worker; do
  $K rollout status "$s" --timeout=300s
done
kubectl -n kube-system rollout status deploy/metrics-server --timeout=180s

echo "==> seeding $ROWS images (skipped if the database already has data)"
$K delete job seed --ignore-not-found >/dev/null
cat <<YAML | $K apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: seed
spec:
  backoffLimit: 3
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: seed
          image: imagehost/tools:sis4
          imagePullPolicy: IfNotPresent
          command: ["dbbench", "-primary", "postgres://imagehost:imagehost@postgres:5432", "-replica", "", "-rows", "$ROWS", "-users", "20000", "seedapp"]
YAML
$K wait --for=condition=complete job/seed --timeout=600s
$K logs job/seed | tail -3

echo
$K get pods -o wide
$K get hpa
echo
echo "API: curl http://localhost:30080/v1/images/1   (kind maps NodePort 30080 to your Mac)"
echo "Load test: make loadtest"
