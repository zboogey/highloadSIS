#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

NS=imagehost
K="kubectl -n $NS"
RATE="${RATE:-1500}"
WARM="${WARM:-1m}"
RAMP="${RAMP:-2m}"
HOLD="${HOLD:-4m}"
DOWN="${DOWN:-1m}"
ROWS="${ROWS:-200000}"
OUT="${OUT:-results/sis4}"
mkdir -p "$OUT"

$K create configmap k6-script --from-file=k6.js=loadtest/k6.js --dry-run=client -o yaml | $K apply -f - >/dev/null
$K delete job k6 --ignore-not-found >/dev/null
cat <<YAML | $K apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata:
  name: k6
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: k6
          image: grafana/k6:0.57.0
          args: ["run", "--quiet", "/scripts/k6.js"]
          env:
            - {name: BASE_URL, value: "http://api:8080"}
            - {name: RATE, value: "$RATE"}
            - {name: ROWS, value: "$ROWS"}
            - {name: WARM, value: "$WARM"}
            - {name: RAMP, value: "$RAMP"}
            - {name: HOLD, value: "$HOLD"}
            - {name: DOWN, value: "$DOWN"}
          resources:
            requests: {cpu: "1", memory: 256Mi}
          volumeMounts:
            - {name: script, mountPath: /scripts}
      volumes:
        - name: script
          configMap: {name: k6-script}
YAML

echo "k6 started: RATE=$RATE rps, stages warm=$WARM ramp=$RAMP hold=$HOLD down=$DOWN"
CSV="$OUT/timeline.csv"
echo "t_s,api_replicas,api_desired,api_cpu_pct,worker_replicas,worker_desired,worker_cpu_pct,cpu_api_m,cpu_worker_m,cpu_postgres_m,cpu_replica_m,cpu_pgbouncer_m,cpu_redis_m,cpu_kafka_m,pg_active,kafka_lag,outbox_backlog,e2e_lag_p95_ms" > "$CSV"

hpa() {
  $K get hpa "$1" -o jsonpath='{.status.currentReplicas},{.status.desiredReplicas},{.status.currentMetrics[0].resource.current.averageUtilization}' 2>/dev/null || echo ",,"
}
cpu_of() {
  awk -v app="$1" '$1 ~ "^"app {gsub("m","",$2); s+=$2} END {print s+0}' <<<"$TOP"
}
kafka_lag() {
  $K exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
    --describe --group image-processor 2>/dev/null | awk '$6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'
}

START=$(date +%s)
LAG=0
while true; do
  NOW=$(( $(date +%s) - START ))
  TOP=$($K top pods --no-headers 2>/dev/null || true)
  API=$(hpa api)
  WRK=$(hpa worker)
  PGA=$($K exec postgres-0 -- psql -U imagehost -tAc "select count(*) from pg_stat_activity where state='active' and backend_type='client backend'" 2>/dev/null | tr -d ' ' || echo "")
  MET=$($K get --raw "/api/v1/namespaces/$NS/services/worker:8081/proxy/metrics" 2>/dev/null || echo "{}")
  BACKLOG=$(sed -n 's/.*"outbox_backlog":\([0-9]*\).*/\1/p' <<<"$MET")
  E2E=$(sed -n 's/.*"e2e_lag_p95_ms":\([0-9.]*\).*/\1/p' <<<"$MET")
  if (( NOW % 15 < 5 )); then LAG=$(kafka_lag || echo ""); fi
  echo "$NOW,$API,$WRK,$(cpu_of api),$(cpu_of worker),$(cpu_of postgres-0),$(cpu_of postgres-replica),$(cpu_of pgbouncer),$(cpu_of redis),$(cpu_of kafka),$PGA,$LAG,$BACKLOG,$E2E" >> "$CSV"
  tail -n1 "$CSV"
  STATUS=$($K get job k6 -o jsonpath='{.status.succeeded}{.status.failed}' 2>/dev/null || true)
  if [[ -n "$STATUS" ]]; then break; fi
  sleep 5
done

$K logs job/k6 > "$OUT/k6_log.txt" 2>&1 || true
sed -n '/===K6_SUMMARY_BEGIN===/,/===K6_SUMMARY_END===/p' "$OUT/k6_log.txt" | sed '1d;$d' > "$OUT/k6_summary.json"
$K describe hpa > "$OUT/hpa_describe.txt" 2>&1 || true
$K get events --sort-by=.lastTimestamp > "$OUT/events.txt" 2>&1 || true
$K get --raw "/api/v1/namespaces/$NS/services/worker:8081/proxy/metrics" > "$OUT/worker_metrics.json" 2>/dev/null || true
for p in $($K get pods -l app=api -o name); do
  $K get --raw "/api/v1/namespaces/$NS/pods/${p#pod/}:8080/proxy/readyz" 2>/dev/null | sed "s|^|${p#pod/} |" || true
done > "$OUT/api_readyz.txt" 2>/dev/null || true
$K top pods > "$OUT/top_pods_end.txt" 2>&1 || true

echo
echo "results in $OUT: timeline.csv k6_summary.json hpa_describe.txt events.txt worker_metrics.json"
cat "$OUT/k6_summary.json"
if command -v python3 >/dev/null && python3 -c "import matplotlib" 2>/dev/null; then
  python3 scripts/plot_timeline.py "$OUT" && echo "chart: $OUT/timeline.png"
fi
