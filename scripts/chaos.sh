#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/.."

API="${API:-http://localhost:8080}"
WORKER="${WORKER:-http://localhost:8081}"
OUT="${OUT:-results/sis4}"
mkdir -p "$OUT"
LOG="$OUT/chaos_log.txt"
: > "$LOG"
DC="docker compose"
OWNER=$(( 900000 + RANDOM ))

say() { echo "$*" | tee -a "$LOG"; }
json() { sed -n "s/.*\"$1\":\\([^,}]*\\).*/\\1/p" | tr -d '"' | head -1; }
metric() { curl -s "$WORKER/metrics" | json "$1"; }

upload() {
  local key="chaos-$OWNER-$1-$RANDOM"
  local id
  id=$(curl -s -XPOST "$API/v1/images" -H "X-User-Id: $OWNER" -H "Idempotency-Key: $key" \
        -d '{"title":"chaos","content_type":"image/jpeg","size_bytes":1000,"tags":["chaos"]}' | json image_id)
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "$API/v1/images/$id/complete" -H "X-User-Id: $OWNER")
  echo "$id $code"
}

ready_count() {
  curl -s "$API/v1/users/$OWNER/images?limit=100" -H "X-User-Id: $OWNER" | grep -o '"status":"READY"' | wc -l | tr -d ' '
}

wait_ready() {
  local want=$1 t0=$SECONDS
  while (( SECONDS - t0 < 120 )); do
    local n; n=$(ready_count)
    if (( n >= want )); then echo $(( SECONDS - t0 )); return 0; fi
    sleep 1
  done
  echo "timeout"; return 1
}

say "=== 1. Kafka down: uploads are still accepted, events wait in the outbox ==="
$DC stop kafka >/dev/null 2>&1
codes=""
for i in 1 2 3 4 5; do codes="$codes $(upload k$i | cut -d' ' -f2)"; done
say "complete() HTTP codes while Kafka is down:$codes"
sleep 3
say "outbox backlog while Kafka is down: $(metric outbox_backlog)"
$DC start kafka >/dev/null 2>&1
say "Kafka started again; seconds until all 5 images are READY: $(wait_ready 5)"
say "outbox backlog after recovery: $(metric outbox_backlog)"

say ""
say "=== 2. Read replica down: lists fall back to the primary ==="
curl -s -o /dev/null "$API/v1/tags/chaos/images"
$DC stop postgres-replica >/dev/null 2>&1
say "uncached tag feed with replica down: $(curl -s -o /dev/null -w '%{http_code} in %{time_total}s' "$API/v1/tags/replica-down-$RANDOM/images")"
say "cached tag feed with replica down:   $(curl -s -o /dev/null -w '%{http_code} in %{time_total}s' "$API/v1/tags/chaos/images")"
$DC start postgres-replica >/dev/null 2>&1

say ""
say "=== 3. Redis down: GetImage falls back to PostgreSQL, the breaker stops paying the Redis timeout ==="
$DC stop redis >/dev/null 2>&1
lat=""
for i in $(seq 1 30); do lat="$lat $(curl -s -o /dev/null -w '%{http_code}:%{time_total}' "$API/v1/images/1")"; done
say "30 x GET /v1/images/1 (code:seconds):$lat"
say "readyz: $(curl -s "$API/readyz")"
$DC start redis >/dev/null 2>&1
sleep 7
for i in $(seq 1 5); do curl -s -o /dev/null "$API/v1/images/1"; done
say "readyz after Redis is back: $(curl -s "$API/readyz")"

say ""
say "=== 4. Poison message: goes to the DLQ instead of blocking the partition ==="
before=$(metric dead_lettered)
echo 'poison-key:{not json' | $DC exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic image.uploaded --property parse.key=true --property key.separator=: >/dev/null 2>&1
sleep 4
say "dead_lettered: $before -> $(metric dead_lettered)"
say "DLQ record headers:"
$DC exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 \
  --topic image.uploaded.dlq --from-beginning --max-messages 1 --timeout-ms 10000 \
  --property print.headers=true --property print.key=true 2>/dev/null | tee -a "$LOG"

say ""
say "=== 5. Worker killed (SIGKILL) while uploads keep coming: at-least-once delivery, nothing lost ==="
before=$(ready_count)
( for i in $(seq 1 60); do upload w$i >/dev/null; done ) &
loader=$!
sleep 0.5
$DC kill -s SIGKILL worker >/dev/null 2>&1
say "worker killed after 0.5s, READY at that moment: $(( $(ready_count) - before ))/60"
sleep 3
$DC start worker >/dev/null 2>&1
wait $loader
say "seconds until all 60 images are READY after the restart: $(wait_ready $(( before + 60 )))"
for _ in $(seq 1 30); do curl -sf "$WORKER/readyz" >/dev/null && break; sleep 1; done
sleep 1
say "new worker process handled $(metric processed) jobs: the unfinished ones plus redeliveries of uncommitted offsets (MarkReady is idempotent)"

say ""
say "log: $LOG"
