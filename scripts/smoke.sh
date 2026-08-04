#!/bin/sh
set -eu

COMPOSE=${COMPOSE:-"docker compose"}
ORDER_GENERATOR_PORT=${ORDER_GENERATOR_PORT:-8088}
FLINK_UI_PORT=${FLINK_UI_PORT:-8081}
SCHEMA_REGISTRY_PORT=${SCHEMA_REGISTRY_PORT:-8085}
GRAFANA_PORT=${GRAFANA_PORT:-3000}
TIMEOUT_SECONDS=${SMOKE_TIMEOUT_SECONDS:-60}

analytics_topic=ecommerce.order-analytics.v1
dlq_topic=ecommerce.orders.dlq.v1
base_url="http://localhost:${ORDER_GENERATOR_PORT}"

format_utc_epoch() {
  epoch="$1"
  if date -u -r "$epoch" '+%Y-%m-%dT%H:%M:%SZ' 2>/dev/null; then
    return
  fi
  date -u -d "@${epoch}" '+%Y-%m-%dT%H:%M:%SZ'
}

fail() {
  printf 'smoke test failed: %s\n' "$1" >&2
  $COMPOSE ps >&2 || true
  $COMPOSE logs --no-color --tail=100 jobmanager taskmanager job-submitter order-generator schema-registry otel-collector >&2 || true
  exit 1
}

topic_offset() {
  $COMPOSE exec -T -e KAFKA_OPTS= kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server kafka:29092 --topic "$1" 2>/dev/null |
    awk -F: -v topic="$1" '$1 == topic { total += $3 } END { print total + 0 }'
}

wait_for_increase() {
  topic=$1
  before=$2
  deadline=$(( $(date +%s) + TIMEOUT_SECONDS ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    current=$(topic_offset "$topic")
    if [ "$current" -gt "$before" ]; then
      printf '%s advanced from %s to %s\n' "$topic" "$before" "$current"
      return 0
    fi
    sleep 2
  done
  return 1
}

curl --fail --silent "${base_url}/health/ready" >/dev/null || fail "order generator is not ready"
curl --fail --silent "http://localhost:${FLINK_UI_PORT}/overview" >/dev/null || fail "Flink REST API is not ready"
curl --fail --silent "http://localhost:${GRAFANA_PORT}/api/health" >/dev/null || fail "Grafana is not ready"

job_json=$(curl --fail --silent "http://localhost:${FLINK_UI_PORT}/jobs/overview") || fail "cannot read Flink jobs"
printf '%s' "$job_json" | grep -q 'ecommerce-order-analytics' || fail "analytics job is missing"
printf '%s' "$job_json" | grep -q 'RUNNING' || fail "analytics job is not running"

subjects=$(curl --fail --silent "http://localhost:${SCHEMA_REGISTRY_PORT}/apis/ccompat/v7/subjects") || fail "cannot query schema registry"
printf '%s' "$subjects" | grep -q 'ecommerce.orders.v1-value' || fail "orders schema subject is missing"

analytics_before=$(topic_offset "$analytics_topic")
dlq_before=$(topic_offset "$dlq_topic")
now_epoch=$(date +%s)
first_event_time=$(format_utc_epoch "$((now_epoch - 10))")
watermark_event_time=$(format_utc_epoch "$((now_epoch + 70))")
first_payload=$(printf '{"orderId":"018f44d8-a2d3-7d91-8a77-a16c8f35c331","customerId":"018f44d8-a2d3-7d91-8a77-a16c8f35c332","occurredAt":"%s","currency":"CAD","items":[{"productId":"coffee-001","category":"beverages","quantity":2,"unitPriceMinor":1299}]}' "$first_event_time")
watermark_payload=$(printf '{"orderId":"018f44d8-a2d3-7d91-8a77-a16c8f35c331","customerId":"018f44d8-a2d3-7d91-8a77-a16c8f35c332","occurredAt":"%s","currency":"CAD","items":[{"productId":"coffee-002","category":"beverages","quantity":1,"unitPriceMinor":499}]}' "$watermark_event_time")

# Same order key keeps the two valid events on one Kafka partition. The second
# timestamp advances the event-time watermark beyond the first minute window.
curl --fail --silent --show-error -X POST "${base_url}/orders" \
  -H 'content-type: application/json' \
  -d "$first_payload" >/dev/null || fail "valid fixture publish failed"

curl --fail --silent --show-error -X POST "${base_url}/demo/invalid" >/dev/null || fail "invalid fixture publish failed"

curl --fail --silent --show-error -X POST "${base_url}/orders" \
  -H 'content-type: application/json' \
  -d "$watermark_payload" >/dev/null || fail "watermark fixture publish failed"

wait_for_increase "$dlq_topic" "$dlq_before" || fail "DLQ topic did not receive the rejected order"
wait_for_increase "$analytics_topic" "$analytics_before" || fail "analytics topic did not receive a finalized window"

job_id=$(printf '%s' "$job_json" | sed -n 's/.*"jid":"\([^"]*\)".*/\1/p')
[ -n "$job_id" ] || fail "cannot resolve Flink job ID"
checkpoint_json=$(curl --fail --silent "http://localhost:${FLINK_UI_PORT}/jobs/${job_id}/checkpoints") || fail "cannot read Flink checkpoints"
printf '%s' "$checkpoint_json" | grep -Eq '"completed"[[:space:]]*:[[:space:]]*[1-9]' || fail "no completed Flink checkpoint"

metrics=$(curl --fail --silent 'http://localhost:9090/api/v1/label/service_name/values') || fail "cannot query Prometheus service names"
printf '%s' "$metrics" | grep -q 'order-generator' || fail "Go telemetry is missing"

printf 'streaming playground smoke test passed\n'
