#!/bin/sh
set -eu

bootstrap_server="${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}"
kafka_topics=/opt/kafka/bin/kafka-topics.sh

create_topic() {
  topic="$1"
  partitions="$2"
  "$kafka_topics" \
    --bootstrap-server "$bootstrap_server" \
    --create \
    --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1

  actual_partitions="$($kafka_topics --bootstrap-server "$bootstrap_server" --describe --topic "$topic" | awk -F'PartitionCount: ' 'NR == 1 {split($2, value, " "); print value[1]}')"
  if [ "$actual_partitions" != "$partitions" ]; then
    echo "topic $topic has $actual_partitions partitions, expected $partitions" >&2
    exit 1
  fi
}

# Apicurio's KafkaSQL persistence topic. Create it explicitly because Kafka
# topic auto-creation is disabled in this playground.
create_topic kafkasql-journal 1
"/opt/kafka/bin/kafka-configs.sh" \
  --bootstrap-server "$bootstrap_server" \
  --alter \
  --entity-type topics \
  --entity-name kafkasql-journal \
  --add-config retention.ms=-1,retention.bytes=-1
create_topic ecommerce.orders.v1 3
create_topic ecommerce.order-analytics.v1 3
create_topic ecommerce.orders.dlq.v1 1

echo "Kafka topics are ready"
