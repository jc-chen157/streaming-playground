#!/bin/sh
set -eu
topic() {
  command=/opt/kafka/bin/kafka-topics.sh
  "$command" --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1
  "$command" --bootstrap-server kafka:29092 --describe --topic "$1" |
    grep -Eq "PartitionCount: $2([[:space:]]|$)" || exit 1
}
topic kafkasql-journal 1
/opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:29092 --alter \
  --entity-type topics --entity-name kafkasql-journal --add-config retention.ms=-1,retention.bytes=-1
topic usage.events.v1 "$PARTITIONS"
topic usage.user-hourly-deltas.v1 "$PARTITIONS"
if [ -n "${DAILY_TOPIC:-}" ]; then
  topic "$DAILY_TOPIC" "$PARTITIONS"
fi
