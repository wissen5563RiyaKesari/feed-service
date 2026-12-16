#!/bin/sh
set -eu

bootstrap="${BOOTSTRAP:-kafka:29092}"
partitions="${TOPIC_PARTITIONS:-3}"
suffix="${1:-}"
if [ "$#" -gt 1 ] || { [ -n "$suffix" ] && [ "$suffix" != ".dual" ]; }; then
    echo "Usage: topics.sh [.dual]" >&2
    exit 2
fi
case "$partitions" in
    ''|*[!0-9]*|0) echo "Invalid TOPIC_PARTITIONS: $partitions" >&2; exit 2 ;;
esac
for topic in sentinel.feed.sign sentinel.feed.alert sentinel.feed.breach sentinel.feed.retry sentinel.feed.dlq; do
    name="${topic}${suffix}"
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$bootstrap" --create --if-not-exists --topic "$name" --partitions "$partitions" --replication-factor 1
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$bootstrap" --describe --topic "$name" >/dev/null
done
