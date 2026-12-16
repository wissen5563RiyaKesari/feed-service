"""Publish the pack and independently confirm topic end-offset changes."""

import argparse
import math
from pathlib import Path
import subprocess
import sys

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaError

ROOT = Path(__file__).resolve().parents[2]
TOPICS = ("sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach")


def end_offsets(bootstrap, topic):
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap, request_timeout_ms=10000,
        api_version_auto_timeout_ms=10000,
    )
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise RuntimeError(f"No partitions found for {topic}")
        return consumer.end_offsets([TopicPartition(topic, p) for p in partitions])
    finally:
        consumer.close()


def produce_confirmed(bootstrap, topic, value, key=None):
    producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all")
    try:
        return producer.send(topic, value=value, key=key).get(timeout=30)
    finally:
        producer.close()


def publish(bootstrap, rate, topics):
    if not math.isfinite(rate) or rate < 0:
        raise ValueError("Rate must be finite and non-negative")
    for topic in topics:
        file = ROOT / "data" / "kafka" / f"{topic}.jsonl"
        with file.open(encoding="utf-8") as stream:
            expected = sum(bool(line.rstrip("\n")) for line in stream)
        before = end_offsets(bootstrap, topic)
        result = subprocess.run(
            [sys.executable, str(ROOT / "data" / "tools" / "publish.py"),
             str(file), "--topic", topic, "--rate", str(rate), "--bootstrap", bootstrap],
            check=False,
        )
        if result.returncode:
            raise RuntimeError(f"Publisher failed for {topic} (exit {result.returncode})")
        after = end_offsets(bootstrap, topic)
        if before.keys() != after.keys():
            raise RuntimeError(f"Partitions changed during publication of {topic}")
        delta = sum(after[p] - before[p] for p in before)
        if delta != expected:
            raise RuntimeError(
                f"Delivery not confirmed for {topic}: expected {expected}, offset delta {delta}"
            )
        print(f"{topic}: confirmed {delta} messages", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["publish"])
    parser.add_argument("--bootstrap", required=True)
    parser.add_argument("--rate", type=float, default=10)
    parser.add_argument("--only", choices=TOPICS)
    args = parser.parse_args()
    try:
        publish(args.bootstrap, args.rate, (args.only,) if args.only else TOPICS)
    except (ValueError, RuntimeError, OSError, KafkaError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
