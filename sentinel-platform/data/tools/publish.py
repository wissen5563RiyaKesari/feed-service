"""Publish a Sentinel JSONL feed to Kafka, one line per message, keyed by the first record's eventKey.
Usage: pip install kafka-python-ng
       python tools/publish.py kafka/sentinel.feed.sign.jsonl --topic sentinel.feed.sign [--rate 5] [--bootstrap 127.0.0.1:9092]
Lines that are not valid JSON are sent as-is (they are deliberate poison messages)."""
import argparse, json, time
from kafka import KafkaProducer
a = argparse.ArgumentParser(); a.add_argument("file"); a.add_argument("--topic", required=True)
a.add_argument("--rate", type=float, default=10, help="messages per second; 0 = as fast as possible")
a.add_argument("--bootstrap", default="127.0.0.1:9092"); args = a.parse_args()
p = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all", linger_ms=5)
n = 0
for line in open(args.file, encoding="utf-8"):
    line = line.rstrip("\n")
    if not line: continue
    try:
        m = json.loads(line); key = m["records"][0]["common"]["eventKey"]
        headers = [("sourceSystem", m["header"].get("sourceSystem", "").encode()), ("contractVersion", m["header"].get("contractVersion", "").encode())]
    except Exception:
        key, headers = "poison", []
    p.send(args.topic, key=key.encode(), value=line.encode("utf-8"), headers=headers); n += 1
    if args.rate: time.sleep(1 / args.rate)
p.flush(); print(f"published {n} messages to {args.topic}")
