#!/usr/bin/env python3
"""Slice deterministic scenario fixtures from the Sentinel mock pack."""

import argparse
import csv
import json
from pathlib import Path
import sys


def load_pack_root(value):
    root = Path(value).resolve()
    if not (root / "kafka").is_dir() or not (root / "expected" / "expected_outcomes.csv").is_file():
        raise ValueError(f"{root}: not a Sentinel mock pack")
    return root


def parse_message_line(line):
    try:
        value = json.loads(line)
    except json.JSONDecodeError:
        return None
    if not isinstance(value, dict) or not isinstance(value.get("header"), dict):
        return None
    return value


def message_id(line):
    value = parse_message_line(line)
    return value["header"].get("messageId") if value else None


def event_keys(line):
    value = parse_message_line(line)
    if not value:
        return set()
    keys = set()
    for record in value.get("records", []):
        if isinstance(record, dict):
            common = record.get("common")
            if isinstance(common, dict) and isinstance(common.get("eventKey"), str):
                keys.add(common["eventKey"])
    return keys


def find_reason(pack, code):
    rows = read_outcomes(pack)
    for row in rows:
        if row["reasonCode"] == code:
            return row["messageId"]
    raise ValueError(f"reason code not found in expected_outcomes.csv: {code}")


def read_outcomes(pack):
    path = pack / "expected" / "expected_outcomes.csv"
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        required = {"messageId", "recordIndex", "eventKey", "outcome", "reasonCode"}
        if not reader.fieldnames or not required.issubset(reader.fieldnames):
            raise ValueError(f"{path}: missing required outcome columns")
        return list(reader)


def kafka_lines(pack, topic):
    if topic:
        paths = [pack / "kafka" / f"{topic}.jsonl"]
    else:
        paths = sorted((pack / "kafka").glob("*.jsonl"))
    for path in paths:
        if not path.is_file():
            raise ValueError(f"{path}: topic file not found")
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            for raw in stream:
                yield raw.rstrip("\r\n")


def extract(pack, message, topic, out, history, reason):
    if reason:
        message = find_reason(pack, reason)
    if not message:
        raise ValueError("one of --message or --find-reason is required")

    lines = list(kafka_lines(pack, topic))
    selected = []
    if message == "UNPARSEABLE":
        bad = [line for line in lines if parse_message_line(line) is None]
        if not bad:
            raise ValueError("no unparseable source line found")
        selected = bad
    else:
        selected = [line for line in lines if message_id(line) == message]
        if not selected:
            raise ValueError(f"message not found in pack: {message}")

    if history:
        history_lines = []
        for line in lines:
            if parse_message_line(line) and history in event_keys(line):
                current = message_id(line)
                if current and current != message:
                    history_lines.append(line)
        selected = [line for line in lines if line in history_lines or line in selected]
        if not history_lines:
            raise ValueError(f"no history line found for eventKey: {history}")

    out.parent.mkdir(parents=True, exist_ok=True)
    jsonl_path = Path(str(out) + ".jsonl")
    expected_path = Path(str(out) + ".expected.csv")
    source_ids = set()
    for line in selected:
        parsed = parse_message_line(line)
        source_ids.add("UNPARSEABLE" if parsed is None else parsed["header"].get("messageId"))

    jsonl_path.write_bytes(("".join(line + "\n" for line in selected)).encode("utf-8"))

    outcome_rows = read_outcomes(pack)
    selected_rows = [row for row in outcome_rows if row["messageId"] in source_ids]
    fieldnames = ["messageId", "recordIndex", "eventKey", "outcome", "reasonCode"]
    with expected_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows({name: row[name] for name in fieldnames} for row in selected_rows)
    if not selected_rows:
        raise ValueError("selected fixture has no expected outcome rows")
    return source_ids


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pack", type=Path, default=Path(__file__).resolve().parents[1] / "data")
    parser.add_argument("--message")
    parser.add_argument("--topic")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--with-history", metavar="EVENT_KEY")
    parser.add_argument("--find-reason", metavar="CODE")
    args = parser.parse_args(argv)
    try:
        source_ids = extract(load_pack_root(args.pack), args.message, args.topic,
                             args.out, args.with_history, args.find_reason)
        print(f"Extracted {len(source_ids)} message IDs to {args.out}.jsonl")
        return 0
    except (OSError, UnicodeError, csv.Error, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
