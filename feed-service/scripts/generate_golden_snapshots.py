"""Derive the approved feed-specific golden snapshots from the unchanged pack."""

import argparse
import csv
import io
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PACK = ROOT / "data" / "pack" / "expected"
GOLDEN = ROOT / "data" / "golden"
ENVELOPES = {
    ("LEDGERONE-20261104-900003", "MODEL_WORKFLOW_MISMATCH"),
    ("WATCHTOWER-20261104-900002", "CONTRACT_UNSUPPORTED"),
    ("UNPARSEABLE", "ENV_NOT_JSON"),
    ("LIMITGUARD-20261104-900001", "ENV_INVALID"),
}
LONG_KEY_RECORD = ("TRADEFIX-20261104-000011", "7")
OUTCOME_FIELDS = ("messageId", "recordIndex", "eventKey", "outcome", "reasonCode")
CASE_FIELDS = ("messageId", "recordIndex", "eventKey", "failureClass", "reasonCode")


def read_pack(name):
    with (PACK / name).open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))
    keys = [(row["messageId"], row["recordIndex"]) for row in rows]
    if len(keys) != len(set(keys)):
        raise ValueError(f"{name} contains duplicate message/record keys")
    return rows


def derive(rows, case):
    matched_envelopes = set()
    long_keys = []
    result = []
    for row in rows:
        envelope = (row["messageId"], row["reasonCode"])
        if envelope in ENVELOPES:
            if row["recordIndex"] != "*" or (
                row["failureClass"] != "VALIDATION" if case else row["outcome"] != "REJECT_ENVELOPE"
            ):
                raise ValueError(f"Unexpected envelope expectation: {envelope}")
            matched_envelopes.add(envelope)
            if case:
                continue
            row["messageId"] = "UNPARSEABLE"
        if (row["messageId"], row["recordIndex"]) == LONG_KEY_RECORD:
            if row["reasonCode"] != "SCHEMA_LENGTH:common.eventKey" or len(row["eventKey"]) <= 64:
                raise ValueError("Overlength event-key fixture changed")
            long_keys.append(row["eventKey"])
            row["eventKey"] = ""
        result.append(row)
    if matched_envelopes != ENVELOPES or len(long_keys) != 1:
        raise ValueError("Expected envelope or overlength-key fixture missing")
    return result, long_keys[0]


def encode(rows, fields):
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode("utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify snapshots without writing")
    args = parser.parse_args()
    outcomes, outcome_key = derive(read_pack("expected_outcomes.csv"), case=False)
    cases, case_key = derive(read_pack("expected_hospital_cases.csv"), case=True)
    if outcome_key != case_key:
        raise ValueError("Outcome and Hospital overlength keys differ")
    snapshots = {
        GOLDEN / "expected_feed_outcomes.csv": encode(outcomes, OUTCOME_FIELDS),
        GOLDEN / "expected_feed_hospital_cases.csv": encode(cases, CASE_FIELDS),
    }
    if not args.check:
        GOLDEN.mkdir(parents=True, exist_ok=True)
    for path, content in snapshots.items():
        if args.check:
            if path.read_bytes() != content:
                raise ValueError(f"Snapshot is stale: {path}")
        else:
            path.write_bytes(content)
        print(f"{'Verified' if args.check else 'Wrote'} {path.relative_to(ROOT)}")
    print(f"{len(outcomes)} outcomes; {len(cases)} initial Hospital cases")


if __name__ == "__main__":
    main()
