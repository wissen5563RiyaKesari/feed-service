"""Work manifest cases through the provisional Hospital API."""

import argparse
import csv
import json
import math
import os
from pathlib import Path
import sys
import time

from hospital_client import HospitalClient, HospitalError
from lib.checks import EXPECTED, ROOT, load_csv

FIELDS = ("messageId", "recordIndex", "operatorAction", "fieldToFix", "correctedValue",
          "expectedCaseState", "expectedReplayOutcome", "reasonCode")
ACTIONS = {"EDIT_THEN_REPLAY": "REPLAYED", "LOAD_LATE_USERS_THEN_REPLAY": "REPLAYED",
           "DISCARD_WITH_REASON": "DISCARDED"}


def load_manifest(path):
    rows = load_csv(path, FIELDS, ("messageId", "recordIndex"))
    for key, row in rows.items():
        action = row["operatorAction"]
        if action not in ACTIONS or row["expectedCaseState"] != ACTIONS[action]:
            raise ValueError(f"{key}: invalid action or expected state")
        if action == "EDIT_THEN_REPLAY":
            parts = row["fieldToFix"].split(".")
            if any(not part for part in parts):
                raise ValueError(f"{key}: invalid fieldToFix")
            try:
                row["parsedValue"] = json.loads(row["correctedValue"])
            except json.JSONDecodeError as exc:
                raise ValueError(f"{key}: invalid correctedValue: {exc}") from exc
        if action == "DISCARD_WITH_REASON" and not row["reasonCode"]:
            raise ValueError(f"{key}: missing discard reason code")
    return rows


def edit_payload(payload, path, value):
    if not isinstance(payload, dict):
        raise ValueError("case payload must be an object")
    current = payload
    parts = path.split(".")
    for part in parts[:-1]:
        if part not in current or not isinstance(current[part], dict):
            raise ValueError(f"missing object in field path {path!r}: {part}")
        current = current[part]
    current[parts[-1]] = value
    return payload


def wait_for_case(client, case_id, key, expected, timeout, interval):
    deadline = time.monotonic() + timeout
    while True:
        case = client.case(case_id)
        state = case.get("caseState")
        if state == expected["expectedCaseState"]:
            actual_outcome = case.get("replayOutcome") or ""
            if actual_outcome != expected["expectedReplayOutcome"]:
                raise HospitalError(f"{key}: replayOutcome expected "
                                    f"{expected['expectedReplayOutcome']!r}, got {actual_outcome!r}")
            return
        if state in ("REPLAYED", "DISCARDED"):
            raise HospitalError(f"{key}: unexpected terminal state {state}")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise HospitalError(f"{key}: timed out waiting for {expected['expectedCaseState']}; state={state!r}")
        time.sleep(min(interval, remaining))


def work(client, rows, directory, timeout, interval):
    cases = client.cases()
    for key, row in rows.items():
        if key not in cases:
            raise HospitalError(f"{key}: case not found")
        case = cases[key]
        if case.get("caseState") not in ("NEW", "IN_REVIEW", "FIXED", "REPLAYED", "DISCARDED"):
            raise HospitalError(f"{key}: invalid case state {case.get('caseState')!r}")
        if row["operatorAction"] == "DISCARD_WITH_REASON" and case["caseState"] == "FIXED":
            raise HospitalError(f"{key}: cannot discard case in state 'FIXED'")
        if case.get("caseState") in ("REPLAYED", "DISCARDED"):
            if case["caseState"] != row["expectedCaseState"] or (
                    (case.get("replayOutcome") or "") != row["expectedReplayOutcome"]):
                raise HospitalError(f"{key}: terminal state or replay outcome differs from manifest")

    pending_late = any(row["operatorAction"] == "LOAD_LATE_USERS_THEN_REPLAY"
                       and cases[key].get("caseState") != row["expectedCaseState"]
                       for key, row in rows.items())
    if pending_late:
        with directory.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if not reader.fieldnames or not {"uid", "name", "desk", "region", "active"} <= set(reader.fieldnames):
                raise ValueError(f"{directory}: missing directory columns")
            users = list(reader)
        if not users:
            raise ValueError(f"{directory}: no directory users")
        client.load_directory(users)

    for key, row in rows.items():
        case = cases[key]
        case_id = case["id"]
        action = row["operatorAction"]
        state = case.get("caseState")
        try:
            if state == row["expectedCaseState"]:
                continue
            if action != "LOAD_LATE_USERS_THEN_REPLAY":
                if state == "NEW":
                    client.action(case_id, "review")
                    state = "IN_REVIEW"
                if action == "EDIT_THEN_REPLAY":
                    if state == "IN_REVIEW":
                        detail = client.case(case_id)
                        payload = edit_payload(detail.get("payload"), row["fieldToFix"], row["parsedValue"])
                        client.action(case_id, "payload", payload, method="PUT")
                        state = "FIXED"
                    if state != "FIXED":
                        raise HospitalError(f"cannot edit/replay case in state {state!r}")
                    client.action(case_id, "replay")
                elif action == "DISCARD_WITH_REASON":
                    if state != "IN_REVIEW":
                        raise HospitalError(f"cannot discard case in state {state!r}")
                    client.action(case_id, "discard", {"reason": f"Discarded per manifest: {row['reasonCode']}"})
            wait_for_case(client, case_id, key, row, timeout, interval)
        except (HospitalError, ValueError) as exc:
            raise HospitalError(f"{key}: {exc}") from exc
    print(f"Hospital: {len(rows)} cases reached expected states and outcomes")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=EXPECTED / "expected_hospital_cases.csv")
    parser.add_argument("--directory", type=Path, default=ROOT / "data" / "reference" / "directory_users_late.csv")
    parser.add_argument("--base-url", default=os.environ.get("HOSPITAL_BASE_URL", "http://127.0.0.1:8090"))
    parser.add_argument("--timeout", type=float, default=60, help="Per-case polling timeout in seconds")
    parser.add_argument("--interval", type=float, default=1, help="Polling interval in seconds")
    parser.add_argument("--request-timeout", type=float, default=10, help="HTTP request timeout in seconds")
    args = parser.parse_args(argv)
    user = os.environ.get("TRIAGE_USER", "").strip()
    if not user:
        print("ERROR: TRIAGE_USER must be set", file=sys.stderr)
        return 2
    if any(not math.isfinite(value) or value <= 0
           for value in (args.timeout, args.interval, args.request_timeout)):
        print("ERROR: timeouts and interval must be finite and positive", file=sys.stderr)
        return 2
    try:
        rows = load_manifest(args.manifest)
        work(HospitalClient(args.base_url, user, args.request_timeout), rows,
             args.directory, args.timeout, args.interval)
        return 0
    except (OSError, UnicodeError, csv.Error, ValueError, HospitalError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
