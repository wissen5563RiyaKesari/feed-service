import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import threading

import pytest
import requests

from mock_hospital import MockHospital

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "data" / "expected" / "expected_hospital_cases.csv"


@pytest.fixture
def hospital():
    with MANIFEST.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    server = MockHospital(rows)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def run(server, user="triage-test", *extra):
    env = os.environ.copy()
    if user is None:
        env.pop("TRIAGE_USER", None)
    else:
        env["TRIAGE_USER"] = user
    return subprocess.run(
        [sys.executable, str(ROOT / "scorer" / "work_hospital.py"),
         "--base-url", f"http://127.0.0.1:{server.server_port}",
         "--timeout", "0.2", "--interval", "0.01", *extra],
        capture_output=True, text=True, encoding="utf-8", env=env)


def test_manifest_workflow_and_idempotent_rerun(hospital):
    result = run(hospital)
    assert result.returncode == 0, result.stderr
    assert "37 cases" in result.stdout
    assert len([case for case in hospital.cases.values() if case["caseState"] == "REPLAYED"]) == 26
    assert len([case for case in hospital.cases.values() if case["caseState"] == "DISCARDED"]) == 11
    assert hospital.mutations.count(("directory", 8)) == 1
    assert hospital.mutations[0] == ("directory", 8)
    edits = 0
    seen = {}
    for case_id, row in hospital.expected.items():
        case = hospital.cases[case_id]
        assert case["caseState"] == row["expectedCaseState"]
        assert case["replayOutcome"] == row["expectedReplayOutcome"]
        if row["operatorAction"] == "EDIT_THEN_REPLAY":
            edits += 1
            field = row["fieldToFix"].split(".")[-1]
            value = case["payload"]["mandatory"][field]
            assert value == json.loads(row["correctedValue"])
            seen[field] = value
    assert edits == 20
    assert isinstance(seen["ownerUid"], str)
    assert isinstance(seen["notionalEur"], (int, float))
    assert isinstance(seen["subjectIds"], list)
    assert isinstance(seen["escalatedTo"], str)
    assert all(header == "triage-test" for header in hospital.headers_seen)
    before = list(hospital.mutations)
    result = run(hospital)
    assert result.returncode == 0, result.stderr
    assert hospital.mutations == before


def test_refused_transition_names_case_and_missing_user_fails(hospital):
    hospital.refuse = ("0", "review")
    result = run(hospital)
    assert result.returncode == 1
    assert hospital.cases["0"]["messageId"] in result.stderr
    assert "409" in result.stderr
    before = list(hospital.mutations)
    result = run(hospital, None)
    assert result.returncode == 2 and "TRIAGE_USER" in result.stderr
    assert hospital.mutations == before


def test_referential_timeout_and_wrong_terminal_outcome(hospital):
    hospital.auto_replay = False
    result = run(hospital)
    assert result.returncode == 1
    assert "timed out" in result.stderr and hospital.cases["1"]["messageId"] in result.stderr
    hospital.cases["1"]["caseState"] = "REPLAYED"
    hospital.cases["1"]["replayOutcome"] = "REJECT_VALIDATION"
    result = run(hospital)
    assert result.returncode == 1 and "terminal state or replay outcome" in result.stderr


def test_mock_rejects_invalid_transitions_and_short_discard(hospital):
    base = f"http://127.0.0.1:{hospital.server_port}/api/cases/0"
    assert requests.post(base + "/replay", timeout=2).status_code == 409
    assert requests.post(base + "/review", timeout=2).status_code == 200
    assert requests.post(base + "/discard", json={"reason": "short"}, timeout=2).status_code == 422


def test_resume_partial_edits(hospital):
    edit_ids = [case_id for case_id, row in hospital.expected.items()
                if row["operatorAction"] == "EDIT_THEN_REPLAY"]
    first, second = edit_ids[:2]
    hospital.cases[first]["caseState"] = "IN_REVIEW"
    hospital.cases[second]["caseState"] = "FIXED"
    row = hospital.expected[second]
    hospital.cases[second]["payload"]["mandatory"][row["fieldToFix"].split(".")[-1]] = json.loads(row["correctedValue"])
    result = run(hospital)
    assert result.returncode == 0, result.stderr
    assert (first, "review") not in hospital.mutations
    assert (first, "payload") in hospital.mutations
    assert (second, "review") not in hospital.mutations
    assert (second, "payload") not in hospital.mutations
    assert (second, "replay") in hospital.mutations


def test_invalid_manifest_is_rejected_before_mutation(hospital, tmp_path):
    with MANIFEST.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames
        rows = list(reader)
    rows[0]["correctedValue"] = "not-json"
    manifest = tmp_path / "manifest.csv"
    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    result = run(hospital, "triage-test", "--manifest", str(manifest))
    assert result.returncode == 1 and "invalid correctedValue" in result.stderr
    assert not hospital.mutations


def test_missing_or_duplicate_case_fails_before_mutation(hospital):
    del hospital.cases["0"]
    result = run(hospital)
    assert result.returncode == 1 and "case not found" in result.stderr
    assert not hospital.mutations
    original = hospital.cases["1"]
    hospital.cases["copy"] = dict(original, id="copy")
    result = run(hospital)
    assert result.returncode == 1 and "Duplicate Hospital case" in result.stderr
    assert not hospital.mutations


def test_incompatible_resume_state_fails_before_directory_load(hospital):
    case_id = next(case_id for case_id, row in hospital.expected.items()
                   if row["operatorAction"] == "DISCARD_WITH_REASON")
    hospital.cases[case_id]["caseState"] = "FIXED"
    result = run(hospital)
    assert result.returncode == 1 and "cannot discard" in result.stderr
    assert hospital.cases[case_id]["messageId"] in result.stderr
    assert not hospital.mutations
