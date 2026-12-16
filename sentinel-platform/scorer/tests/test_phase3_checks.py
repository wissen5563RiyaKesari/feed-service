import csv
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
EXPECTED = ROOT / "data" / "expected"


def rows(name):
    with (EXPECTED / name).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def write(path, data):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)


def run(script, *args):
    return subprocess.run([sys.executable, str(ROOT / "scorer" / script), *map(str, args)],
                          text=True, capture_output=True)


@pytest.mark.parametrize("stage,filename", [
    ("initial", "expected_final_state_initial.csv"),
    ("after", "expected_final_state_after_hospital.csv"),
])
def test_state_golden_and_normalization(tmp_path, stage, filename):
    data = rows(filename)
    data[0]["closed"] = data[0]["closed"].upper()
    data[0]["lastModified"] = data[0]["lastModified"].replace("Z", ".000Z")
    file = tmp_path / "input.csv"
    write(file, data)
    result = run("check_state.py", "--stage", stage, "--input", file, "--output-dir", tmp_path)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("field,value", [
    ("status", "wrong"), ("versions", "999"), ("lastModified", "2026-01-01T00:00:00Z"),
    ("closed", "True"),
])
def test_state_mutations(tmp_path, field, value):
    data = rows("expected_final_state_initial.csv")
    key = data[0]["eventKey"]
    data[0][field] = value
    path = tmp_path / "state.csv"
    write(path, data)
    result = run("check_state.py", "--stage", "initial", "--input", path, "--output-dir", tmp_path)
    assert result.returncode == 1
    assert key in result.stdout


@pytest.mark.parametrize("kind", ["missing", "extra", "invalid-date"])
def test_state_missing_extra_invalid(tmp_path, kind):
    data = rows("expected_final_state_initial.csv")
    if kind == "missing":
        data.pop()
    elif kind == "extra":
        data.append(dict(data[0], eventKey="synthetic-extra"))
    else:
        data[0]["lastModified"] = "not-a-date"
    path = tmp_path / "state.csv"
    write(path, data)
    result = run("check_state.py", "--stage", "initial", "--input", path, "--output-dir", tmp_path)
    assert result.returncode == (2 if kind == "invalid-date" else 1)


def hospital_rows():
    cases = rows("expected_hospital_cases.csv")
    return [dict(messageId=r["messageId"], recordIndex=r["recordIndex"],
                 failureClass=r["failureClass"], reasonCode=r["reasonCode"],
                 caseState=r["expectedCaseState"], replayOutcome=r["expectedReplayOutcome"])
            for r in cases]


@pytest.mark.parametrize("stage", ["opened", "worked"])
def test_hospital_golden_and_mutation(tmp_path, stage):
    data = hospital_rows()
    path = tmp_path / "cases.csv"
    write(path, data)
    args = ("--stage", stage, "--input", path, "--output-dir", tmp_path)
    assert run("check_hospital.py", *args).returncode == 0
    data[0]["reasonCode" if stage == "opened" else "caseState"] = "wrong"
    write(path, data)
    result = run("check_hospital.py", *args)
    assert result.returncode == 1
    assert data[0]["messageId"] in result.stdout


def test_hospital_extra_case(tmp_path):
    data = hospital_rows()
    data.append(dict(data[0], messageId="synthetic-extra"))
    path = tmp_path / "cases.csv"
    write(path, data)
    result = run("check_hospital.py", "--stage", "opened", "--input", path, "--output-dir", tmp_path)
    assert result.returncode == 1
    assert "synthetic-extra" in result.stdout


def test_dual_run_golden_and_mutations(tmp_path):
    initial = rows("expected_final_state_initial.csv")
    after = {row["eventKey"]: row for row in rows("expected_final_state_after_hospital.csv")}
    dual = list(initial)
    for row in rows("expected_dual_run_differences.csv"):
        key = row["eventKey"]
        dual.append(after.get(key, dict(eventKey=key, workflowCode=row["workflowCode"],
                    status=row["legacyStatus"], closed="False", versions="1",
                    lastModified="2026-11-02T00:00:00Z")))
    kafka_path, dual_path = tmp_path / "kafka.csv", tmp_path / "dual.csv"
    write(kafka_path, initial)
    write(dual_path, dual)
    args = ("--kafka", kafka_path, "--dual", dual_path, "--output-dir", tmp_path)
    assert run("check_dual_run.py", *args).returncode == 0
    dual.pop()
    write(dual_path, dual)
    assert run("check_dual_run.py", *args).returncode == 1
    dual.append(dict(initial[0], eventKey="synthetic-extra"))
    write(dual_path, dual)
    result = run("check_dual_run.py", *args)
    assert result.returncode == 1
    assert "synthetic-extra" in result.stdout


@pytest.mark.parametrize("content", ["", "eventKey,status\nx,ok\n"])
def test_invalid_inputs(tmp_path, content):
    path = tmp_path / "bad.csv"
    path.write_text(content, encoding="utf-8")
    assert run("check_state.py", "--stage", "initial", "--input", path).returncode == 2
    assert run("check_state.py", "--stage", "initial", "--input", tmp_path / "missing").returncode == 2


def test_volume_threshold_and_outcome(tmp_path):
    data = [dict(messageId=f"TRADEFIX-VOL-{i // 500}", recordIndex=str(i % 500),
                 outcome="ACCEPTED_CREATE", createdTs="2026-11-02T00:09:59Z")
            for i in range(50000)]
    path, start = tmp_path / "volume.csv", tmp_path / "start.txt"
    start.write_text("2026-11-02T00:00:00Z", encoding="utf-8")
    write(path, data)
    args = ("--input", path, "--start", start, "--output-dir", tmp_path)
    assert run("check_volume.py", *args).returncode == 0
    data[0]["outcome"] = "REJECT_VALIDATION"
    data[1]["createdTs"] = "2026-11-02T00:10:00Z"
    write(path, data)
    result = run("check_volume.py", *args)
    assert result.returncode == 1
    assert "elapsed seconds" in result.stdout
    assert "REJECT_VALIDATION" in result.stdout


def test_volume_config_and_explicit_override(tmp_path, monkeypatch):
    data = [dict(messageId=f"TRADEFIX-VOL-{i // 500}", recordIndex=str(i % 500),
                 outcome="ACCEPTED_CREATE", createdTs="2026-11-02T00:10:00Z")
            for i in range(50000)]
    path, start = tmp_path / "volume.csv", tmp_path / "start.txt"
    start.write_text("2026-11-02T00:00:00Z", encoding="utf-8")
    write(path, data)
    args = ["--input", str(path), "--start", str(start), "--output-dir", str(tmp_path)]
    monkeypatch.setenv("VOLUME_TARGET_SEC", "600")
    assert run("check_volume.py", *args).returncode == 1
    monkeypatch.setenv("VOLUME_TARGET_SEC", "601")
    assert run("check_volume.py", *args).returncode == 0
    assert run("check_volume.py", *args, "--target-seconds", "600").returncode == 1
    monkeypatch.setenv("VOLUME_TARGET_SEC", "invalid")
    assert run("check_volume.py", *args).returncode == 2


def test_idempotency_snapshot_preserves_existing_file(tmp_path):
    existing = tmp_path / "before.json"
    existing.write_text("baseline", encoding="utf-8")
    result = run("check_idempotency.py", "--snapshot", existing, "--output-dir", tmp_path)
    assert result.returncode == 2
    assert "already exists" in result.stderr
    assert existing.read_text(encoding="utf-8") == "baseline"


def test_idempotency_snapshots_and_mutations(tmp_path):
    before = dict(fact_feed_record=1205, control_event=645, control_event_versions=700,
                  hospital_case=37, hospital_case_event=90, outcome_log=1205,
                  latest_created_ts="2026-11-02T00:00:00Z")
    after = dict(before, outcome_log=1265, latest_created_ts="2026-11-02T00:01:00Z")
    data = [dict(messageId=f"message-{i}", recordIndex="*",
                 outcome="DUPLICATE_DELIVERY_IGNORED", createdTs="2026-11-02T00:01:00Z")
            for i in range(60)]
    before_path, after_path, events = tmp_path / "before.json", tmp_path / "after.json", tmp_path / "new.csv"
    before_path.write_text(json.dumps(before), encoding="utf-8")
    after_path.write_text(json.dumps(after), encoding="utf-8")
    write(events, data)
    args = ("--before", before_path, "--after", after_path, "--new-outcomes", events, "--output-dir", tmp_path)
    assert run("check_idempotency.py", *args).returncode == 0
    data[1]["messageId"] = data[0]["messageId"]
    write(events, data)
    assert run("check_idempotency.py", *args).returncode == 0
    data[0]["outcome"] = "ACCEPTED_CREATE"
    write(events, data)
    assert run("check_idempotency.py", *args).returncode == 1
    data[0]["outcome"] = "DUPLICATE_DELIVERY_IGNORED"
    data[0]["createdTs"] = before["latest_created_ts"]
    write(events, data)
    assert run("check_idempotency.py", *args).returncode == 1
    after["control_event"] += 1
    after_path.write_text(json.dumps(after), encoding="utf-8")
    assert run("check_idempotency.py", *args).returncode == 1
    after["outcome_log"] = before["outcome_log"]
    after_path.write_text(json.dumps(after), encoding="utf-8")
    assert run("check_idempotency.py", *args).returncode == 1
    events.write_text("messageId,recordIndex,outcome,createdTs\n", encoding="utf-8")
    assert run("check_idempotency.py", *args).returncode == 1
