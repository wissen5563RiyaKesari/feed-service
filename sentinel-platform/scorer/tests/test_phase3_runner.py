import csv
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from test_phase3_checks import ROOT, EXPECTED, hospital_rows, rows, write


def build_inputs(directory):
    directory.mkdir()
    initial = rows("expected_final_state_initial.csv")
    after = {row["eventKey"]: row for row in rows("expected_final_state_after_hospital.csv")}
    dual = list(initial)
    for row in rows("expected_dual_run_differences.csv"):
        key = row["eventKey"]
        dual.append(after.get(key, dict(eventKey=key, workflowCode=row["workflowCode"],
                    status=row["legacyStatus"], closed="False", versions="1",
                    lastModified="2026-11-02T00:00:00Z")))
    for name, data in (
        ("outcomes.csv", rows("expected_outcomes.csv")), ("state_initial.csv", initial),
        ("state_after.csv", list(after.values())), ("state_dual.csv", dual),
        ("hospital_opened.csv", hospital_rows()), ("hospital_worked.csv", hospital_rows()),
    ):
        write(directory / name, data)
    before = dict(fact_feed_record=1205, control_event=645, control_event_versions=700,
                  hospital_case=37, hospital_case_event=90, outcome_log=1205,
                  latest_created_ts="2026-11-02T00:00:00Z")
    after_snapshot = dict(before, outcome_log=1206, latest_created_ts="2026-11-02T00:01:00Z")
    (directory / "before.json").write_text(json.dumps(before), encoding="utf-8")
    (directory / "after.json").write_text(json.dumps(after_snapshot), encoding="utf-8")
    write(directory / "new_outcomes.csv", [dict(messageId="duplicate", recordIndex="*",
          outcome="DUPLICATE_DELIVERY_IGNORED", createdTs="2026-11-02T00:01:00Z")])


def invoke(directory, output, *args):
    return subprocess.run([sys.executable, str(ROOT / "scorer/run_acceptance.py"),
                           "--input-dir", str(directory), "--output-dir", str(output), *args],
                          capture_output=True, text=True, encoding="utf-8")


def test_golden_fail_and_skip(tmp_path):
    inputs, output = tmp_path / "input", tmp_path / "output"
    build_inputs(inputs)
    result = invoke(inputs, output, "--allow-skip")
    assert result.returncode == 0, result.stderr
    for test in ("AT-1", "AT-2", "AT-3", "AT-4", "AT-5", "AT-6"):
        assert f"| {test} | PASS |" in result.stdout
    assert "| AT-9 | SKIP |" in result.stdout
    assert invoke(inputs, output).returncode == 1
    data = rows("expected_final_state_initial.csv")
    data[0]["status"] = "wrong"
    write(inputs / "state_initial.csv", data)
    result = invoke(inputs, output, "--only", "AT-2")
    assert result.returncode == 1
    assert "| AT-2 | FAIL |" in result.stdout
    assert (output / "report.md").is_file()
    (inputs / "hospital_opened.csv").unlink()
    result = invoke(inputs, output, "--only", "AT-3")
    assert result.returncode == 1 and "| AT-3 | SKIP |" in result.stdout


def test_malformed_input_is_error_not_skip(tmp_path):
    inputs, output = tmp_path / "input", tmp_path / "output"
    build_inputs(inputs)
    (inputs / "state_initial.csv").write_text("wrong\n", encoding="utf-8")
    result = invoke(inputs, output, "--only", "AT-2")
    assert result.returncode == 1
    assert "| AT-2 | ERROR |" in result.stdout


def test_combined_check_error_takes_priority_over_failure(tmp_path):
    inputs, output = tmp_path / "input", tmp_path / "output"
    build_inputs(inputs)
    cases = hospital_rows()
    cases[0]["caseState"] = "wrong"
    write(inputs / "hospital_worked.csv", cases)
    (inputs / "state_after.csv").write_text("wrong\n", encoding="utf-8")
    result = invoke(inputs, output, "--only", "AT-4")
    assert result.returncode == 1
    assert "| AT-4 | ERROR |" in result.stdout
    assert "missing columns" in result.stdout


def test_shell_entrypoint_golden_failure_and_missing(tmp_path):
    bash = (Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "Git" / "bin" / "bash.exe"
            if os.name == "nt" else shutil.which("bash"))
    if not bash or not Path(bash).is_file():
        pytest.skip("Bash is not available")
    inputs, output = tmp_path / "input", tmp_path / "output"
    build_inputs(inputs)

    def invoke_shell(*args):
        return subprocess.run([str(bash), str(ROOT / "scorer" / "run_acceptance.sh"),
                               "--input-dir", str(inputs), "--output-dir", str(output), *args],
                              cwd=ROOT, capture_output=True, text=True, encoding="utf-8")

    result = invoke_shell("--allow-skip")
    assert result.returncode == 0, result.stderr + result.stdout
    for test in ("AT-1", "AT-2", "AT-3", "AT-4", "AT-5", "AT-6"):
        assert f"| {test} | PASS |" in result.stdout
    assert "| AT-9 | SKIP |" in result.stdout
    result = invoke_shell()
    assert result.returncode == 1 and "| AT-9 | SKIP |" in result.stdout
    data = rows("expected_final_state_initial.csv")
    data[0]["status"] = "wrong"
    write(inputs / "state_initial.csv", data)
    result = invoke_shell("--only", "AT-2")
    assert result.returncode == 1 and "| AT-2 | FAIL |" in result.stdout
    (inputs / "hospital_opened.csv").unlink()
    result = invoke_shell("--only", "AT-3")
    assert result.returncode == 1 and "| AT-3 | SKIP |" in result.stdout
