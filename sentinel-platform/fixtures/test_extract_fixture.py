import csv
import json
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
EXTRACTOR = ROOT / "fixtures" / "extract_fixture.py"
PACK = ROOT / "data"


def run(out, *args):
    return subprocess.run([sys.executable, str(EXTRACTOR), "--pack", str(PACK),
                           "--out", str(out), *args],
                          capture_output=True, text=True, encoding="utf-8")


def source_ids(path):
    ids = set()
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            try:
                ids.add(json.loads(line)["header"]["messageId"])
            except json.JSONDecodeError:
                ids.add("UNPARSEABLE")
    return ids


@pytest.mark.parametrize("name,extra", [
    ("model_workflow_mismatch", ("--message", "LEDGERONE-20261104-900003", "--topic", "sentinel.feed.sign")),
    ("duplicate_delivery", ("--message", "TRADEFIX-20261102-000003", "--topic", "sentinel.feed.sign")),
    ("protected_field", ("--message", "LIMITGUARD-20261104-000011", "--topic", "sentinel.feed.breach")),
])
def test_fixture_source_and_expected_ids(tmp_path, name, extra):
    out = tmp_path / name
    result = run(out, *extra)
    assert result.returncode == 0, result.stderr
    ids = source_ids(out.with_suffix(".jsonl"))
    with out.with_suffix(".expected.csv").open(encoding="utf-8", newline="") as stream:
        expected_ids = {row["messageId"] for row in csv.DictReader(stream)}
    assert ids == expected_ids


def test_find_reason_and_negative(tmp_path):
    out = tmp_path / "over_long_key"
    result = run(out, "--find-reason", "SCHEMA_LENGTH:common.eventKey",
                 "--topic", "sentinel.feed.sign")
    assert result.returncode == 0, result.stderr
    with out.with_suffix(".expected.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert any(row["reasonCode"] == "SCHEMA_LENGTH:common.eventKey" for row in rows)
    assert run(tmp_path / "missing", "--find-reason", "NOT_A_REASON").returncode == 1
