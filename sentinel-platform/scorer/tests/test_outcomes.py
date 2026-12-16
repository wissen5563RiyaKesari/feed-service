import csv
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("check_outcomes", ROOT / "scorer/check_outcomes.py")
scorer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scorer)
EXPECTED = ROOT / "data/expected/expected_outcomes.csv"


@pytest.mark.parametrize("change,status", [
    ("golden", 0), ("outcome", 1), ("missing", 1), ("extra", 1),
    ("reason", 1), ("eventKey", 2), ("duplicate", 2),
])
def test_golden_cases(tmp_path, change, status, capsys):
    with EXPECTED.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if change == "outcome":
        rows[0]["outcome"] = "ALTERED"
    elif change == "missing":
        rows.pop()
    elif change == "extra":
        rows.append(dict(rows[0], messageId="extra"))
    elif change == "reason":
        row = next(r for r in rows if r["reasonCode"] == "PROTECTED_FIELD_IGNORED:isTechnical")
        row["reasonCode"] = ""
    elif change == "eventKey":
        rows[0]["eventKey"] = "wrong"
    elif change == "duplicate":
        rows.append(rows[0].copy())
    actual = tmp_path / "outcomes.csv"
    with actual.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=scorer.COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    assert scorer.main([str(actual), "--diff", str(tmp_path / "diff.csv")]) == status
    if change == "golden":
        assert "1205/1205 match" in capsys.readouterr().out


def test_diff_cannot_overwrite_input(tmp_path):
    actual = tmp_path / "input.csv"
    actual.write_text("unchanged", encoding="utf-8")
    assert scorer.main([str(actual), "--diff", str(actual)]) == 2
    assert actual.read_text(encoding="utf-8") == "unchanged"
