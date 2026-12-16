import csv
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scorer"))
import export_db
import check_queries
from lib.db import fetch_view, format_value


class Cursor:
    def __init__(self):
        self.description = []
        self.data = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        if query.startswith("SELECT * FROM") or query.startswith('SELECT "'):
            self.description = [("MESSAGE_ID",), ("RECORD_INDEX",), ("OUTCOME",), ("CREATED_TS",)]
            self.data = [("m", "*", "DUPLICATE_DELIVERY_IGNORED",
                          datetime(2026, 1, 1, tzinfo=timezone.utc))]
        elif query.startswith("SELECT COUNT"):
            self.data = [(1,)]
        elif query.startswith("SELECT COALESCE"):
            self.data = [(3,)]
        elif query == "SELECT fixture":
            self.description = [("answer",)]
            self.data = [(42,)]
        return self

    def fetchone(self):
        return self.data[0]

    def __iter__(self):
        return iter(self.data)


class Connection:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return Cursor()


def test_view_headers_and_timezone():
    cursor = Cursor()
    assert fetch_view(cursor, "view", export_db.EVENTS) == [
        ["m", "*", "DUPLICATE_DELIVERY_IGNORED", "2026-01-01T00:00:00Z"]]
    with pytest.raises(ValueError, match="timezone-aware"):
        format_value(datetime(2026, 1, 1), "createdTs")
    with pytest.raises(ValueError, match="expected columns"):
        fetch_view(cursor, "view", ("missing",))
    assert format_value(0, "closed") == "False"
    assert format_value(1, "closed") == "True"


def test_snapshot_and_csv(tmp_path):
    snapshot, events = export_db.read_snapshot(Cursor(), "postgres")
    assert snapshot["control_event_versions"] == 3
    assert snapshot["outcome_log"] == 1
    assert snapshot["latest_created_ts"] == "2026-01-01T00:00:00Z"
    path = tmp_path / "events.csv"
    export_db.write_csv(path, export_db.EVENTS, events)
    with path.open(newline="", encoding="utf-8") as file:
        assert list(csv.reader(file))[1][1] == "*"


def test_snapshot_rejects_missing_or_inconsistent_outcomes(monkeypatch):
    monkeypatch.setattr(export_db, "fetch_view", lambda *args: [])
    with pytest.raises(ValueError, match="without outcome"):
        export_db.read_snapshot(Cursor(), "postgres")
    monkeypatch.setattr(export_db, "fetch_view", lambda *args: [
        ["m", "*", "ACCEPTED_CREATE", "2026-01-01T00:00:00Z"],
        ["n", "*", "ACCEPTED_CREATE", "2026-01-01T00:00:00Z"],
    ])
    with pytest.raises(ValueError, match="row count differs"):
        export_db.read_snapshot(Cursor(), "postgres")


def test_export_cli_consistent_outputs_and_guards(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(export_db, "settings", lambda: {"DB_ENGINE": "postgres"})
    monkeypatch.setattr(export_db, "connect", lambda *args: Connection())
    def fetch(cursor, view, fields, db):
        if fields == export_db.EVENTS:
            return [["m", "*", "DUPLICATE_DELIVERY_IGNORED", "2026-01-01T00:00:00Z"]]
        return [["value"] * len(fields)]
    monkeypatch.setattr(export_db, "fetch_view", fetch)
    baseline = tmp_path / "before.json"
    baseline.write_text(json.dumps(dict(
        fact_feed_record=1, control_event=1, control_event_versions=3,
        hospital_case=1, hospital_case_event=1, outcome_log=0,
        latest_created_ts="2025-12-31T23:59:59Z")), encoding="utf-8")
    output = tmp_path / "output"
    snapshot = tmp_path / "after.json"
    arguments = ["--output-dir", str(output), "--snapshot", str(snapshot),
                 "--since-snapshot", str(baseline), "--volume"]
    assert export_db.main(arguments) == 0
    assert json.loads(snapshot.read_text(encoding="utf-8"))["outcome_log"] == 1
    assert (output / "new_outcomes.csv").read_text(encoding="utf-8").count("DUPLICATE") == 1
    assert (output / "volume_outcomes.csv").read_text(encoding="utf-8").count("\n") == 1
    original = baseline.read_text(encoding="utf-8")
    assert export_db.main(["--snapshot", str(baseline), "--since-snapshot", str(baseline)]) == 2
    assert baseline.read_text(encoding="utf-8") == original
    assert "cannot overwrite" in capsys.readouterr().err
    monkeypatch.setattr(export_db, "connect", lambda *args: (_ for _ in ()).throw(ValueError("connection error")))
    assert export_db.main(["--output-dir", str(output)]) == 2
    assert "connection error" in capsys.readouterr().err


def test_query_fixtures_read_only_and_mismatch(tmp_path):
    entries = []
    for i in range(6):
        sql = tmp_path / f"q{i}.sql"
        sql.write_text("SELECT fixture", encoding="utf-8")
        (tmp_path / f"q{i}.csv").write_text("answer\n42\n", encoding="utf-8")
        entries.append(dict(name=f"q{i}", sql=sql.name, expected=f"q{i}.csv"))
    (tmp_path / "queries.json").write_text(json.dumps(entries), encoding="utf-8")
    assert check_queries.check_queries(Connection(), "postgres", tmp_path) == []
    (tmp_path / "q1.csv").write_text("answer\n43\n", encoding="utf-8")
    assert check_queries.check_queries(Connection(), "postgres", tmp_path)[0][0] == ("q1",)
    entries[0]["sql"] = "../outside.sql"
    (tmp_path / "queries.json").write_text(json.dumps(entries), encoding="utf-8")
    with pytest.raises(ValueError, match="escapes"):
        check_queries.check_queries(Connection(), "postgres", tmp_path)
    entries[0]["sql"] = "q0.sql"
    (tmp_path / "q0.sql").write_text("DROP TABLE FACT_FEED_RECORD", encoding="utf-8")
    (tmp_path / "queries.json").write_text(json.dumps(entries), encoding="utf-8")
    with pytest.raises(ValueError, match="single SELECT"):
        check_queries.check_queries(Connection(), "postgres", tmp_path)
