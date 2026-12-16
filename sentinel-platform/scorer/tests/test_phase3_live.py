"""Opt-in live tests create and remove only named fixtures in sentinel_dual."""

import csv
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scorer"))
from lib.db import connect, settings

DB = os.environ.get("SENTINEL_TEST_DB")
pytestmark = pytest.mark.skipif(DB not in ("oracle", "postgres"),
                                reason="Set SENTINEL_TEST_DB for approved live fixture test")

TABLES = ("FACT_FEED_RECORD", "CONTROL_EVENT", "HOSPITAL_CASE", "HOSPITAL_CASE_EVENT", "OUTCOME_LOG")
VIEWS = ("V_OUTCOME_EXPORT", "V_STATE_EXPORT", "V_HOSPITAL_EXPORT")


def test_live_exports_and_query_framework(tmp_path):
    config = settings()
    created = []
    with connect(DB, "sentinel_dual", config) as conn:
        with conn.cursor() as cur:
            if DB == "oracle":
                cur.execute("SELECT object_name FROM user_objects WHERE object_type IN ('TABLE','VIEW')")
            else:
                cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()")
            existing = {row[0].upper() for row in cur}
            assert not existing.intersection(TABLES + VIEWS), "Refusing to overwrite existing database objects"
            try:
                for table in TABLES:
                    if table == "OUTCOME_LOG":
                        date_type = "TIMESTAMP WITH TIME ZONE" if DB == "oracle" else "TIMESTAMPTZ"
                        suffix = f" (message_id VARCHAR(100), record_index VARCHAR(10), outcome VARCHAR(100), created_ts {date_type})"
                    else:
                        suffix = " (versions INTEGER)" if table == "CONTROL_EVENT" else " (id INTEGER)"
                    cur.execute(f"CREATE TABLE {table}{suffix}")
                    created.append(("TABLE", table))
                for table in TABLES:
                    if table != "OUTCOME_LOG":
                        cur.execute(f"INSERT INTO {table} VALUES (1)")
                ts = ("TO_TIMESTAMP_TZ('2026-11-02 11:40:38 +03:00','YYYY-MM-DD HH24:MI:SS TZH:TZM')"
                      if DB == "oracle" else "TIMESTAMPTZ '2026-11-02 11:40:38+03'")
                source = " FROM DUAL" if DB == "oracle" else ""
                cur.execute(f"INSERT INTO OUTCOME_LOG VALUES ('m', '*', 'ACCEPTED_CREATE', {ts})")
                queries = {
                    "V_OUTCOME_EXPORT": "SELECT message_id, record_index, 'k' AS event_key, outcome, '' AS reason_code, created_ts FROM OUTCOME_LOG",
                    "V_STATE_EXPORT": f"SELECT 'k' AS event_key, 'flow' AS workflow_code, 'OPEN' AS status, 'False' AS closed, 1 AS versions, {ts} AS last_modified{source}",
                    "V_HOSPITAL_EXPORT": f"SELECT 'm' AS message_id, '*' AS record_index, 'k' AS event_key, 'VALIDATION' AS failure_class, 'code' AS reason_code, 'NEW' AS case_state, '' AS replay_outcome{source}",
                }
                for view, query in queries.items():
                    cur.execute(f"CREATE VIEW {view} AS {query}")
                    created.append(("VIEW", view))
                conn.commit()
                if DB == "oracle":
                    time.sleep(2)
                before = tmp_path / "before.json"
                output = tmp_path / "export"
                result = subprocess.run([sys.executable, str(ROOT / "scorer/check_idempotency.py"),
                                         "--db", DB, "--schema", "sentinel_dual",
                                         "--output-dir", str(output), "--snapshot", str(before)],
                                        capture_output=True, text=True)
                assert result.returncode == 0, result.stderr
                with (output / "state.csv").open(newline="", encoding="utf-8") as stream:
                    row = next(csv.DictReader(stream))
                assert row["closed"] == "False"
                assert row["lastModified"] in ("2026-11-02T08:40:38Z", "2026-11-02T08:40:38.000000000Z")
                with (output / "outcomes.csv").open(newline="", encoding="utf-8") as stream:
                    assert next(csv.DictReader(stream))["recordIndex"] == "*"
                assert json.loads(before.read_text(encoding="utf-8"))["outcome_log"] == 1
                later = ("TO_TIMESTAMP_TZ('2026-11-02 11:41:38 +03:00','YYYY-MM-DD HH24:MI:SS TZH:TZM')"
                         if DB == "oracle" else "TIMESTAMPTZ '2026-11-02 11:41:38+03'")
                cur.execute(f"INSERT INTO OUTCOME_LOG VALUES ('m', '*', 'DUPLICATE_DELIVERY_IGNORED', {later})")
                conn.commit()
                result = subprocess.run([sys.executable, str(ROOT / "scorer/check_idempotency.py"),
                                         "--db", DB, "--schema", "sentinel_dual",
                                         "--compare", str(before), "--output-dir", str(output)],
                                        capture_output=True, text=True)
                assert result.returncode == 0, result.stderr + result.stdout
                fixtures = tmp_path / "queries"
                fixtures.mkdir()
                entries = []
                for i in range(6):
                    (fixtures / f"q{i}.sql").write_text("SELECT COUNT(*) AS result FROM FACT_FEED_RECORD", encoding="utf-8")
                    (fixtures / f"q{i}.csv").write_text("result\n1\n", encoding="utf-8")
                    entries.append({"name": f"q{i}", "sql": f"q{i}.sql", "expected": f"q{i}.csv"})
                (fixtures / "queries.json").write_text(json.dumps(entries), encoding="utf-8")
                result = subprocess.run([sys.executable, str(ROOT / "scorer/check_queries.py"),
                                         "--db", DB, "--schema", "sentinel_dual",
                                         "--queries-dir", str(fixtures), "--output-dir", str(output)],
                                        capture_output=True, text=True)
                assert result.returncode == 0, result.stderr
            finally:
                for kind, name in reversed(created):
                    cur.execute(f"DROP {kind} {name}")
                conn.commit()
