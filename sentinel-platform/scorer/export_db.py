"""Export scorer views and consistent idempotency snapshots."""

import argparse
import csv
import json
from pathlib import Path
import sys

import oracledb
import psycopg

from lib.checks import OUT, normalize
from lib.db import connect, fetch_view, settings

OUTCOMES = ("messageId", "recordIndex", "eventKey", "outcome", "reasonCode")
STATES = ("eventKey", "workflowCode", "status", "closed", "versions", "lastModified")
HOSPITAL = ("messageId", "recordIndex", "eventKey", "failureClass", "reasonCode", "caseState", "replayOutcome")
EVENTS = ("messageId", "recordIndex", "outcome", "createdTs")


def read_snapshot(cursor, db):
    tables = ("FACT_FEED_RECORD", "CONTROL_EVENT", "HOSPITAL_CASE", "HOSPITAL_CASE_EVENT", "OUTCOME_LOG")
    counts = {}
    for table in tables:
        cursor.execute(f"SELECT COUNT(*) FROM {table}")
        counts[table.lower()] = int(cursor.fetchone()[0])
    cursor.execute("SELECT COALESCE(SUM(versions), 0) FROM CONTROL_EVENT")
    counts["control_event_versions"] = int(cursor.fetchone()[0])
    events = fetch_view(cursor, "V_OUTCOME_EXPORT", EVENTS, db)
    timestamps = [normalize("createdTs", row[3]) for row in events]
    if not timestamps:
        raise ValueError("Cannot create idempotency snapshot without outcome timestamps")
    counts["latest_created_ts"] = max(timestamps).isoformat().replace("+00:00", "Z")
    if len(events) != counts["outcome_log"]:
        raise ValueError("Outcome view row count differs from OUTCOME_LOG")
    return counts, events


def write_csv(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", choices=("oracle", "postgres"))
    parser.add_argument("--schema", choices=("sentinel", "sentinel_dual"), default="sentinel")
    parser.add_argument("--output-dir", type=Path, default=OUT)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--since-snapshot", type=Path)
    parser.add_argument("--volume", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = settings()
        db = args.db or config.get("DB_ENGINE", "oracle")
        if args.snapshot and args.since_snapshot and args.snapshot.resolve() == args.since_snapshot.resolve():
            raise ValueError("Snapshot output cannot overwrite the baseline")
        baseline = None
        if args.since_snapshot:
            from check_idempotency import snapshot
            baseline = normalize("createdTs", snapshot(args.since_snapshot)["latest_created_ts"])
        with connect(db, args.schema, config) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SET TRANSACTION READ ONLY" if db == "oracle" else
                               "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                outputs = {
                    "outcomes.csv": (OUTCOMES, fetch_view(cursor, "V_OUTCOME_EXPORT", OUTCOMES, db)),
                    "state.csv": (STATES, fetch_view(cursor, "V_STATE_EXPORT", STATES, db)),
                    "hospital.csv": (HOSPITAL, fetch_view(cursor, "V_HOSPITAL_EXPORT", HOSPITAL, db)),
                }
                snap = None
                if args.snapshot or baseline is not None or args.volume:
                    snap, events = read_snapshot(cursor, db)
                    if baseline is not None:
                        outputs["new_outcomes.csv"] = (
                            EVENTS, [row for row in events if normalize("createdTs", row[3]) > baseline])
                    if args.volume:
                        outputs["volume_outcomes.csv"] = (
                            EVENTS, [row for row in events if row[0].startswith("TRADEFIX-VOL-")])
        args.output_dir.mkdir(parents=True, exist_ok=True)
        output_paths = [args.output_dir / name for name in outputs]
        if args.snapshot:
            output_paths.append(args.snapshot)
        if len({path.resolve() for path in output_paths}) != len(output_paths):
            raise ValueError("Export output paths must be distinct")
        if args.since_snapshot and args.since_snapshot.resolve() in {path.resolve() for path in output_paths}:
            raise ValueError("Export would overwrite the baseline snapshot")
        for name, (fields, rows) in outputs.items():
            write_csv(args.output_dir / name, fields, rows)
            print(f"{name}: {len(rows)} rows")
        if args.snapshot:
            args.snapshot.parent.mkdir(parents=True, exist_ok=True)
            args.snapshot.write_text(json.dumps(snap, indent=2) + "\n", encoding="utf-8")
        return 0
    except (OSError, UnicodeError, ValueError, KeyError, json.JSONDecodeError,
            oracledb.Error, psycopg.Error) as exc:
        print(f"ERROR: database export failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
