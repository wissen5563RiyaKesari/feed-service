"""Run six store-owned query fixtures in a read-only database transaction."""

import argparse
from collections import Counter
import csv
import json
from pathlib import Path
import re
import sys

import oracledb
import psycopg

from lib.checks import OUT, ROOT, report
from lib.db import connect, format_value, settings


def fixture_path(directory, name):
    if not isinstance(name, str) or not name:
        raise ValueError("Query and expected filenames must be non-empty strings")
    root = directory.resolve()
    path = (root / name).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Fixture path escapes query directory: {name}")
    return path


def check_queries(connection, db, directory):
    config = json.loads((directory / "queries.json").read_text(encoding="utf-8"))
    if not isinstance(config, list) or len(config) != 6:
        raise ValueError("queries.json must contain exactly six query entries")
    if any(not isinstance(item, dict) for item in config):
        raise ValueError("Each query entry must be an object")
    names = [item.get("name") for item in config]
    if any(not isinstance(name, str) or not name for name in names) or len(set(names)) != 6:
        raise ValueError("Query names must be six distinct non-empty strings")
    differences = []
    with connection.cursor() as cursor:
        cursor.execute("SET TRANSACTION READ ONLY" if db == "oracle" else
                       "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        for item in config:
            name = item["name"]
            query = fixture_path(directory, item.get("sql")).read_text(encoding="utf-8").strip()
            expected_path = fixture_path(directory, item.get("expected"))
            params = item.get("params", {})
            if not isinstance(params, dict) or not query:
                raise ValueError(f"{name}: query must not be empty and params must be an object")
            if not re.match(r"^SELECT\b", query, re.IGNORECASE) or ";" in query:
                raise ValueError(f"{name}: only a single SELECT without semicolons is supported")
            with expected_path.open(encoding="utf-8-sig", newline="") as stream:
                reader = csv.reader(stream)
                expected_rows = list(reader)
            if not expected_rows or not expected_rows[0]:
                raise ValueError(f"{name}: expected CSV must have a header")
            cursor.execute(query, params)
            if cursor.description is None:
                raise ValueError(f"{name}: query did not return a result set")
            headers = [col[0] for col in cursor.description]
            if [x.lower() for x in headers] != [x.lower() for x in expected_rows[0]]:
                differences.append(((name,), "header", str(expected_rows[0]), str(headers)))
            actual = Counter(tuple(format_value(value, "") for value in row) for row in cursor)
            expected = Counter(tuple(row) for row in expected_rows[1:])
            if actual != expected:
                differences.append(((name,), "rows", str(list((expected - actual).items())),
                                    str(list((actual - expected).items()))))
    return differences


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queries-dir", type=Path, default=ROOT.parent / "sentinel-store" / "queries")
    parser.add_argument("--db", choices=("oracle", "postgres"))
    parser.add_argument("--schema", choices=("sentinel", "sentinel_dual"), default="sentinel")
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args(argv)
    try:
        config = settings()
        db = args.db or config.get("DB_ENGINE", "oracle")
        with connect(db, args.schema, config) as connection:
            differences = check_queries(connection, db, args.queries_dir)
        return report("AT9", differences, 6, 6, args.output_dir, [])
    except (OSError, UnicodeError, csv.Error, ValueError, KeyError, json.JSONDecodeError,
            oracledb.Error, psycopg.Error) as exc:
        print(f"ERROR: query check failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
