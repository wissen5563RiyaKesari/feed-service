"""Strict CSV parsing, normalization and reporting for acceptance checks."""

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
EXPECTED = ROOT / "data" / "expected"
OUT = ROOT / "out"


def load_csv(path, columns, keys, *, allow_empty=False, allow_duplicate_keys=False):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError(f"{path}: missing or duplicate header")
        missing = set(columns) - set(reader.fieldnames)
        if missing:
            raise ValueError(f"{path}: missing columns {', '.join(sorted(missing))}")
        rows = {}
        for line, row in enumerate(reader, 2):
            if None in row or any(row.get(col) is None for col in columns):
                raise ValueError(f"{path}:{line}: malformed row")
            key = tuple(row[col] for col in keys)
            if not all(key) or (key in rows and not allow_duplicate_keys):
                raise ValueError(f"{path}:{line}: empty or duplicate key {key}")
            if allow_duplicate_keys:
                key += (str(line),)
            rows[key] = row
        if not rows and not allow_empty:
            raise ValueError(f"{path}: no data rows")
        return rows


def normalize(field, value):
    if field == "closed":
        if value.lower() not in ("true", "false"):
            raise ValueError(f"invalid closed value {value!r}")
        return value.lower() == "true"
    if field == "versions":
        try:
            number = int(value)
        except ValueError as exc:
            raise ValueError(f"invalid versions value {value!r}") from exc
        if number < 0:
            raise ValueError(f"invalid versions value {value!r}")
        return number
    if field in ("lastModified", "createdTs"):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if parsed.utcoffset() is None:
                raise ValueError("timezone required")
            return parsed.astimezone(timezone.utc)
        except ValueError as exc:
            raise ValueError(f"invalid {field} {value!r}: {exc}") from exc
    return value


def compare(actual, expected, fields):
    differences = []
    for row in (*actual.values(), *expected.values()):
        for field in fields:
            normalize(field, row[field])
    for key in sorted(actual.keys() | expected.keys()):
        got, wanted = actual.get(key), expected.get(key)
        if got is None or wanted is None:
            differences.append((key, "missing" if got is None else "unexpected", "", ""))
            continue
        for field in fields:
            if normalize(field, got[field]) != normalize(field, wanted[field]):
                differences.append((key, field, wanted[field], got[field]))
    return differences


def report(name, differences, actual_count, expected_count, output_dir, inputs):
    diff = output_dir / f"diff_{name}.csv"
    result = output_dir / f"result_{name}.json"
    if any(path.resolve() in (diff.resolve(), result.resolve()) for path in inputs):
        raise ValueError("Output path would overwrite an input file")
    output_dir.mkdir(parents=True, exist_ok=True)
    with diff.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("key", "field", "expected", "actual"))
        for key, field, expected, actual in differences:
            writer.writerow((" / ".join(key), field, expected, actual))
    payload = {"status": "FAIL" if differences else "PASS", "actual": actual_count,
               "expected": expected_count, "differences": len(differences)}
    result.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"{name}: {payload['status']} ({actual_count}/{expected_count}; {len(differences)} differences)")
    for key, field, expected, actual in differences[:25]:
        print(f"{' / '.join(key)}: {field}: expected {expected!r}, got {actual!r}")
    return 1 if differences else 0


def run_checked(operation):
    try:
        return operation()
    except (OSError, UnicodeError, csv.Error, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
