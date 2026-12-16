"""Verify an outcome export against the pack and cross-check its scorer."""

import argparse
import csv
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ("messageId", "recordIndex", "eventKey", "outcome", "reasonCode")
SUMMARY = re.compile(r"(\d+)\s*/\s*(\d+)\s+match\s*[·|,]\s*(\d+)\s+mismatches\s*[·|,]\s*(\d+)\s+unexpected rows")


def load_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames is None or any(column not in reader.fieldnames for column in COLUMNS):
            raise ValueError(f"{path}: expected columns {', '.join(COLUMNS)}")
        if len(reader.fieldnames) != len(set(reader.fieldnames)):
            raise ValueError(f"{path}: duplicate CSV column")
        rows = {}
        for line, row in enumerate(reader, 2):
            if None in row or any(row.get(column) is None for column in COLUMNS):
                raise ValueError(f"{path}:{line}: malformed CSV row")
            key = (row["messageId"], row["recordIndex"])
            if not all(key) or key in rows:
                raise ValueError(f"{path}:{line}: empty or duplicate key {key}")
            rows[key] = row
        return rows


def compare(actual, expected):
    differences = []
    match = 0
    for key, wanted in expected.items():
        got = actual.get(key)
        if got is None:
            differences.append((key, "missing", wanted, None))
        elif any(got[c] != wanted[c] for c in COLUMNS[2:]):
            differences.append((key, "mismatch", wanted, got))
        else:
            match += 1
    for key, got in actual.items():
        if key not in expected:
            differences.append((key, "unexpected", None, got))
    return match, differences


def run_pack(actual_path, expected_path):
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    result = subprocess.run(
        [sys.executable, str(ROOT / "data/tools/check_outcomes.py"),
         str(actual_path), str(expected_path)],
        capture_output=True, text=True, encoding="utf-8", env=env,
    )
    if result.returncode:
        raise ValueError(f"Pack scorer failed: {result.stderr.strip()}")
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    summary = SUMMARY.fullmatch(lines[-1]) if lines else None
    if not summary:
        raise ValueError("Could not parse pack scorer summary")
    return tuple(map(int, summary.groups()))


def write_diff(path, differences):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("messageId", "recordIndex", "difference",
                         "expectedEventKey", "actualEventKey", "expectedOutcome",
                         "actualOutcome", "expectedReasonCode", "actualReasonCode"))
        for key, kind, expected, actual in differences:
            expected = expected or {}
            actual = actual or {}
            writer.writerow((*key, kind, expected.get("eventKey", ""), actual.get("eventKey", ""),
                             expected.get("outcome", ""), actual.get("outcome", ""),
                             expected.get("reasonCode", ""), actual.get("reasonCode", "")))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("actual", type=Path)
    parser.add_argument("--expected", type=Path, default=ROOT / "data/expected/expected_outcomes.csv")
    parser.add_argument("--diff", type=Path, default=ROOT / "out/diff_outcomes.csv")
    args = parser.parse_args(argv)
    try:
        if args.diff.resolve() in (args.actual.resolve(), args.expected.resolve()):
            raise ValueError("Diff output must not overwrite an input file")
        actual = load_rows(args.actual)
        expected = load_rows(args.expected)
        matched, differences = compare(actual, expected)
        pack = run_pack(args.actual.resolve(), args.expected.resolve())
        mismatches = sum(kind != "unexpected" for _, kind, _, _ in differences)
        unexpected = sum(kind == "unexpected" for _, kind, _, _ in differences)
        write_diff(args.diff, differences)
        print(f"{matched}/{len(expected)} match | {mismatches} mismatches | {unexpected} unexpected rows")
        for key, kind, wanted, got in differences[:25]:
            print(f"{kind}: {key} expected={wanted} actual={got}")
        if pack != (matched, len(expected), mismatches, unexpected):
            print(f"ERROR: pack scorer disagrees: {pack}", file=sys.stderr)
            return 2
        return 1 if differences else 0
    except (OSError, UnicodeError, csv.Error, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
