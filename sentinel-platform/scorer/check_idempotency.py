"""Compare saved pre/post snapshots and newly exported outcomes for AT-6."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
from lib.checks import OUT, load_csv, normalize, report, run_checked

STABLE = ("fact_feed_record", "control_event", "control_event_versions",
          "hospital_case", "hospital_case_event")


def snapshot(path):
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: snapshot must be an object")
    for key in (*STABLE, "outcome_log"):
        if type(data.get(key)) is not int or data[key] < 0:
            raise ValueError(f"{path}: {key} must be a non-negative integer")
    if not isinstance(data.get("latest_created_ts"), str):
        raise ValueError(f"{path}: latest_created_ts must be a timestamp")
    normalize("createdTs", data["latest_created_ts"])
    return data


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path)
    parser.add_argument("--after", type=Path)
    parser.add_argument("--new-outcomes", type=Path)
    parser.add_argument("--snapshot", type=Path)
    parser.add_argument("--compare", type=Path)
    parser.add_argument("--db", choices=("oracle", "postgres"))
    parser.add_argument("--schema", choices=("sentinel", "sentinel_dual"), default="sentinel")
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args(argv)
    if args.snapshot and (args.compare or args.before or args.after or args.new_outcomes):
        parser.error("--snapshot cannot be combined with comparison inputs")
    if args.compare and (args.before or args.after or args.new_outcomes):
        parser.error("--compare cannot be combined with file comparison inputs")
    if not args.snapshot and not args.compare and not (args.before and args.after and args.new_outcomes):
        parser.error("Provide --snapshot, --compare, or all three file comparison inputs")

    def check():
        if args.snapshot or args.compare:
            if args.snapshot and args.snapshot.exists():
                raise ValueError(f"Snapshot already exists: {args.snapshot}")
            exporter = Path(__file__).with_name("export_db.py")
            after_path = args.snapshot if args.snapshot else args.output_dir / "idempotency_after.json"
            command = [sys.executable, str(exporter), "--schema", args.schema,
                       "--output-dir", str(args.output_dir), "--snapshot", str(after_path)]
            if args.db:
                command.extend(["--db", args.db])
            if args.compare:
                command.extend(["--since-snapshot", str(args.compare)])
            result = subprocess.run(command, check=False)
            if result.returncode:
                return 2
            if args.snapshot:
                return 0
            args.before, args.after, args.new_outcomes = (
                args.compare, after_path, args.output_dir / "new_outcomes.csv")
        before, after = snapshot(args.before), snapshot(args.after)
        rows = load_csv(args.new_outcomes, ("messageId", "recordIndex", "outcome", "createdTs"),
                        ("messageId", "recordIndex"), allow_empty=True, allow_duplicate_keys=True)
        start = normalize("createdTs", before["latest_created_ts"])
        latest = normalize("createdTs", after["latest_created_ts"])
        differences = []
        for field in STABLE:
            if before[field] != after[field]:
                differences.append(((field,), "count", str(before[field]), str(after[field])))
        count = after["outcome_log"] - before["outcome_log"]
        if count <= 0 or count != len(rows):
            differences.append((("outcome_log",), "new row count", str(count), str(len(rows))))
        dates = []
        for key, row in rows.items():
            timestamp = normalize("createdTs", row["createdTs"])
            dates.append(timestamp)
            if timestamp <= start:
                differences.append((key, "createdTs", "after snapshot", row["createdTs"]))
            if row["outcome"] != "DUPLICATE_DELIVERY_IGNORED":
                differences.append((key, "outcome", "DUPLICATE_DELIVERY_IGNORED", row["outcome"]))
        if dates and max(dates) != latest:
            differences.append((("outcome_log",), "latest timestamp",
                                after["latest_created_ts"], max(dates).isoformat()))
        return report("AT6", differences, len(rows), max(0, count), args.output_dir,
                      [args.before, args.after, args.new_outcomes])
    return run_checked(check)


if __name__ == "__main__":
    raise SystemExit(main())
