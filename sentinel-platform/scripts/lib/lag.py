"""Report Kafka consumer lag; optionally wait until all groups reach zero."""

import argparse
import re
import subprocess
import sys
import time


def kafka(*args, deadline=None):
    command = ["docker", "exec", "sentinel-kafka",
               "/opt/kafka/bin/kafka-consumer-groups.sh",
               "--bootstrap-server", "localhost:9092", *args]
    remaining = 30 if deadline is None else min(30, max(0.001, deadline - time.monotonic()))
    result = subprocess.run(command, capture_output=True, text=True, timeout=remaining)
    if result.returncode:
        raise RuntimeError(f"Kafka consumer groups command failed: {result.stderr.strip()}")
    return result.stdout


def lag_for_group(group, deadline=None):
    output = kafka("--describe", "--group", group, deadline=deadline)
    lines = output.splitlines()
    header = next((line.split() for line in lines if line.lstrip().startswith("GROUP ")), None)
    if not header or "LAG" not in header:
        raise RuntimeError(f"Group {group!r} has no committed offsets; lag is unknown")
    lag_index = header.index("LAG")
    total = 0
    rows = 0
    for line in lines:
        values = line.split()
        if not values or values[0] != group or values == header:
            continue
        if len(values) <= lag_index or not re.fullmatch(r"\d+", values[lag_index]):
            raise RuntimeError(f"Group {group!r} has unknown lag: {line}")
        total += int(values[lag_index])
        rows += 1
    if not rows:
        raise RuntimeError(f"Group {group!r} has no partition lag data")
    return total


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group")
    parser.add_argument("--wait-zero", action="store_true")
    parser.add_argument("--allow-empty", action="store_true")
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args(argv)
    if args.timeout <= 0:
        parser.error("--timeout must be positive")
    deadline = time.monotonic() + args.timeout
    try:
        while True:
            check_deadline = deadline if args.wait_zero else None
            groups = [args.group] if args.group else kafka("--list", deadline=check_deadline).split()
            if not groups:
                if args.allow_empty:
                    print("No consumer groups.")
                    return 0
                raise RuntimeError("No consumer groups; lag is unknown")
            lags = {group: lag_for_group(group, deadline=check_deadline) for group in groups}
            for group, lag in lags.items():
                print(f"{group}: lag {lag}", flush=True)
            if not args.wait_zero or all(lag == 0 for lag in lags.values()):
                return 0
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(f"Lag did not reach zero within {args.timeout} seconds")
            time.sleep(min(2, remaining))
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
