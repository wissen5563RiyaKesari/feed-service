"""Verify the volume-test outcome count and elapsed time."""

import argparse
from pathlib import Path
from lib.checks import OUT, load_csv, normalize, report, run_checked
from lib.db import settings


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=OUT / "volume_outcomes.csv")
    parser.add_argument("--start", type=Path, default=OUT / "volume_start.txt")
    parser.add_argument("--target-seconds", type=float)
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args(argv)

    def check():
        target_seconds = (args.target_seconds if args.target_seconds is not None
                          else float(settings().get("VOLUME_TARGET_SEC", "600")))
        if not 0 < target_seconds < float("inf"):
            raise ValueError("target seconds must be finite and positive")
        rows = load_csv(args.input, ("messageId", "recordIndex", "outcome", "createdTs"),
                        ("messageId", "recordIndex"))
        start = normalize("createdTs", args.start.read_text(encoding="utf-8").strip())
        volume = {key: value for key, value in rows.items() if key[0].startswith("TRADEFIX-VOL-")}
        differences = []
        if len(volume) != 50000:
            differences.append((("volume",), "count", "50000", str(len(volume))))
        for key, row in volume.items():
            if row["outcome"] != "ACCEPTED_CREATE":
                differences.append((key, "outcome", "ACCEPTED_CREATE", row["outcome"]))
        timestamps = [normalize("createdTs", row["createdTs"]) for row in volume.values()]
        if timestamps:
            if min(timestamps) < start:
                differences.append((("volume",), "timestamp", "on or after start", "before start"))
            elapsed = (max(timestamps) - start).total_seconds()
            if elapsed >= target_seconds:
                differences.append((("volume",), "elapsed seconds", f"< {target_seconds}", str(elapsed)))
        return report("AT7", differences, len(volume), 50000, args.output_dir, [args.input, args.start])
    return run_checked(check)


if __name__ == "__main__":
    raise SystemExit(main())
