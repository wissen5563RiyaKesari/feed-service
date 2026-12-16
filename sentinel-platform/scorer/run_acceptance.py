"""Run acceptance checks against saved exports, reporting skips explicitly."""

import argparse
from pathlib import Path
import subprocess
import sys

from lib.checks import OUT, ROOT


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=("AT-1", "AT-2", "AT-3", "AT-4", "AT-5", "AT-6", "AT-7", "AT-9"))
    parser.add_argument("--with-volume", action="store_true")
    parser.add_argument("--allow-skip", action="store_true")
    parser.add_argument("--input-dir", type=Path, default=OUT)
    parser.add_argument("--output-dir", type=Path, default=OUT)
    parser.add_argument("--queries-dir", type=Path, default=ROOT.parent / "sentinel-store" / "queries")
    parser.add_argument("--db", choices=("oracle", "postgres"))
    args = parser.parse_args(argv)
    data = args.input_dir
    out = args.output_dir
    commands = {
        "AT-1": [("check_outcomes.py", [data / "outcomes.csv", "--diff", out / "diff_outcomes.csv"], [data / "outcomes.csv"])],
        "AT-2": [("check_state.py", ["--stage", "initial", "--input", data / "state_initial.csv"], [data / "state_initial.csv"])],
        "AT-3": [("check_hospital.py", ["--stage", "opened", "--input", data / "hospital_opened.csv"], [data / "hospital_opened.csv"])],
        "AT-5": [("check_dual_run.py", ["--kafka", data / "state_initial.csv", "--dual", data / "state_dual.csv"], [data / "state_initial.csv", data / "state_dual.csv"])],
        "AT-4": [("check_hospital.py", ["--stage", "worked", "--input", data / "hospital_worked.csv"], [data / "hospital_worked.csv"]),
                 ("check_state.py", ["--stage", "after", "--input", data / "state_after.csv"], [data / "state_after.csv"])],
        "AT-6": [("check_idempotency.py", ["--before", data / "before.json", "--after", data / "after.json",
                                             "--new-outcomes", data / "new_outcomes.csv"],
                   [data / "before.json", data / "after.json", data / "new_outcomes.csv"])],
        "AT-9": [("check_queries.py", ["--queries-dir", args.queries_dir] + (["--db", args.db] if args.db else []),
                  [args.queries_dir / "queries.json"])],
        "AT-7": [("check_volume.py", ["--input", data / "volume_outcomes.csv", "--start", data / "volume_start.txt"],
                  [data / "volume_outcomes.csv", data / "volume_start.txt"])],
    }
    selected = [args.only] if args.only else [name for name in commands if name != "AT-7" or args.with_volume]
    report_path = out / "report.md"
    inputs = [path for group in commands.values() for _, _, paths in group for path in paths]
    if report_path.resolve() in {path.resolve() for path in inputs}:
        print("ERROR: report would overwrite an input", file=sys.stderr)
        return 2
    results = []
    try:
        for test in selected:
            missing = [str(path) for _, _, paths in commands[test] for path in paths if not path.is_file()]
            if missing:
                results.append((test, "SKIP", f"Missing: {', '.join(missing)}"))
                continue
            outcomes = []
            for script, parameters, _ in commands[test]:
                extra = [] if script == "check_outcomes.py" else ["--output-dir", out]
                result = subprocess.run([sys.executable, str(ROOT / "scorer" / script),
                                         *map(str, parameters + extra)], capture_output=True, text=True,
                                        encoding="utf-8", errors="replace")
                outcomes.append(result)
            status = "ERROR" if any(r.returncode not in (0, 1) for r in outcomes) else (
                "FAIL" if any(r.returncode == 1 for r in outcomes) else "PASS")
            detail = " | ".join((r.stderr.strip().splitlines() or r.stdout.strip().splitlines() or ["no output"])[0]
                                for r in outcomes)
            results.append((test, status, detail))
        out.mkdir(parents=True, exist_ok=True)
        lines = ["| Test | Result | Detail |", "|---|---|---|"]
        for name, status, detail in results:
            clean = detail.replace("|", "\\|").replace("\n", " ")
            lines.append(f"| {name} | {status} | {clean} |")
        rendered = "\n".join(lines) + "\n"
        report_path.write_text(rendered, encoding="utf-8")
        print(rendered, end="")
        return 1 if any(status in ("FAIL", "ERROR") or (status == "SKIP" and not args.allow_skip)
                        for _, status, _ in results) else 0
    except (OSError, UnicodeError) as exc:
        print(f"ERROR: acceptance runner failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
