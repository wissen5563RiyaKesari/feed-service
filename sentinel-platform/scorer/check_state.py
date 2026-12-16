"""Compare initial or post-Hospital workflow state with the pack."""

import argparse
from pathlib import Path
from lib.checks import EXPECTED, OUT, compare, load_csv, report, run_checked

FIELDS = ("eventKey", "workflowCode", "status", "closed", "versions", "lastModified")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("initial", "after"), required=True)
    parser.add_argument("--input", type=Path, default=OUT / "state.csv")
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args(argv)
    expected_path = EXPECTED / ("expected_final_state_initial.csv" if args.stage == "initial"
                                else "expected_final_state_after_hospital.csv")

    def check():
        actual = load_csv(args.input, FIELDS, ("eventKey",))
        expected = load_csv(expected_path, FIELDS, ("eventKey",))
        differences = compare(actual, expected, FIELDS[1:])
        target = 619 if args.stage == "initial" else 645
        if len(expected) != target:
            raise ValueError(f"Expected manifest has {len(expected)} rows, not {target}")
        return report("AT2" if args.stage == "initial" else "AT4_state",
                      differences, len(actual), len(expected),
                      args.output_dir, [args.input, expected_path])
    return run_checked(check)


if __name__ == "__main__":
    raise SystemExit(main())
