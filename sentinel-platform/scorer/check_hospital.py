"""Compare opened or worked Hospital cases with the expected manifest."""

import argparse
from pathlib import Path
from lib.checks import EXPECTED, OUT, compare, load_csv, report, run_checked

KEYS = ("messageId", "recordIndex")
EXPECTED_FIELDS = (*KEYS, "failureClass", "reasonCode", "expectedCaseState", "expectedReplayOutcome")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("opened", "worked"), required=True)
    parser.add_argument("--input", type=Path, default=OUT / "hospital.csv")
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args(argv)
    expected_path = EXPECTED / "expected_hospital_cases.csv"
    fields = ("failureClass", "reasonCode")
    if args.stage == "worked":
        fields += ("caseState", "replayOutcome")

    def check():
        actual = load_csv(args.input, (*KEYS, *fields), KEYS)
        expected = load_csv(expected_path, EXPECTED_FIELDS, KEYS)
        if len(expected) != 37:
            raise ValueError(f"Expected manifest has {len(expected)} cases, not 37")
        states = [row["expectedCaseState"] for row in expected.values()]
        if states.count("REPLAYED") != 26 or states.count("DISCARDED") != 11:
            raise ValueError("Hospital manifest must contain 26 replayed and 11 discarded cases")
        for row in expected.values():
            row["caseState"] = row["expectedCaseState"]
            row["replayOutcome"] = row["expectedReplayOutcome"]
        differences = compare(actual, expected, fields)
        return report("AT3" if args.stage == "opened" else "AT4_hospital",
                      differences, len(actual), len(expected),
                      args.output_dir, [args.input, expected_path])
    return run_checked(check)


if __name__ == "__main__":
    raise SystemExit(main())
