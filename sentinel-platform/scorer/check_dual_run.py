"""Compare dual-run and pre-Hospital Kafka state to the differences manifest."""

import argparse
from pathlib import Path
from lib.checks import EXPECTED, OUT, load_csv, normalize, report, run_checked

FIELDS = ("eventKey", "workflowCode", "status", "closed", "lastModified")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka", type=Path, default=OUT / "state_initial.csv")
    parser.add_argument("--dual", type=Path, default=OUT / "state_dual.csv")
    parser.add_argument("--output-dir", type=Path, default=OUT)
    args = parser.parse_args(argv)
    expected_path = EXPECTED / "expected_dual_run_differences.csv"

    def check():
        kafka = load_csv(args.kafka, FIELDS, ("eventKey",))
        dual = load_csv(args.dual, FIELDS, ("eventKey",))
        expected = load_csv(expected_path, ("eventKey", "legacyStatus", "kafkaStatus"), ("eventKey",))
        if len(expected) != 27:
            raise ValueError(f"Expected manifest has {len(expected)} differences, not 27")
        actual = {}
        for key in kafka.keys() | dual.keys():
            left, right = dual.get(key), kafka.get(key)
            if left is None or right is None or any(
                normalize(field, left[field]) != normalize(field, right[field])
                for field in ("status", "closed", "lastModified")
            ):
                actual[key] = {"legacyStatus": left["status"] if left else "(missing)",
                               "kafkaStatus": right["status"] if right else "(missing)"}
        differences = []
        for key in sorted(actual.keys() | expected.keys()):
            got, wanted = actual.get(key), expected.get(key)
            if got is None or wanted is None:
                differences.append((key, "missing" if got is None else "unexpected", "", ""))
            else:
                for field in ("legacyStatus", "kafkaStatus"):
                    if got[field] != wanted[field]:
                        differences.append((key, field, wanted[field], got[field]))
        return report("AT5", differences, len(actual), len(expected),
                      args.output_dir, [args.kafka, args.dual, expected_path])
    return run_checked(check)


if __name__ == "__main__":
    raise SystemExit(main())
