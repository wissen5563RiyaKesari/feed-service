"""Compare your system's outcome export with the expected manifest.
Your export: a CSV with columns messageId,recordIndex,eventKey,outcome,reasonCode (recordIndex '*' for whole-message outcomes).
Usage: python tools/check_outcomes.py my_outcomes.csv [expected/expected_outcomes.csv]"""
import csv, sys
mine = {(r["messageId"], r["recordIndex"]): r for r in csv.DictReader(open(sys.argv[1]))}
exp = {(r["messageId"], r["recordIndex"]): r for r in csv.DictReader(open(sys.argv[2] if len(sys.argv) > 2 else "expected/expected_outcomes.csv"))}
ok = bad = 0
for k, e in exp.items():
    m = mine.get(k)
    if m and m["outcome"] == e["outcome"] and m.get("reasonCode", "") == e["reasonCode"]: ok += 1
    else:
        bad += 1
        if bad <= 25: print("MISMATCH", k, "expected", e["outcome"], e["reasonCode"], "got", (m or {}).get("outcome"), (m or {}).get("reasonCode"))
extra = [k for k in mine if k not in exp]
print(f"\n{ok}/{len(exp)} match · {bad} mismatches · {len(extra)} unexpected rows")
