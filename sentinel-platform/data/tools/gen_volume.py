"""Generate a large TRADE_AMEND feed for the volume test (default 50,000 records in messages of 500).
Usage: python tools/gen_volume.py --records 50000 --out kafka/volume.trade_amend.jsonl
Uses the directory in reference/directory_users.csv so every record is valid; expected outcome: all ACCEPTED_CREATE."""
import argparse, csv, json, random
a = argparse.ArgumentParser(); a.add_argument("--records", type=int, default=50000); a.add_argument("--batch", type=int, default=500)
a.add_argument("--out", default="kafka/volume.trade_amend.jsonl"); args = a.parse_args()
R = random.Random(7); users = list(csv.DictReader(open("reference/directory_users.csv")))
with open(args.out, "w", encoding="utf-8") as f:
    for b in range(0, args.records, args.batch):
        recs = []
        for i in range(b, min(b + args.batch, args.records)):
            u = R.choice(users)
            recs.append({"common": {"eventKey": f"TV-{60000000 + i}", "action": "CREATE", "eventDate": "2026-11-05", "status": "OPEN", "priority": "Medium", "lastModified": "2026-11-05T07:00:00Z", "comments": ""},
                         "mandatory": {"controlType": R.choice(["CANCEL", "AMEND"]), "bookOrGroup": f"P{R.randint(10000, 99999)}", "businessLine": u["desk"], "ownerUid": u["uid"], "ownerName": u["name"],
                                       "region": u["region"], "notionalEur": round(R.uniform(1000, 5e6), 2), "currency": "EUR"}, "extra": {"tradeRef": f"{R.randint(10**9, 2*10**9)}/1"}})
        f.write(json.dumps({"header": {"modelCode": "M-SIGN", "workflowCode": "TRADE_AMEND", "sourceSystem": "TRADEFIX", "messageId": f"TRADEFIX-VOL-{b // args.batch:06d}",
                            "generatedAt": "2026-11-05T19:00:00Z", "businessDate": "2026-11-05", "contractVersion": "1.0", "recordCount": len(recs)}, "records": recs}) + "\n")
print("written", args.out)
