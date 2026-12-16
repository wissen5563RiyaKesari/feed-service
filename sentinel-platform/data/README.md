# Project Sentinel – mock data pack

Practice data for the Project Sentinel net-practice build. Everything here is fictional and generated:
no client systems, names or data. The brief (problem statement and specs) is the shared Sentinel Net Practice Brief.

## Contents

| Folder | What it holds |
|---|---|
| `contract/` | Envelope JSON Schema v1.0, field dictionary, validation rules with reason codes |
| `reference/` | People directory (400 users) and 8 "late" users that arrive later, for the referential-wait scenario |
| `legacy/` | Today's per-source files for 2–4 Nov 2026: LedgerOne JSON API dumps, TradeFix UTF-16 `;` CSV (40 columns, decimal comma), WatchTower XML, LimitGuard 3 CSV layouts + context XML |
| `kafka/` | The same business days as Kafka messages in the common envelope, one JSON message per line, per topic. Includes deliberate defects |
| `expected/` | What a correct system must produce: per-record outcomes, Hospital cases and the operator action for each, final state before and after the Hospital, and dual-run differences |
| `tools/` | `publish.py` (send a JSONL file to a topic), `gen_volume.py` (50,000-record volume feed), `check_outcomes.py` (score your outcome export) |
| `docker-compose.yml` | Kafka 3.7 (KRaft) on host :9092 with the 5 topics, Kafka UI on :8085, Oracle 23 Free on :1521 (user `sentinel` / `sentinel`), Mailpit on :8025 for alert e-mails |

## Quick start

```
docker compose up -d
pip install kafka-python-ng
python tools/publish.py kafka/sentinel.feed.breach.jsonl --topic sentinel.feed.breach
python tools/publish.py kafka/sentinel.feed.alert.jsonl  --topic sentinel.feed.alert
python tools/publish.py kafka/sentinel.feed.sign.jsonl   --topic sentinel.feed.sign
```

Publish each file in file order. Messages are keyed by `eventKey`, so per-event order is preserved per partition.
To reset, delete the database schema objects and recreate the topics (`docker compose down -v && docker compose up -d`).

## Scoring yourself

1. Export every outcome your system recorded as `messageId,recordIndex,eventKey,outcome,reasonCode`
   (`recordIndex` = `*` for whole-message outcomes; the unparseable poison line uses messageId `UNPARSEABLE`).
2. `python tools/check_outcomes.py my_outcomes.csv` must match all 1205 rows of the manifest, with 0 mismatches.
3. Work the Hospital using `expected/expected_hospital_cases.csv`: load `reference/directory_users_late.csv`, apply each
   `EDIT_THEN_REPLAY` fix, discard the rest with a reason. Your workflow table must then equal
   `expected/expected_final_state_after_hospital.csv`.
4. Run the legacy files through your converter and the same pipeline (dual run). Before the Hospital, the
   differences against the Kafka path must be exactly `expected/expected_dual_run_differences.csv`.

`expected/summary.json` has the headline counts.

Oracle not workable on your laptop (ARM, memory)? Use PostgreSQL 16 instead and note it in your demo; keep the SQL portable.
