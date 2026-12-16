# Project Sentinel: Implementation Context (consolidated)

Read this first in any implementation session. It condenses four sources and records where they disagree.

| Source | Path |
|---|---|
| BRD (Net Practice Brief, 9 Nov 2026) | `D:\Projects\sentinel\docs\Project Sentinel – Net Practice Brief.docx` (text extract: [brd_extracted.md](./brd_extracted.md)) |
| Mock data pack | `D:\Projects\sentinel-mock-data-pack\sentinel-pack\` |
| HLD | [Project_Sentinel_HLD.md](./Project_Sentinel_HLD.md) (also `.html`, `Sentinel_Plan.xlsx`) |
| LLD, platform repo | `D:\Projects\sentinel\sentinel-platform\docs\LLD_sentinel-platform.md` |

Precedence when they conflict: BRD > pack (actual files) > HLD > LLD. HLD/LLD are Claude-generated drafts.

## 1. What is being built

Fictional Meridian Capital Markets. Two-week practice build (demo day 10, first score run day 5, freeze day 8). Three deliverables:
1. **Feed platform**: Kafka consumers per model topic, central 12-check validator, minimal workflow engine (`CONTROL_EVENT`), and a converter of legacy files to envelopes (dual run).
2. **Star-schema store**: typed fact/dim/detail/child/extra tables, no CLOB/BLOB, accepted and rejected records both queryable, six required queries.
3. **Hospital**: case lifecycle (Spring State Machine), retry/DLQ, referential wait, replay/discard, audit, alerts, Angular console.

Out of scope: security hardening, tuning beyond volume test, design-system migration, auth beyond stubbed `X-User` header, production deploy. No cloud; no client data.

Stack: Java 17, Spring Boot 3.3, Spring Kafka, Spring State Machine, Liquibase, Kafka 3.7 KRaft (5 topics x 3 partitions), Oracle 23 Free (user `sentinel`; PostgreSQL 16 allowed, keep SQL portable), Angular 19, Mailpit, JUnit 5, Mockito, Testcontainers, Playwright.

Ground rules: record AI use in every PR, human review on every change; unclear spec => log a question and decide with practice lead.

## 2. Sources, models, topics

| Source | Workflow | Model | Legacy format | Topic |
|---|---|---|---|---|
| LedgerOne | PNL_SIGNOFF | M-SIGN | JSON, 1 file/day | `sentinel.feed.sign` |
| TradeFix | TRADE_AMEND | M-SIGN | CSV UTF-16 LE BOM, `;`, decimal comma, 40 cols | `sentinel.feed.sign` |
| WatchTower | COMMS_ALERT | M-ALERT | XML | `sentinel.feed.alert` |
| LimitGuard | MANDATE_BREACH | M-BREACH | 3 CSVs (rates/equity/credit, different layouts) + context XML | `sentinel.feed.breach` |

Other topics: `sentinel.feed.retry`, `sentinel.feed.dlq`. Valid (model, workflow) pairs: M-SIGN/PNL_SIGNOFF, M-SIGN/TRADE_AMEND, M-ALERT/COMMS_ALERT, M-BREACH/MANDATE_BREACH.

## 3. Envelope contract v1.0

Schema: `contract/sentinel-envelope-v1.0.schema.json` (draft 2020-12). `x-model-mandatory` maps modelCode to `$defs/sign|alert|breach`; apply the block named by `header.modelCode` to every record.

- **header** (all 8 required, no extra keys): modelCode, workflowCode, sourceSystem (LEDGERONE|TRADEFIX|WATCHTOWER|LIMITGUARD), messageId (<=100, idempotency token), generatedAt, businessDate, contractVersion (const "1.0"), recordCount (>=1).
- **common** (required): eventKey (1..64), action (CREATE|UPDATE|CLOSE), eventDate, status (<=50), lastModified; optional priority (Low|Medium|High|Critical), comments (<=1000).
- **mandatory M-SIGN**: controlType (SIGN_OFF|CANCEL|AMEND), bookOrGroup (<=50), businessLine (RATES|FX|EQUITY|CREDIT|COMMODITIES), ownerUid (`^u[0-9]{5}$`), ownerName (<=200), region (EMEA|AMER|APAC); optional notionalEur (required for CANCEL/AMEND by RULE_SIGN_02), currency (`^[A-Z]{3}$`).
- **mandatory M-ALERT**: alertType (COMMS|TRADE|CONDUCT), subjectIds (uid[], minItems 1), escalatedTo (<=50), reviewerUid, policyCode (`^POL-[0-9]{3}$`).
- **mandatory M-BREACH**: deskFamily (RATES|EQUITY|CREDIT), breachType (NOTIONAL|VAR|TENOR|COUNTERPARTY), bookCode (<=20), breachValue, limitValue, strategyOwnerUid, isTechnical (bool, protected after creation); currency optional (required for RATES by RULE_BREACH_02).
- **extra**: free-form object (tradeRef, hodName, channel, context.limits[]...).
- Kafka key = first record's `eventKey`. Headers: `sourceSystem`, `contractVersion`; replay adds `replayed-from: <case id>`. One consumer group per model topic; manual ack after DB commit.

## 4. The 12 ordered checks (stop at first failure)

| # | Check | Reason code | Result |
|---|---|---|---|
| 1 | Valid JSON, header complete, recordCount matches | `ENV_NOT_JSON`, `ENV_INVALID` | whole message -> Hospital |
| 2 | contractVersion == 1.0 | `CONTRACT_UNSUPPORTED` | whole message -> Hospital |
| 3 | Model/workflow pair known | `MODEL_WORKFLOW_MISMATCH` | whole message -> Hospital |
| 4 | messageId unseen | `DUPLICATE_DELIVERY_IGNORED` | ignore + log |
| 5 | Schema | `SCHEMA_MISSING:<path>`, `SCHEMA_ENUM:<path>`, `SCHEMA_EMPTY:<path>`, `SCHEMA_LENGTH:<path>` | record -> Hospital |
| 6 | eventKey once per message | `DUP_KEY_IN_MESSAGE` (second record) | record -> Hospital |
| 7 | Source rules | `RULE_SIGN_01..03`, `RULE_ALERT_01`, `RULE_BREACH_01..02` | record -> Hospital |
| 8 | CREATE on existing key | `CREATE_EXISTING_IGNORED` | ignore + log |
| 9 | UPDATE/CLOSE on unknown key | `NO_OPEN_EVENT` | Hospital, BUSINESS_RULE |
| 10 | lastModified not newer than stored | `STALE_IGNORED` | ignore + log |
| 11 | Change to closed event | `EVENT_CLOSED` | Hospital, BUSINESS_RULE |
| 12 | owner/reviewer/strategyOwner in directory | `UNKNOWN_UID:<field>` | Hospital, REFERENTIAL (waiting) |

Source rules: SIGN_01 PNL_SIGNOFF controlType must be SIGN_OFF; SIGN_02 TRADE_AMEND CANCEL/AMEND needs notionalEur; SIGN_03 notionalEur >= 0; ALERT_01 never escalatedTo HR; BREACH_01 breachValue > limitValue; BREACH_02 RATES needs currency.

Ordering subtleties: closed event + unknown user => `EVENT_CLOSED` (11 before 12); stale update on closed event => `STALE_IGNORED` (10 before 11).

Record actions on CONTROL_EVENT: CREATE (v1, status from record); UPDATE (new version; for MANDATE_BREACH a changed `isTechnical` is ignored, update still accepted, reason `PROTECTED_FIELD_IGNORED:isTechnical` stored on the ACCEPTED outcome row); CLOSE (final version; event closed, no further changes).

Failure classes: VALIDATION (checks 1-7; fact row with `VALIDATION_FLAG=0`, DLQ copy with sidecar, case), BUSINESS_RULE (9, 11), REFERENTIAL (12; auto-replay when directory gains person), TRANSIENT (`TRANSIENT_RETRIES_EXHAUSTED`; backoff 2/5/10/20/40 s via `sentinel.feed.retry`; case only after 5th failure).

One DB transaction per record: OUTCOME_LOG + star rows + CONTROL_EVENT + any Hospital case. Offset commit only after DB commit. `FACT_EXTRA_FIELD` write failure must never block the record.

## 5. Data model (Spec C)

Liquibase-created, no CLOB/BLOB. Raw record written to `archive/<topic>/<yyyy>/<mm>/<messageId>_rec<n>.json`; path in `RAW_FILE_PATH`.

- `FACT_FEED_RECORD`: MESSAGE_ID, RECORD_INDEX, EVENT_KEY, VERSION_NO, IS_LATEST, dim keys, STATUS, COMMENTS, LAST_MODIFIED, RECEIVED_TS, VALIDATION_FLAG, REASON_CODE, KAFKA_TOPIC, PARTITION_OFFSET, RAW_FILE_PATH; unique (MESSAGE_ID, RECORD_INDEX, VERSION_NO).
- `DIM_MODEL/WORKFLOW/SOURCE/ACTION/PRIORITY/CONTRACT_VERSION/DATE` (idempotent loads), `DIM_PERSON` (uid, name, desk, region, active).
- `DTL_SIGN/ALERT/BREACH` (1:1), `CHILD_ALERT_SUBJECT`, `CHILD_BREACH_LIMIT`, `FACT_EXTRA_FIELD` (VALUE_STR <=4000 / VALUE_NUM / VALUE_DATE).
- `CONTROL_EVENT` (PK EVENT_KEY; status, owner, version, lastModified, closed), `OUTCOME_LOG`, `PROCESSED_MESSAGE` (PK MESSAGE_ID), `HOSPITAL_CASE`, `HOSPITAL_CASE_EVENT`.
- Indexes: (EVENT_KEY, IS_LATEST); (WORKFLOW, BUSINESS_DATE); (VALIDATION_FLAG, RECEIVED_TS). Monthly partitioning if supported; say in demo whether used.
- Required views (LLD, owned by store): `V_OUTCOME_EXPORT` (messageId, recordIndex, eventKey, outcome, reasonCode, createdTs), `V_STATE_EXPORT` (eventKey, workflowCode, status, closed "True"/"False", versions, lastModified), `V_HOSPITAL_EXPORT` (messageId, recordIndex, eventKey, failureClass, reasonCode, caseState, replayOutcome); `OUTCOME_LOG.CREATED_TS` column.
- Six queries: Q1 rejected records per source/day with reasons; Q2 all versions of an event oldest first; Q3 open TRADE_AMEND > EUR 1m notional by business line; Q4 alerts naming a person as subject; Q5 breaches per deskFamily where breachValue > limitValue by >25%; Q6 daily per-source received/accepted/rejected/waiting-in-Hospital.

Outcome names (10): ACCEPTED_CREATE, ACCEPTED_UPDATE, ACCEPTED_CLOSE, REJECT_VALIDATION, REJECT_BUSINESS_RULE, REJECT_ENVELOPE, REFERENTIAL_WAIT, DUPLICATE_DELIVERY_IGNORED, STALE_IGNORED, CREATE_EXISTING_IGNORED. Export `recordIndex` is `*` for whole-message outcomes; unparseable line uses messageId `UNPARSEABLE`.

## 6. Hospital and console

- States: NEW -> IN_REVIEW -> FIXED -> REPLAYED; NEW/IN_REVIEW -> DISCARDED; failed replay: FIXED -> IN_REVIEW. All other transitions rejected. REFERENTIAL cases wait and are replayed by the system.
- Replay: edited payload else archived original; re-validate (block "replay as is" if error recurs); publish to the original topic with `replayed-from`; HLD wraps it in a fresh single-record envelope `<orig>-REPLAY-<caseId>-<attempt>`, recordCount 1 (reusing messageId would hit check 4).
- Discard: reason >= 10 chars; keep original and edited payloads; fact rows stay.
- Alerts to Mailpit (SMTP 1025, UI 8025): first case of day per source; 18:00 digest (open cases, top reason codes).
- Console (Angular 19, Administration > Data quality > Hospital; `X-User` stub, only TRIAGE group may act): Case list (tiles open/in review/replayed today/discarded today/DLQ depth; filters state/source/workflow/class/date; search event key/message id; columns; newest first; paginated; CSV export), Case detail (actions start review, assign, edit payload, replay, discard, download original; panels metadata, itemised errors, original vs editable payload, business fields, audit trail), Monitoring (reject rate per source, cases by state, lag per topic). Presentational components separate from data services; keyboard access and visible focus.

## 7. Mock data pack facts

Pack root: `D:\Projects\sentinel-mock-data-pack\sentinel-pack\`.

- `contract/` schema, `field_dictionary.csv`, `validation_rules.csv` (rule ids V1-V6, RULE_*, A1-A4, R1, P1, T1).
- `reference/directory_users.csv` (400; uid,name,desk,region,active), `directory_users_late.csv` (8 late users).
- `kafka/sentinel.feed.{sign,alert,breach}.jsonl`: 60 messages (29/18/13), 1,257 records, one message per line, publish in file order.
- `legacy/<source>/` for 2, 3, 4 Nov 2026; each day's file is the cumulative current state (TradeFix 127/254/380 rows; LedgerOne 19/36/54; WatchTower 25/50/75). LimitGuard: rates CSV (`BREACH_ID,BOOK,BREACH_TYPE,CCY,BREACH_VALUE,LIMIT_VALUE,OWNER_UID,TECHNICAL,STATUS,FIRST_SEEN,LAST_MODIFIED`), equity CSV (`ID,BOOK_CODE,TYPE,BREACH_AMT,LIMIT_AMT,STRATEGY_OWNER,IS_TECH,STATE,FIRST_DATE,UPDATED`), credit CSV (`BreachRef,Book,BreachKind,Exposure,Limit,Owner,Technical(Y/N),Status,Opened,Modified`; `Modified` has no timezone), context XML (`breach/@id` -> `limit name/riskType/level/ccy`).
  - TradeFix columns: `EVENT_ID;EVENT_TYPE;PORTFOLIO;BUSINESS_LINE;OWNER_UID;OWNER_NAME;REGION;NOTIONAL_EUR;CCY;STATUS;CREATED_DT;LAST_MODIFIED;TRADE_REF;HOD_NAME;COMMENT;RESERVED_01..25`.
  - LedgerOne JSON: `groups[]` with `workflowInstanceKey, signOffGroup, globalBusinessLine, signOffUser{uid,name}, region, state, lastUpdate, comment`.
  - WatchTower XML: `<alert id>` with `type, subjects/subject@id, escalatedTo, reviewer@uid, policy, status, raisedOn, lastModified, channel, comment`.
- `expected/`: `expected_outcomes.csv` (1,205 rows; key messageId+recordIndex), `expected_final_state_initial.csv` (619 events), `expected_final_state_after_hospital.csv` (645), `expected_hospital_cases.csv` (37; columns operatorAction, fieldToFix, correctedValue (JSON literal), expectedCaseState, expectedReplayOutcome), `expected_dual_run_differences.csv` (27; cols eventKey, workflowCode, legacyStatus, kafkaStatus, reason), `summary.json`.
- `tools/`: `publish.py` (kafka-python-ng; default bootstrap **127.0.0.1:9092** (use `127.0.0.1`, not `localhost`: on Windows `localhost` goes to IPv6 first and kafka-python silently drops messages while still printing "published N"); unparseable lines sent raw with key `poison`; acks=all, linger 5 ms; `--rate` default 10 msg/s), `gen_volume.py` (seed 7, run from pack root; 50,000 records, 500/msg, messageIds `TRADEFIX-VOL-nnnnnn`, keys `TV-6xxxxxxx`, all valid CREATE), `check_outcomes.py` (prints `N/M match · B mismatches · X unexpected rows`; always exits 0; checks only outcome and reasonCode).
- `docker-compose.yml` (**modified from the original pack**): Kafka 3.7 with `HOST` listener on **host port 9092** (advertised `127.0.0.1:9092`) and `INTERNAL` `kafka:29092` for containers; Kafka healthcheck, `kafka-init` and Kafka UI wait on it (no `sleep 10`); `kafka-init` creates 5 topics; Kafka UI `:8085`, Oracle `gvenzl/oracle-free:23.5-slim` `:1521` (app user `sentinel`/`sentinel`, admin `system`/`sentinel_admin`), Mailpit `:8025/:1025`. Original pack used host 29092; changed to match the HLD. Verified: topics created and `publish.py` delivered 18 messages.

### Expected initial outcomes

ACCEPTED_CREATE 619, ACCEPTED_CLOSE 281, ACCEPTED_UPDATE 265, REJECT_VALIDATION 25, REFERENTIAL_WAIT 6 (4 ownerUid, 2 reviewerUid), REJECT_ENVELOPE 4, REJECT_BUSINESS_RULE 2, DUPLICATE_DELIVERY_IGNORED / STALE_IGNORED / CREATE_EXISTING_IGNORED 1 each. 4 accepted rows (3 update + 1 close, LimitGuard) carry `PROTECTED_FIELD_IGNORED:isTechnical`; the scorer compares reason codes on accepted rows too.

### Scenario catalogue (where to find each defect)

| Scenario | Location | Expected |
|---|---|---|
| Unparseable JSON | alert feed, one line | `REJECT_ENVELOPE` `ENV_NOT_JSON` (messageId `UNPARSEABLE`) |
| Wrong record count | `LIMITGUARD-20261104-900001` (declares 99, has 3) | `ENV_INVALID` |
| Unsupported version | `WATCHTOWER-20261104-900002` | `CONTRACT_UNSUPPORTED` |
| Model/workflow mismatch | `LEDGERONE-20261104-900003` | `MODEL_WORKFLOW_MISMATCH` |
| Redelivery | `TRADEFIX-20261102-000003` twice | `DUPLICATE_DELIVERY_IGNORED` |
| Stale update | `TF-45990028` in `TRADEFIX-20261104-000018` | `STALE_IGNORED` |
| Re-sent CREATE | `LO-G1466-20261102` in `LEDGERONE-20261104-000008` | `CREATE_EXISTING_IGNORED` |
| Closed event change | `WT-300102` (`WATCHTOWER-20261104-000016#0`) | `EVENT_CLOSED` -> discard |
| Unknown event update | `TF-99999999` (`TRADEFIX-20261104-000019#0`) | `NO_OPEN_EVENT` -> discard |
| Duplicate key | `WT-300179` in `WATCHTOWER-20261103-000005#10` | `DUP_KEY_IN_MESSAGE` -> discard |
| Over-long key | `TF-45991804-XXXX...` | `SCHEMA_LENGTH:common.eventKey` -> discard |
| Referential waits | 6 records | `UNKNOWN_UID:ownerUid|reviewerUid` |
| RULE_BREACH_01 | `LG-CR-700264`, `700493`, `700454` (all credit) | discard |

### Hospital manifest (37)

- `EDIT_THEN_REPLAY` 20: notionalEur (6 incl. RULE_SIGN_02/03), region (3), deskFamily (2), escalatedTo=`"COMPLIANCE"` (3), subjectIds (2), currency=`"EUR"` (2), ownerUid (2). All end REPLAYED / ACCEPTED_CREATE.
- `LOAD_LATE_USERS_THEN_REPLAY` 6: load `directory_users_late.csv` once; system auto-replays; poll to REPLAYED.
- `DISCARD_WITH_REASON` 11: 3 RULE_BREACH_01, 4 envelope-level (ENV_NOT_JSON, ENV_INVALID, CONTRACT_UNSUPPORTED, MODEL_WORKFLOW_MISMATCH), over-long key, DUP_KEY, NO_OPEN_EVENT, EVENT_CLOSED.
- `fieldToFix` is a dotted path (e.g. `mandatory.ownerUid`); `correctedValue` must be parsed as a JSON literal.
- Result: 26 REPLAYED + 11 DISCARDED; 619 -> 645 events.

## 8. Converter / dual run

- Mappings: LedgerOne `workflowInstanceKey`->eventKey, `signOffGroup`->bookOrGroup, `globalBusinessLine`->businessLine, `signOffUser`->ownerUid/ownerName, `state`->status, `lastUpdate`->lastModified, `comment`->comments, controlType fixed `SIGN_OFF`. TradeFix: decode UTF-16 LE, split `;`, decimal comma, `EVENT_TYPE`->controlType, `PORTFOLIO`->bookOrGroup, `TRADE_REF`/`HOD_NAME`->extra, drop RESERVED_*. WatchTower per HLD 11.1. LimitGuard normalise three layouts, Y/N and True/False -> boolean, `Var`->`VAR`, `Open`->`OPEN`, join context XML to `extra.context.limits[]`. `priority` omitted.
- Action derivation: diff day D vs D-1. New row in non-initial status => synthesise CREATE (phase 1) then UPDATE/CLOSE (phase 2) in **different messages** (eventKey once per message); phase 2 published only after phase 1 consumed. Initial statuses PENDING (PNL_SIGNOFF), OPEN (others); closing statuses SIGNED, JUSTIFIED, CLOSED, RESOLVED.
- `lastModified` = source timestamp unchanged (ISO UTC); `messageId` = `<SOURCE>-<yyyymmdd>-CNV<phase>-<batch3>-<sha256 first 8>` deterministic; `generatedAt` fixed `<businessDate>T19:00:00Z`; batch size 50 (config).
- Only clean legacy data (D-1). Dual-run profile: own schema `sentinel_dual`, consumer group, topic suffix `.dual`. Compare on eventKey, workflowCode, status, closed, lastModified (not versions). 27 expected differences = 26 Hospital events + `TF-45991804`.

## 9. Acceptance tests

| AT | Pass when |
|---|---|
| AT-1 | publish 3 files; 1,205/1,205 outcomes match, 0 mismatches, 0 unexpected rows |
| AT-2 | CONTROL_EVENT = initial state (619) (run before Hospital work) |
| AT-3 | 37 cases match on message, record, class, reason |
| AT-4 | load late users, 20 edits, 11 discards -> 645 events; 26 REPLAYED, 11 DISCARDED |
| AT-5 | dual-run differences = 27 manifest rows (before Hospital) |
| AT-6 | republish all: only `DUPLICATE_DELIVERY_IGNORED`; no new rows/cases |
| AT-7 | 50,000 volume records all ACCEPTED_CREATE in < 10 min (report real time/hardware) |
| AT-8 | DB down 30 s mid-run: no loss; transient cases only after 5th failure |
| AT-9 | six star-schema queries correct |
| AT-10 | Playwright: find, review, edit, replay, discard; full audit trail |

NFRs: idempotency, per-event order with 3 partitions + 2 consumer instances, Micrometer counters per topic (received/accepted/rejected/retried/parked), >= 80% line coverage on new code, Sonar no blocker/critical, Testcontainers in CI, all timeouts/backoffs/batch sizes in `application.yml`.

Evaluation weights: correctness 30, Hospital+console 20, resilience+volume 15, code quality+tests 15, AI-assisted delivery 10, teamwork+questions 10. >= 80% = ready.

## 10. Planned structure (HLD 5.1 / LLD 3)

HLD layout: `contract/, feed-consumer/, store/, workflow/, hospital/, converter/, console/, tests/, docker/`. LLD repos: `sentinel-platform` (compose, scripts, scorer, Testcontainers support, Playwright, CI), `sentinel-store`, `sentinel-feed-service`, `sentinel-hospital-service`, `sentinel-console`, `sentinel-converter`, `sentinel-contract`. Currently only `D:\Projects\sentinel\docs` and `D:\Projects\sentinel\sentinel-platform\docs` exist (no code yet).

Roles: Architect, Java lead (consumer/validator/outcome log/tx), Java dev 1 (Hospital), Java dev 2 (schema/Liquibase/workflow/queries), Angular lead, Full-stack (converter), QA. LLD assumes 4 devs (D1 platform, D3 store, D4 Hospital, D5 e2e).

## 11. Open decisions and known discrepancies

| ID | Item | Status |
|---|---|---|
| D-1 | Converter emits clean data only | decided |
| D-2 | RULE_BREACH_01 handling: A park + operator discard (default); B auto-discard by SYSTEM; C ignore (breaks AT-3). Implement A with configurable suggested action `hospital.suggested-action.RULE_BREACH_01: DISCARD` | undecided |
| D-3 | converter `lastModified`/`messageId` approach (section 8) | recommended |
| Q4/R1 | Cross-partition ordering when versions of one event sit in different messages (keyed by first record only) | open; use single ordered publisher for AT-1, converter phase barriers, optional bounded wait-retry on NO_OPEN_EVENT |
| Q5 | Credit `Modified` timezone | assumed UTC |
| Q6 / LLD D-6 | Dual-run isolation via schema + group + `.dual` topic suffix | recommended |
| P3 | **AT-6 vs HLD 12.1**: HLD says do not record messageId for messages failing checks 1-3, but then a second publish reopens envelope cases and breaks AT-6. Resolution leaning: record every messageId on first sight and hash raw bytes of the unparseable line | to decide; update HLD 12.1 |
| P4 | "Fifth failure": five attempts (~37 s) vs five retries (~77 s) | configurable; confirm |
| R7 | Manifest vs spec mismatch => log as question, never hide | standing rule |

### Corrections found while reading (verify before relying on LLD)

1. **Kafka port: host is 9092 (HLD-aligned).** The original pack compose used host 29092 / internal 9092; it was changed to `HOST` 9092 / `INTERNAL` 29092 with healthchecks, and `README.md` and `tools/publish.py` were updated. Verified by running it. Found while testing: `publish.py` with `localhost` loses messages silently on Windows (IPv6), so the broker advertises `127.0.0.1:9092` and `publish.py` defaults to it; `publish.py` also never checks send results, so verify end offsets. The LLD and HLD now agree on 9092.
   Other LLD corrections made: Oracle admin is `system`/`sentinel_admin` (password, not a user); `D-6` reference is HLD `Q6`; AT-5 runbook diagram now runs the dual run before Hospital work; AT-1 export must precede Hospital replays (replay messageIds show as unexpected rows); `reset-fast.sh` must also clear the archive and reload the directory; added the check-4-after-checks-1-3 conflict with AT-6 (P3) and the directory-load gap (P12).
2. The LLD pins Windows to WSL2/Git Bash for `.sh` scripts; Python scripts run natively.
3. HLD/LLD say "volume file ~100 messages"; 50,000/500 = 100 messages (consistent).
4. Local toolchain (this machine): Java, Maven 3.9.9, Docker, Node/npm, Git present; **`python` resolves to the Microsoft Store stub (not installed)**; use `py` (Python 3.15.2 via the launcher) for pack tools (`py -m pip install kafka-python-ng`). Note 3.15 is very new, so check `kafka-python-ng` installs cleanly.
