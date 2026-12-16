# Project Sentinel – Net Practice Brief
Nov 9, 2026 · @Aditya Choudhary
## 1. Purpose
Project Sentinel is a two-week practice build that mirrors the shape of the ORION package (items 1–3). The aim is a team that has already built a common-contract feed, a star-schema store and an exception Hospital once, on mock data, so it can deliver fast after onboarding.
How close it is to the real work: the same patterns and the same stack. Four sources in different formats move to one JSON envelope on Kafka with central validation. Business data lands in typed fact and dimension tables. Every failed record becomes a case that is fixed and replayed, or discarded, from a web console.
What it deliberately is not: a copy of the client's system. The bank, sources, fields and rules are fictional. No client code, documents, names or data are used, and none may be brought in.
Ground rules
- Build on your own machine with the mock data pack and Docker. No cloud services.
- Use AI assistants as you would on the real project, with a human reviewing every change. Record what AI did in each pull request.
- Work to the spec. If something is unclear, log it as a question and decide it with the practice lead, exactly as you would with a client.
- Everything is demoed on day 10 against the expected-results manifest.
## 2. The problem
Meridian Capital Markets (fictional) runs Sentinel, a platform that turns control events from front-office systems into workflows that people review, sign off or close, with evidence kept for audit.
Today four source systems each drop their own files into their own directories:
| Source | Workflow | Model | Today's format |
| LedgerOne | PNL_SIGNOFF (daily P&L sign-off) | M-SIGN | JSON dumps of a REST API, one file per day |
| TradeFix | TRADE_AMEND (trade cancels and amends) | M-SIGN | Daily CSV, UTF-16 with BOM, ; delimiter, decimal comma, 40 columns |
| WatchTower | COMMS_ALERT (surveillance alerts) | M-ALERT | Daily XML |
| LimitGuard | MANDATE_BREACH (trading-mandate breaches) | M-BREACH | Three CSVs with different layouts (rates, equity, credit) plus a context XML |

Three things hurt:
- Every source is a custom integration, each validated its own way.
- Rejected records vanish. They are kept as unreadable text, with no owner, no fix and no replay.
- Nothing can be searched or reported without parsing that text.
Meridian wants one common JSON envelope delivered over Kafka with central validation, business data in a queryable star schema, and a Hospital service with a console where every failed record is caught, fixed and replayed, or discarded with a reason.
## 3. What to build
Three deliverables, built together as one package, mirroring BNPP priorities 1–3.
| # | Deliverable | Done when |
| 1 | Feed platform: Kafka consumers per model topic, the central validator, routing into a minimal workflow engine, and a converter that turns each legacy file into envelopes (dual run) | Every row of expected_outcomes.csv matches; legacy and Kafka paths reconcile to expected_dual_run_differences.csv |
| 2 | Star-schema store: typed fact, dimension, detail, child and extra-field tables, no CLOB anywhere, accepted and rejected records alike | Every accepted and rejected record is queryable by its business fields; the six queries in section 8 run |
| 3 | Hospital: case lifecycle, retry and dead-letter handling, referential wait, replay and discard, audit trail, alerts, and a web console | Working the cases in expected_hospital_cases.csv produces expected_final_state_after_hospital.csv |

The minimal workflow engine stands in for ORION's existing pipeline: one CONTROL_EVENT table holding each event's current status, owner and version, with CREATE, UPDATE and CLOSE applied in order. Keep it simple; it is not the point of the exercise.
Out of scope: security hardening, performance tuning beyond the volume test, a full design-system migration, authentication beyond a stubbed user header, and production deployment.
## 4. Architecture
Sentinel target architecture · deliverables 1, 2 and 3 marked
The numbers mark the three deliverables. Envelopes arrive either straight from the pack or from the converter, which turns each legacy file into envelopes for the dual run. The consumer validates every record and either applies it to the workflow engine and the star schema, or parks it on the dead-letter topic for the Hospital. Transient failures go round the retry topic. The Hospital replays fixed records to their original topic, so they pass through every check again. Alerts go to Mailpit, and the directory in reference/ feeds the referential check.
## 5. Local setup and the mock data pack
Each engineer runs the whole stack on a laptop with Docker; the pack (sentinel-mock-data-pack.zip) is shared with this brief.
Stack (same as the real project)
| Layer | Technology |
| Services | Java 17, Spring Boot 3.3, Spring Kafka, Spring State Machine (Hospital lifecycle), Liquibase |
| Messaging | Apache Kafka 3.7 in KRaft mode, five topics, three partitions each, Kafka UI on port 8085 |
| Database | Oracle 23 Free (user sentinel); PostgreSQL 16 allowed where Oracle will not run |
| Console | Angular 19; presentational components kept apart from data services, so a later design-system swap is cheap |
| Alerts | Mailpit (local SMTP sink, UI on port 8025) |
| Tests | JUnit 5, Mockito, Testcontainers for Kafka and the database, Playwright for the console |

What is in the pack
| Folder | Contents |
| contract/ | Envelope JSON Schema v1.0, field dictionary, validation rules with reason codes |
| reference/ | 400-person directory, plus 8 people who "join later" for the referential-wait scenario |
| legacy/ | Three business days (2–4 Nov 2026) in each source's current format |
| kafka/ | The same three days as envelopes: 60 messages, 1,257 records, with deliberate defects |
| expected/ | Correct outcomes per record, Hospital cases with the operator action for each, final state before and after the Hospital, dual-run differences, headline counts |
| tools/ | Publisher, 50,000-record volume generator, outcome scorer |

Start
- docker compose up -d (creates the five topics).
- pip install kafka-python-ng.
- python tools/publish.py kafka/sentinel.feed.sign.jsonl --topic sentinel.feed.sign, and likewise for alert and breach.
Deliberate defects in the feed (all listed in the manifest): missing and invalid fields, an over-long key, rule breaks, people not yet in the directory, a duplicate key inside one message, a redelivered message, a stale update, an update for an unknown event, a change to a closed event, a re-sent CREATE, a protected field changed by the source, and four broken envelopes (unparseable JSON, wrong record count, unsupported contract version, mismatched model and workflow).
## 6. Spec A · Envelope contract and topics
Every source sends one JSON envelope per Kafka message: a header plus a list of records, each with three blocks. The machine-readable contract is contract/sentinel-envelope-v1.0.schema.json; contract/field_dictionary.csv gives every field's meaning.
{  "header": {    "modelCode": "M-ALERT", "workflowCode": "COMMS_ALERT", "sourceSystem": "WATCHTOWER",    "messageId": "WATCHTOWER-20261102-000001", "generatedAt": "2026-11-02T19:00:00Z",    "businessDate": "2026-11-02", "contractVersion": "1.0", "recordCount": 10  },  "records": [{    "common":    { "eventKey": "WT-300104", "action": "CREATE", "eventDate": "2026-11-02",                   "status": "OPEN", "priority": "High", "lastModified": "2026-11-02T07:12:40Z", "comments": "" },    "mandatory": { "alertType": "COMMS", "subjectIds": ["u48211"], "escalatedTo": "COMPLIANCE",                   "reviewerUid": "u20877", "policyCode": "POL-118" },    "extra":     { "channel": "CHAT" }  }]}
| Block | Rule |
| header | All eight fields required; messageId is the delivery token used for idempotency |
| common | Same for every model; eventKey is the business key, stable across versions; action is explicit; lastModified orders versions |
| mandatory | One closed schema per model (M-SIGN, M-ALERT, M-BREACH), validated strictly |
| extra | Free-form source extras, stored but not validated |

Topics
| Topic | Carries |
| sentinel.feed.sign | M-SIGN: PNL_SIGNOFF and TRADE_AMEND |
| sentinel.feed.alert | M-ALERT: COMMS_ALERT |
| sentinel.feed.breach | M-BREACH: MANDATE_BREACH |
| sentinel.feed.retry | Transient failures waiting to retry |
| sentinel.feed.dlq | Parked failures, each with an error sidecar |

Transport rules
- Message key = the first record's eventKey, so all versions of an event land on one partition, in order.
- Headers carry sourceSystem and contractVersion; a replay adds replayed-from: <case id>.
- One consumer group per model topic. Commit the offset only after the database commit. Redelivery must be harmless.
## 7. Spec B · Validation, routing and record actions
Checks run in this order and stop at the first failure. Every check has a reason code, listed in contract/validation_rules.csv, and your system must record exactly that code.
| Order | Check | Reason code | Result |
| 1 | Envelope: valid JSON, header complete, recordCount matches | ENV_NOT_JSON, ENV_INVALID | Whole message to the Hospital |
| 2 | Contract version is 1.0 | CONTRACT_UNSUPPORTED | Whole message to the Hospital |
| 3 | Model and workflow form a known pair | MODEL_WORKFLOW_MISMATCH | Whole message to the Hospital |
| 4 | messageId not seen before | DUPLICATE_DELIVERY_IGNORED | Ignore and log |
| 5 | Schema: required fields, enums, lengths, types | SCHEMA_MISSING:<path> and similar | Record to the Hospital |
| 6 | eventKey only once per message | DUP_KEY_IN_MESSAGE | Record to the Hospital |
| 7 | Source rules (RULE_SIGN_01 to RULE_BREACH_02) | Rule id | Record to the Hospital |
| 8 | CREATE for a key that already exists | CREATE_EXISTING_IGNORED | Ignore and log |
| 9 | UPDATE or CLOSE for an unknown key | NO_OPEN_EVENT | Hospital, business-rule class |
| 10 | Version not newer than stored lastModified | STALE_IGNORED | Ignore and log |
| 11 | Any change to a closed event | EVENT_CLOSED | Hospital, business-rule class |
| 12 | Owner, reviewer or strategy owner in the directory | UNKNOWN_UID:<field> | Referential wait in the Hospital |

Source rules
- RULE_SIGN_01: PNL_SIGNOFF must have controlType SIGN_OFF.
- RULE_SIGN_02: TRADE_AMEND CANCEL or AMEND needs notionalEur.
- RULE_SIGN_03: notionalEur must not be negative.
- RULE_ALERT_01: an alert must never be escalated to HR.
- RULE_BREACH_01: breachValue must exceed limitValue, otherwise it is not a breach.
- RULE_BREACH_02: RATES breaches need a currency.
Record actions on CONTROL_EVENT
| Action | Behaviour |
| CREATE | New event, version 1, status from the record |
| UPDATE | New version: status and fields updated. Protected field: isTechnical on MANDATE_BREACH is set at creation; a source change is ignored and logged as PROTECTED_FIELD_IGNORED:isTechnical, but the update itself is accepted |
| CLOSE | Final version; the event is closed and accepts no further changes |

All processing for one record (outcome log, star-schema rows, CONTROL_EVENT, any Hospital case) commits in one transaction. Record every outcome in an OUTCOME_LOG table so it can be exported for scoring.
## 8. Spec C · Star-schema store
Every record, accepted or rejected, lands as one fact row per version, with no CLOB or BLOB column anywhere. All objects are created by Liquibase changesets; the team designs the exact DDL from this outline.
| Object | Grain or role | Key columns |
| FACT_FEED_RECORD | One record of one message, one version | MESSAGE_ID, RECORD_INDEX, EVENT_KEY, VERSION_NO, IS_LATEST, dimension keys, STATUS, COMMENTS, LAST_MODIFIED, RECEIVED_TS, VALIDATION_FLAG, REASON_CODE, KAFKA_TOPIC, PARTITION_OFFSET, RAW_FILE_PATH; unique on (MESSAGE_ID, RECORD_INDEX, VERSION_NO) |
| DIM_MODEL, DIM_WORKFLOW, DIM_SOURCE, DIM_ACTION, DIM_PRIORITY, DIM_CONTRACT_VERSION, DIM_DATE | Small lookups, loaded idempotently | Surrogate key + natural code |
| DIM_PERSON | From the directory | UID, name, desk, region |
| DTL_SIGN, DTL_ALERT, DTL_BREACH | 1:1 with the fact; typed mandatory fields for that model | Fact key + typed columns |
| CHILD_ALERT_SUBJECT, CHILD_BREACH_LIMIT | Arrays exploded to rows | Fact key, position, values |
| FACT_EXTRA_FIELD | extra block as typed key/value rows (strings capped at 4,000 characters) | Fact key, field name, VALUE_STR / VALUE_NUM / VALUE_DATE |

Raw payload: write the verbatim record to a file archive (archive/<topic>/<yyyy>/<mm>/<messageId>_rec<n>.json) and store its path in RAW_FILE_PATH. No payload goes in the database.
Indexes: (EVENT_KEY, IS_LATEST); (WORKFLOW, BUSINESS_DATE); (VALIDATION_FLAG, RECEIVED_TS).
Partitioning: monthly by business date if your database supports it. Note in the demo whether you used it.
The six queries your store must answer (show them in the demo):
- All rejected records for one source and day, with reason codes.
- Every version of one event, oldest first.
- Open TRADE_AMEND events above €1 million notional by business line.
- Alerts naming a given person as a subject.
- Breaches per desk family where breachValue exceeds limitValue by more than 25%.
- Daily counts per source: received, accepted, rejected, waiting in the Hospital.
## 9. Spec D · Hospital service
Every record or message that fails becomes a case; nothing is dropped silently except the four "ignore and log" outcomes in Spec B.
Failure classes
| Class | Comes from | Treatment |
| VALIDATION | Checks 1–7 | Parked at once: fact row with VALIDATION_FLAG = 0 and reason; copy to sentinel.feed.dlq with an error sidecar; case opened |
| BUSINESS_RULE | Checks 9 and 11 | Case opened with the reason |
| REFERENTIAL | Check 12 | Case opened in a waiting state; replays automatically when the directory gains the person |
| TRANSIENT | Database or downstream unavailable | Retried through sentinel.feed.retry with backoff 2 s, 5 s, 10 s, 20 s, 40 s; the case opens only after the fifth failure |

Case states: NEW → IN_REVIEW → FIXED → REPLAYED, or NEW / IN_REVIEW → DISCARDED. A failed replay returns the case to IN_REVIEW. Implement the lifecycle with Spring State Machine; reject any other transition.
Tables: HOSPITAL_CASE (case id, message id, record index, event key, class, reason code, state, assignee, diagnosis, path to the edited payload, replay time and result) and HOSPITAL_CASE_EVENT (who, when, action, before and after values).
Replay
- Take the edited payload if there is one, otherwise the original from the archive.
- Re-validate. "Replay as is" stays disabled while the original error would recur.
- Republish to the original topic with header replayed-from: <case id>.
- The normal consumer processes it, so every Spec B rule applies again.
- Record the result; success moves the case to REPLAYED.
Discard needs a reason of at least 10 characters. Keep the original and any edited payload.
Alerts: one e-mail per source when its first case of the day opens, and a daily digest at 18:00 with open cases and top reason codes, both to Mailpit.
## 10. Spec E · Hospital console
Two screens in Angular 19, reached at Administration → Data quality → Hospital. Users are stubbed: an X-User header picks the person, and only members of the TRIAGE group may act.
Screen 1 · Case list
- Tiles: open (NEW), in review, replayed today, discarded today, dead-letter depth now.
- Filters: state, source, workflow, failure class, received from/to; search by event key or message id.
- Columns: case, state, received, source, workflow, priority, event key, message id, attempts, reason, assignee.
- Newest first, paginated, export to CSV.
Screen 2 · Case detail
- Header with the case, its state and the allowed next steps.
- Actions: start review, assign, edit payload, replay, discard (reason required), download original.
- Panels:
- case metadata (topic, partition, offset, message id, contract version)
- itemised errors (field, value, rule, reason code)
- original payload (read-only) next to the editable copy
- extracted business fields
- audit trail
Monitoring panel: reject rate per source, cases by state, consumer lag per topic.
Build with accessibility in mind: keyboard access for every action and visible focus. Keep the components presentational, so a design-system swap later only replaces the outer layer.
## 11. Non-functional requirements
| Area | Requirement |
| Idempotency | Publishing the whole feed twice changes nothing the second time |
| Ordering | Per-event order holds with three partitions and two consumer instances running |
| Throughput | The 50,000-record volume feed (tools/gen_volume.py) processes in under 10 minutes on a laptop; report the actual time |
| Resilience | Stop the database container mid-run: records retry, nothing is lost, and the transient cases open only after the fifth failure |
| Non-blocking | A failure to write extra fields never blocks the record itself |
| Observability | Counters per topic for received, accepted, rejected, retried and parked; consumer lag visible in Kafka UI |
| Quality | At least 80% line coverage on new code; Sonar or equivalent with no blocker or critical issues; Testcontainers integration tests in CI |
| Configuration | Every timeout, retry interval and batch size in application.yml, with no hard-coded values |

## 12. Acceptance tests
The pack's expected files are computed by a reference implementation of exactly these rules, so a correct system matches them row for row. Teams score themselves with tools/check_outcomes.py.
| # | Test | Pass when |
| AT-1 | Publish the three topic files in order | check_outcomes.py matches all 1,205 rows of expected_outcomes.csv, 0 mismatches |
| AT-2 | Workflow state after the first run | CONTROL_EVENT equals expected_final_state_initial.csv (619 events) |
| AT-3 | Hospital cases opened | 37 cases, matching expected_hospital_cases.csv on message, record, class and reason |
| AT-4 | Work the Hospital: load the late users, apply the 20 edits, discard the other 11 | CONTROL_EVENT equals expected_final_state_after_hospital.csv (645 events); 26 cases REPLAYED, 11 DISCARDED |
| AT-5 | Dual run: legacy files through the converter and the same pipeline | Before the Hospital, differences equal the 27 rows of expected_dual_run_differences.csv |
| AT-6 | Publish everything a second time | No new outcomes except DUPLICATE_DELIVERY_IGNORED; no new rows or cases |
| AT-7 | Volume feed | 50,000 ACCEPTED_CREATE, within the throughput target |
| AT-8 | Database stopped for 30 seconds mid-run | No record lost; transient cases open only after five failures |
| AT-9 | The six star-schema queries | Each returns the correct result on the loaded data |
| AT-10 | Console end to end (Playwright) | Find, review, edit, replay and discard a case; audit trail shows every step |

Headline counts are in expected/summary.json. A mismatch is a finding to explain, not to hide: if the team believes the manifest is wrong, raise it with the practice lead as you would a spec query.
## 13. Two-week plan and roles
The team mirrors the real one: seven people, each owning one part from day 1 to day 10.
two-week plan · 9 workstreams, 3 milestones
The first score run on day 5 is deliberately early: the team scores whatever exists against the manifest and fixes forward from there. After the freeze on day 8, only fixes go in.
Daily rhythm: a 15-minute stand-up at 09:30 and an end-of-day score run (check_outcomes.py), posted to the team channel. Spec questions go to a shared log, which the practice lead answers within half a day.
| Role | Owns | Pairs with |
| Architect (practice lead) | Setup, design decisions, the questions log, code review, demo | Everyone |
| Java lead | Consumer, validator, outcome log, transaction boundaries | Java dev 2 |
| Java dev 1 | Hospital service: state machine, retry, dead-letter handling, replay, alerts | Angular lead |
| Java dev 2 | Star schema, Liquibase, workflow engine, the six queries | Java lead |
| Angular lead | Console: case list, case detail, monitoring | Java dev 1 |
| Full-stack | Converter for the four legacy formats, dual-run reconciliation | QA |
| QA | Testcontainers suite, Playwright, volume and resilience tests, daily scoring | Everyone |

## 14. Demo day and evaluation
Day 10 is a 60-minute demo to the practice lead, run as if BNPP were watching.
Running order: architecture in 5 minutes; acceptance tests AT-1 to AT-10 live; the six queries; one Hospital case worked end to end on screen; a short AI retrospective.
| Criterion | Weight | What good looks like |
| Correctness | 30% | AT-1 to AT-6 pass with 0 mismatches |
| Hospital and console | 20% | Every case class worked; audit trail complete; console usable by keyboard |
| Resilience and volume | 15% | AT-7 and AT-8 pass; numbers reported honestly |
| Code quality and tests | 15% | Coverage at least 80% on new code; no blocker or critical issues; clean pull requests |
| AI-assisted delivery | 10% | AI use recorded per pull request; human review on every change; time saved estimated |
| Teamwork and questions | 10% | Spec questions logged and resolved; risks raised early |

Readiness outcome: a team scoring 80% or more is ready to start on the real package on day one; anything lower gets a focused follow-up on the weakest criterion.

