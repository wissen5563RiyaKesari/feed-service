# Project Sentinel: High-Level Design (HLD)

Net-practice build for the fictional Meridian Capital Markets. Source documents: *Project Sentinel – Net Practice Brief* (9 Nov 2026) and *sentinel-mock-data-pack.zip*.

| Item | Value |
|---|---|
| Status | Draft v1, for review with the practice lead |
| Scope | Feed platform, star-schema store, Hospital service and console |
| Out of scope | Security hardening, tuning beyond the volume test, authentication beyond a stubbed header, production deployment |
| Stack | Java 17, Spring Boot 3.3, Spring Kafka, Spring State Machine, Liquibase, Kafka 3.7 (KRaft), Oracle 23 Free (PostgreSQL 16 fallback), Angular 19, Mailpit |

---

## 1. Purpose and goals

Four source systems each deliver files in their own format, validate in their own way, lose rejected records and cannot be searched. Sentinel replaces that with:

1. **One JSON envelope over Kafka** with central validation (Deliverable 1, feed platform).
2. **A typed star schema** where every accepted and rejected record is queryable by business field (Deliverable 2).
3. **A Hospital** where every failed record becomes a case that is fixed and replayed, or discarded with a reason (Deliverable 3).

Success is measured by ten acceptance tests (AT-1 to AT-10) scored against the expected-results manifest in the data pack (section 14).

## 2. Business context

| Source | Workflow | Model | Legacy format | Kafka topic |
|---|---|---|---|---|
| LedgerOne | PNL_SIGNOFF | M-SIGN | JSON dump of a REST API, one file per day | `sentinel.feed.sign` |
| TradeFix | TRADE_AMEND | M-SIGN | CSV, UTF-16 with BOM, `;` delimiter, decimal comma, 40 columns | `sentinel.feed.sign` |
| WatchTower | COMMS_ALERT | M-ALERT | XML, one file per day | `sentinel.feed.alert` |
| LimitGuard | MANDATE_BREACH | M-BREACH | Three CSVs with different layouts (rates, equity, credit) plus a context XML | `sentinel.feed.breach` |

Controls: PNL sign-off, trade cancel/amend, communications surveillance alert, trading-mandate breach.

## 3. What the data pack tells us

### 3.1 Volumes

| Measure | Value |
|---|---|
| Kafka messages | 60 (sign 29, alert 18, breach 13) |
| Records in feed | 1,257 |
| Expected outcome rows | 1,205 (one per record, plus one per whole-message outcome) |
| Events after first run | 619 (CONTROL_EVENT) |
| Hospital cases | 37 |
| Events after Hospital | 645 (26 replayed, 11 discarded) |
| Dual-run differences | 27 |
| Reference directory | 400 people, plus 8 "late" people |

### 3.2 Expected outcomes (initial run)

| Outcome | Count |
|---|---|
| ACCEPTED_CREATE | 619 |
| ACCEPTED_CLOSE | 281 (1 carries `PROTECTED_FIELD_IGNORED:isTechnical`) |
| ACCEPTED_UPDATE | 265 (3 carry `PROTECTED_FIELD_IGNORED:isTechnical`) |
| REJECT_VALIDATION | 25 |
| REFERENTIAL_WAIT | 6 (4 × `UNKNOWN_UID:ownerUid`, 2 × `UNKNOWN_UID:reviewerUid`) |
| REJECT_ENVELOPE | 4 |
| REJECT_BUSINESS_RULE | 2 (`NO_OPEN_EVENT`, `EVENT_CLOSED`) |
| DUPLICATE_DELIVERY_IGNORED / STALE_IGNORED / CREATE_EXISTING_IGNORED | 1 each |

Accepted rows can carry a reason code. The scorer compares reason codes on every row, so the protected-field warning must be stored and exported on accepted outcomes.

### 3.3 Scenario catalogue

| Scenario | Where in the data | Expected handling |
|---|---|---|
| Unparseable JSON | One line in the alert feed (scored under messageId `UNPARSEABLE`) | `REJECT_ENVELOPE` / `ENV_NOT_JSON`, case, discard |
| Wrong record count | `LIMITGUARD-20261104-900001` declares 99, carries 3 | `ENV_INVALID`, case, discard |
| Unsupported contract version | `WATCHTOWER-20261104-900002` | `CONTRACT_UNSUPPORTED`, discard |
| Model/workflow mismatch | `LEDGERONE-20261104-900003` (M-SIGN with COMMS_ALERT) | `MODEL_WORKFLOW_MISMATCH`, discard |
| Redelivered message | `TRADEFIX-20261102-000003` appears twice | `DUPLICATE_DELIVERY_IGNORED`, no new rows or cases |
| Stale update | `TF-45990028` in `TRADEFIX-20261104-000018` | `STALE_IGNORED` |
| Re-sent CREATE | `LO-G1466-20261102` in `LEDGERONE-20261104-000008` | `CREATE_EXISTING_IGNORED` |
| Change to a closed event | `WT-300102` | `EVENT_CLOSED`, Hospital (discard) |
| Update for unknown event | `TF-99999999` | `NO_OPEN_EVENT`, Hospital (discard) |
| Duplicate key in a message | `WT-300179` in `WATCHTOWER-20261103-000005` | `DUP_KEY_IN_MESSAGE`, discard |
| Over-long key | `TF-45991804-XXXX…` | `SCHEMA_LENGTH:common.eventKey`, discard |
| Protected field changed | 4 LimitGuard records (3 updates, 1 close) | Accepted; `PROTECTED_FIELD_IGNORED:isTechnical` |
| Person not yet in directory | 6 records (owner or reviewer) | `REFERENTIAL_WAIT`, auto-replay after late users load |
| Missing, empty or invalid fields | 12 records (ownerUid, subjectIds, region, deskFamily) | Schema rejects, edit then replay |
| Source rule breaks | 14 records (SIGN_02/03, ALERT_01, BREACH_01/02) | Rule rejects; BREACH_01 expected discard |

### 3.4 Hospital manifest

37 cases split into three operator actions:

| Operator action | Cases | Examples |
|---|---|---|
| `EDIT_THEN_REPLAY` | 20 | Set `notionalEur` (6), `region` (3), `deskFamily` (2), `escalatedTo` to COMPLIANCE (3), `subjectIds` (2), `currency` to EUR (2), `ownerUid` (2) |
| `LOAD_LATE_USERS_THEN_REPLAY` | 6 | Referential waits (4 owner, 2 reviewer) |
| `DISCARD_WITH_REASON` | 11 | All 3 `RULE_BREACH_01`, all 4 envelope-level failures, over-long key, duplicate key, `NO_OPEN_EVENT`, `EVENT_CLOSED` |

All three `RULE_BREACH_01` cases are credit-desk records (`LG-CR-700264`, `700493`, `700454`), which suggests a source-side defect in one layout. See decision D-2.

### 3.5 Legacy files

- Each day's file lists the **current state of every event seen so far** (TradeFix 127, 254, 380 rows; LedgerOne 19, 36, 54; WatchTower 25, 50, 75). Intermediate versions are lost. Kafka carries up to five versions per event.
- Checked against the data: for the 368 TradeFix events that exist on both paths, final `status` and `lastModified` match the Kafka path exactly (368 of 368).
- 167 of 380 TradeFix events first appear in a non-initial status (already `UNDER_REVIEW` or `JUSTIFIED`), so the converter must synthesise a CREATE for them before the later state.
- The legacy path carries the clean value of `TF-45991804` (short key). The Kafka copy is the defective one.
- The 27 expected dual-run differences are the 26 events waiting in or replayed from the Hospital, plus `TF-45991804` (discarded).

## 4. Architecture overview

```mermaid
flowchart TB
    subgraph SRC[Sources]
        LF[Legacy files<br/>JSON, CSV, XML]
        MP[Mock feed pack<br/>publish.py]
    end
    CV[Converter<br/>dual run]
    subgraph KAFKA[Kafka 3.7 KRaft, 3 partitions per topic]
        TS[feed.sign]
        TA[feed.alert]
        TB[feed.breach]
        TR[feed.retry]
        TD[feed.dlq]
    end
    CON[Consumers and validator<br/>12 ordered checks]
    DIR[(Directory CSV)]
    WF[Workflow engine<br/>CONTROL_EVENT]
    ST[(Star-schema store<br/>Oracle)]
    AR[(File archive<br/>raw records)]
    HS[Hospital service<br/>state machine, replay]
    UI[Hospital console<br/>Angular 19]
    MAIL[Mailpit<br/>alert e-mails]

    LF --> CV --> KAFKA
    MP --> KAFKA
    KAFKA --> CON
    DIR --> CON
    CON --> WF
    CON --> ST
    CON --> AR
    CON -->|failed| HS
    CON -->|transient| TR
    HS --> TD
    HS -->|replay| KAFKA
    HS --> MAIL
    UI <--> HS
    HS --> ST
```

### 4.1 Design principles

1. **One contract, one pipeline.** Every source, including the converter, enters through the same topics and the same validator.
2. **Validate centrally, in fixed order.** The 12 checks stop at the first failure and record the exact reason code.
3. **Nothing is lost silently.** Every failure becomes a case. Only four outcomes are "ignore and log".
4. **One transaction per record.** Outcome log, star-schema rows, CONTROL_EVENT and any Hospital case commit together. Offsets are committed only after the database commit.
5. **Replay through the front door.** The Hospital republishes to the original topic so every rule applies again.
6. **No payload in the database.** Raw records live in a file archive; the database holds typed columns and the path.
7. **Configuration, not constants.** Every timeout, backoff and batch size lives in `application.yml`.

## 5. Components

| # | Component | Technology | Responsibilities |
|---|---|---|---|
| C1 | Local platform | Docker Compose: Kafka 3.7 KRaft, Kafka UI :8085, Oracle 23 Free :1521, Mailpit :8025/:1025 | Brokers, five topics, database, alert sink |
| C2 | Feed consumers | Spring Boot 3.3, Spring Kafka | One consumer group per model topic. Parse, call validator, run the record transaction, commit offset after DB commit |
| C3 | Validator | Java library, JSON Schema validator | Run checks 1 to 12 in order, return the first failure with reason code and failure class |
| C4 | Workflow engine | Spring JDBC or JPA on `CONTROL_EVENT` | Apply CREATE, UPDATE, CLOSE in order; version ordering; closed-event guard; protected-field rule |
| C5 | Persistence writer | Spring JDBC/JPA, Liquibase | Fact, dimension, detail, child and extra rows; OUTCOME_LOG; one transaction per record |
| C6 | Archive writer | Java NIO | `archive/<topic>/<yyyy>/<mm>/<messageId>_rec<n>.json`; path stored in `RAW_FILE_PATH` |
| C7 | Retry handler | Spring Kafka error handler, `sentinel.feed.retry` | Backoff 2, 5, 10, 20, 40 s; case opens after the fifth failure |
| C8 | Hospital service | Spring Boot REST, Spring State Machine | Case lifecycle, edit, assign, replay, discard, DLQ copy, audit trail, automatic replay of referential waits |
| C9 | Alerting | Spring Mail to Mailpit, `@Scheduled` | First-case-of-day e-mail per source; 18:00 digest |
| C10 | Directory loader | Spring service reading CSV | Load `DIM_PERSON`; load late users; trigger waiting-case replay |
| C11 | Converter | Java or Python (pandas, lxml) | Parse four legacy formats to envelopes; derive actions by diffing days; clean data only |
| C12 | Hospital console | Angular 19, presentational components kept separate from data services | Case list, case detail, monitoring; stubbed `X-User`, TRIAGE group only |
| C13 | Observability | Micrometer, Kafka UI | Counters for received, accepted, rejected, retried, parked per topic; consumer lag |
| C14 | Test harness | JUnit 5, Mockito, Testcontainers, Playwright, `check_outcomes.py` | AT-1 to AT-10, volume and resilience runs |

### 5.1 Suggested code layout

```
sentinel/
  contract/        envelope POJOs, JSON schema loader
  feed-consumer/   consumers, validator, record processor, retry handler
  store/           Liquibase changelogs, repositories, archive writer
  workflow/        CONTROL_EVENT engine
  hospital/        case service, state machine, replay, alerts, REST API
  converter/       per-source parsers, diff engine, envelope builder
  console/         Angular 19 app
  tests/           Testcontainers suite, Playwright specs, scorer wrapper
  docker/          docker-compose.yml, config
```

## 6. Kafka design

| Topic | Carries | Partitions |
|---|---|---|
| `sentinel.feed.sign` | M-SIGN: PNL_SIGNOFF and TRADE_AMEND | 3 |
| `sentinel.feed.alert` | M-ALERT: COMMS_ALERT | 3 |
| `sentinel.feed.breach` | M-BREACH: MANDATE_BREACH | 3 |
| `sentinel.feed.retry` | Transient failures waiting to retry | 3 |
| `sentinel.feed.dlq` | Parked failures with error sidecar | 3 |

- **Message key:** the first record's `eventKey`. Headers: `sourceSystem`, `contractVersion`; replays add `replayed-from: <case id>`.
- **Consumer groups:** one per model topic; two instances must be able to run side by side.
- **Delivery:** offset committed after database commit; manual acknowledgement mode; redelivery must be harmless (section 12.1).
- **Poison messages:** an unparseable line must not stop the consumer. Parse errors go to the Hospital with the topic, partition and offset as identity.
- **DLQ sidecar:** error headers or a companion JSON with reason code, itemised errors, source topic, partition, offset and case id.

## 7. Validation and routing design

```mermaid
flowchart TD
    A[Message received] --> B{1 Valid JSON,<br/>header complete,<br/>recordCount matches}
    B -- no --> H1[Whole message to Hospital<br/>ENV_NOT_JSON or ENV_INVALID]
    B -- yes --> C{2 Contract version 1.0}
    C -- no --> H2[CONTRACT_UNSUPPORTED]
    C -- yes --> D{3 Model and workflow pair known}
    D -- no --> H3[MODEL_WORKFLOW_MISMATCH]
    D -- yes --> E{4 messageId seen before}
    E -- yes --> I1[Ignore and log<br/>DUPLICATE_DELIVERY_IGNORED]
    E -- no --> F[Per record]
    F --> G{5 Schema}
    G -- fail --> R1[Record to Hospital<br/>SCHEMA_*]
    G -- ok --> G2{6 eventKey once<br/>per message}
    G2 -- dup --> R2[DUP_KEY_IN_MESSAGE]
    G2 -- ok --> G3{7 Source rules}
    G3 -- fail --> R3[RULE_*]
    G3 -- ok --> G4{8 CREATE and key exists}
    G4 -- yes --> I2[CREATE_EXISTING_IGNORED]
    G4 -- no --> G5{9 UPDATE or CLOSE<br/>and key unknown}
    G5 -- yes --> R4[NO_OPEN_EVENT]
    G5 -- no --> G6{10 Not newer than<br/>stored lastModified}
    G6 -- yes --> I3[STALE_IGNORED]
    G6 -- no --> G7{11 Event closed}
    G7 -- yes --> R5[EVENT_CLOSED]
    G7 -- no --> G8{12 Owner, reviewer,<br/>strategy owner in directory}
    G8 -- no --> R6[UNKNOWN_UID:field<br/>referential wait]
    G8 -- yes --> OK[Apply to CONTROL_EVENT<br/>and star schema]
```

**Ordering matters.** A record for a closed event with an unknown user must give `EVENT_CLOSED` (check 11), not `UNKNOWN_UID` (check 12). A stale update on a closed event gives `STALE_IGNORED` (check 10) before `EVENT_CLOSED`.

### 7.1 Failure classes

| Class | Source checks | Treatment |
|---|---|---|
| VALIDATION | 1 to 7 | Parked at once: fact row with `VALIDATION_FLAG = 0` and reason, copy to DLQ with sidecar, case opened |
| BUSINESS_RULE | 9, 11 | Case opened with reason |
| REFERENTIAL | 12 | Case in a waiting state; replays automatically when the directory gains the person |
| TRANSIENT | Database or downstream down | Retry through `feed.retry`; case opens only after the fifth failure |

### 7.2 Record actions on CONTROL_EVENT

| Action | Behaviour |
|---|---|
| CREATE | New event, version 1, status from the record |
| UPDATE | New version; status and fields updated. For MANDATE_BREACH, a changed `isTechnical` is ignored and logged as `PROTECTED_FIELD_IGNORED:isTechnical`; the update is still accepted |
| CLOSE | Final version; event closed and accepts no further changes |

## 8. Data architecture

### 8.1 Logical model

```mermaid
erDiagram
    FACT_FEED_RECORD ||--o| DTL_SIGN : has
    FACT_FEED_RECORD ||--o| DTL_ALERT : has
    FACT_FEED_RECORD ||--o| DTL_BREACH : has
    FACT_FEED_RECORD ||--o{ CHILD_ALERT_SUBJECT : explodes
    FACT_FEED_RECORD ||--o{ CHILD_BREACH_LIMIT : explodes
    FACT_FEED_RECORD ||--o{ FACT_EXTRA_FIELD : carries
    FACT_FEED_RECORD }o--|| DIM_MODEL : model
    FACT_FEED_RECORD }o--|| DIM_WORKFLOW : workflow
    FACT_FEED_RECORD }o--|| DIM_SOURCE : source
    FACT_FEED_RECORD }o--|| DIM_ACTION : action
    FACT_FEED_RECORD }o--o| DIM_PRIORITY : priority
    FACT_FEED_RECORD }o--|| DIM_CONTRACT_VERSION : version
    FACT_FEED_RECORD }o--|| DIM_DATE : businessDate
    DTL_SIGN }o--|| DIM_PERSON : owner
    DTL_ALERT }o--|| DIM_PERSON : reviewer
    DTL_BREACH }o--|| DIM_PERSON : strategyOwner
    CHILD_ALERT_SUBJECT }o--|| DIM_PERSON : subject
    CONTROL_EVENT ||--o{ FACT_FEED_RECORD : "versions by EVENT_KEY"
    HOSPITAL_CASE ||--o{ HOSPITAL_CASE_EVENT : audit
    HOSPITAL_CASE }o--o| FACT_FEED_RECORD : parked
    FACT_FEED_RECORD ||--|| OUTCOME_LOG : outcome
```

| Object | Grain / role | Key design points |
|---|---|---|
| `FACT_FEED_RECORD` | One record of one message, one version | Unique on (MESSAGE_ID, RECORD_INDEX, VERSION_NO); `IS_LATEST` flag; `VALIDATION_FLAG` (1 accepted, 0 rejected); `REASON_CODE`; Kafka topic, partition, offset; `RAW_FILE_PATH` |
| `DIM_*` (7 small lookups) | Surrogate key + natural code | Loaded idempotently by Liquibase |
| `DIM_PERSON` | From directory | UID, name, desk, region, active; late users inserted without rewriting facts |
| `DTL_SIGN / ALERT / BREACH` | 1:1 with fact | Typed columns for each model's mandatory fields (e.g. `NOTIONAL_EUR NUMBER`, `IS_TECHNICAL`) |
| `CHILD_ALERT_SUBJECT`, `CHILD_BREACH_LIMIT` | Arrays exploded | Fact key, position, value(s) |
| `FACT_EXTRA_FIELD` | `extra` block as key/value rows | `VALUE_STR` (max 4,000), `VALUE_NUM`, `VALUE_DATE`; failure here must not block the record |
| `CONTROL_EVENT` | Current status, owner, version per event | Primary key EVENT_KEY; stores last `lastModified` and closed flag |
| `OUTCOME_LOG` | One row per record or whole message | Exportable as `messageId,recordIndex,eventKey,outcome,reasonCode` |
| `PROCESSED_MESSAGE` | Delivery tokens | Primary key MESSAGE_ID; enforces check 4 inside the transaction |
| `HOSPITAL_CASE`, `HOSPITAL_CASE_EVENT` | Case and audit | See section 9 |

No CLOB or BLOB columns anywhere. All objects are created by Liquibase changesets.

### 8.2 Indexes and partitioning

- Indexes: (`EVENT_KEY`, `IS_LATEST`); (`WORKFLOW`, `BUSINESS_DATE`); (`VALIDATION_FLAG`, `RECEIVED_TS`).
- Partition `FACT_FEED_RECORD` monthly by business date if the database supports it. State in the demo whether it was used.
- Keep SQL portable (ANSI-style, no Oracle-only hints) so the PostgreSQL fallback works.

### 8.3 The six required queries

| # | Query | Main tables |
|---|---|---|
| Q1 | Rejected records for one source and day, with reason codes | `FACT_FEED_RECORD`, `DIM_SOURCE` |
| Q2 | Every version of one event, oldest first | `FACT_FEED_RECORD` |
| Q3 | Open TRADE_AMEND events above €1m notional by business line | `CONTROL_EVENT`, `DTL_SIGN` |
| Q4 | Alerts naming a given person as subject | `CHILD_ALERT_SUBJECT`, `DIM_PERSON` |
| Q5 | Breaches per desk family where `breachValue` exceeds `limitValue` by more than 25% | `DTL_BREACH` |
| Q6 | Daily counts per source: received, accepted, rejected, waiting in Hospital | `OUTCOME_LOG`, `HOSPITAL_CASE` |

### 8.4 Record transaction

```mermaid
sequenceDiagram
    participant K as Kafka
    participant C as Consumer
    participant V as Validator
    participant DB as Database
    participant A as File archive
    K->>C: message (offset n)
    C->>V: validate envelope
    V-->>C: per-record verdicts
    C->>A: write raw record files
    C->>DB: BEGIN
    C->>DB: PROCESSED_MESSAGE, OUTCOME_LOG, FACT, DTL, CHILD, EXTRA
    C->>DB: CONTROL_EVENT or HOSPITAL_CASE
    C->>DB: COMMIT
    C->>K: commit offset n
```

If the database is down, nothing commits and the offset is not committed. Archive writes are idempotent (same path, same content), so a retry after a failure is safe.

## 9. Hospital design

### 9.1 Lifecycle

```mermaid
stateDiagram-v2
    [*] --> NEW
    NEW --> IN_REVIEW: start review
    NEW --> DISCARDED: discard (reason)
    IN_REVIEW --> FIXED: edit payload
    IN_REVIEW --> DISCARDED: discard (reason)
    FIXED --> REPLAYED: replay succeeds
    FIXED --> IN_REVIEW: replay fails
    REPLAYED --> [*]
    DISCARDED --> [*]
```

Spring State Machine rejects every other transition. A REFERENTIAL case enters a waiting state and is replayed by the system when the directory gains the person.

### 9.2 Tables

- `HOSPITAL_CASE`: case id, message id, record index (null for whole-message cases), event key, failure class, reason code, state, assignee, diagnosis, edited-payload path, replay time, replay result, topic, partition, offset.
- `HOSPITAL_CASE_EVENT`: who, when, action, before and after values.
- Whole-message cases use messageId plus topic/partition/offset as identity. The unparseable line has no messageId; use the literal `UNPARSEABLE` as in the scorer, with partition and offset making it unique.

### 9.3 Replay

```mermaid
sequenceDiagram
    participant U as Operator (console)
    participant H as Hospital service
    participant A as Archive
    participant K as Original topic
    participant C as Consumer
    U->>H: replay case
    H->>A: load edited payload or original
    H->>H: re-validate (block "replay as is" if error would recur)
    H->>K: publish with header replayed-from: case id
    K->>C: deliver
    C->>C: full validation, all 12 checks
    C-->>H: outcome recorded
    H->>H: success: REPLAYED, failure: back to IN_REVIEW
```

**Replay envelope.** A replayed record is wrapped in a new single-record envelope with a fresh `messageId` such as `<original>-REPLAY-<caseId>-<attempt>` and `recordCount = 1`. Reusing the original messageId would be blocked by check 4. The key is the record's `eventKey`.

### 9.4 Discard

A reason of at least 10 characters is required. The original payload and any edited payload are kept. Discarding does not delete fact rows; the rejected record stays queryable.

### 9.5 Alerts

- One e-mail per source when its first case of the day opens.
- A daily digest at 18:00 with open cases and top reason codes.
- Both go to Mailpit (SMTP :1025, UI :8025).

## 10. Hospital console

Angular 19, reached at Administration → Data quality → Hospital. A stubbed `X-User` header selects the person; only the TRIAGE group may act.

| Screen | Content |
|---|---|
| Case list | Tiles (open, in review, replayed today, discarded today, dead-letter depth); filters (state, source, workflow, class, received from/to); search by event key or message id; columns case, state, received, source, workflow, priority, event key, message id, attempts, reason, assignee; newest first, paginated, CSV export |
| Case detail | Header with state and allowed next steps; actions start review, assign, edit payload, replay, discard, download original; panels for metadata, itemised errors, original vs editable payload, extracted business fields, audit trail |
| Monitoring | Reject rate per source, cases by state, consumer lag per topic |

Design rules:
- Presentational components take inputs and emit events only; data services are separate, so a later design-system swap replaces only the outer layer.
- Keyboard access for every action, visible focus, labelled controls.
- The REST API is the contract between console and Hospital service. Playwright tests drive it end to end.

## 11. Converter design (dual run)

### 11.1 Mapping to the envelope

| Source | Key mappings |
|---|---|
| LedgerOne (JSON) | `workflowInstanceKey` → `eventKey`; `signOffGroup` → `bookOrGroup`; `globalBusinessLine` → `businessLine`; `signOffUser.uid/name` → `ownerUid/ownerName`; `state` → `status`; `lastUpdate` → `lastModified`; `comment` → `comments`; `controlType` fixed `SIGN_OFF` |
| TradeFix (CSV) | Decode UTF-16 LE with BOM; split on `;`; decimal comma → number; `EVENT_ID` → `eventKey`; `EVENT_TYPE` → `controlType`; `PORTFOLIO` → `bookOrGroup`; `NOTIONAL_EUR` → `notionalEur`; `CCY` → `currency`; `TRADE_REF`, `HOD_NAME` → `extra`; ignore `RESERVED_01..25` |
| WatchTower (XML) | `alert/@id` → `eventKey`; `type` → `alertType`; `subjects/subject/@id` → `subjectIds[]`; `reviewer/@uid` → `reviewerUid`; `policy` → `policyCode`; `raisedOn` → creation time; `channel` → `extra.channel` |
| LimitGuard (3 CSV + XML) | Desk family from file (rates, equity, credit). Normalise headers per layout; `Y/N` and `True/False` → boolean; `Var` → `VAR`; `Open` → `OPEN`; credit `Modified` (`yyyy-MM-dd HH:mm:ss`) → ISO-8601 UTC; context XML `breach/@id` joined to `extra.context.limits[]` (`limitName`, `riskType`, `level`, `ccy`) |

Legacy files carry no `priority`; it is optional in the contract and is omitted.

### 11.2 Deriving the action (diff of day D against day D-1)

```mermaid
flowchart TD
    A[Read file for day D<br/>and file for D-1] --> B{Row in D-1}
    B -- no --> C{Status is initial?}
    C -- yes --> D[Phase 1: CREATE<br/>lastModified from source]
    C -- no --> E[Phase 1: CREATE initial status<br/>creation time]
    E --> F[Phase 2: UPDATE or CLOSE<br/>lastModified from source]
    B -- yes --> G{lastModified or status changed}
    G -- yes --> H[Phase 2: UPDATE or CLOSE]
    G -- no --> I[Emit nothing]
```

- Initial statuses: PENDING (PNL_SIGNOFF), OPEN (others). Closing statuses: SIGNED, JUSTIFIED, CLOSED, RESOLVED. All others are UPDATE.
- Because an eventKey may appear only once per message (check 6), a synthesised CREATE and its UPDATE or CLOSE must go in **different messages**. Phase 2 messages are published only after phase 1 is fully consumed.
- Only **clean** legacy data is emitted (decision D-1). The converter does not inject defects.

### 11.3 Recommendation: `lastModified` and `messageId` (decision D-3)

**`lastModified` is the source's own timestamp, passed through unchanged (normalised to ISO-8601 UTC).** Never use conversion time.

- Evidence: for 368 of 368 TradeFix events present on both paths, the legacy final `lastModified` equals the Kafka final `lastModified`. Passing it through makes both paths agree and lets reconciliation compare it.
- Idempotency: re-running the converter yields the same values, so check 8 (`CREATE_EXISTING_IGNORED`) and check 10 (`STALE_IGNORED`) absorb overlap.
- Synthesised CREATE timestamp: TradeFix `CREATED_DT`, WatchTower `raisedOn`, LimitGuard `FIRST_SEEN`. Where the source has only a date (LimitGuard equity and credit `Opened`, LedgerOne has none), use that date at `T00:00:00Z` or, for LedgerOne, the file's business date at `T00:00:00Z`. This is always earlier than or equal to the later state; if it would equal it, add one second to the CREATE.
- Credit `Modified` has no timezone; treat it as UTC and note it as an assumption.

**`messageId` is deterministic and content-derived:**

```
<SOURCE>-<businessDate yyyymmdd>-CNV<phase>-<batch 3 digits>-<sha256 first 8 chars of canonical records>
e.g.  TRADEFIX-20261103-CNV1-002-9f3a1c2e
```

- Batches are built from rows sorted by (`lastModified`, `eventKey`) in chunks of `converter.batch-size` (default 50), so the same input always produces the same messages.
- `generatedAt` is fixed to `<businessDate>T19:00:00Z`, as in the pack, and **not** wall-clock time, so the content hash is stable.
- `recordCount` equals the number of records; `contractVersion` is `1.0`; the Kafka key is the first record's `eventKey`.
- Behaviour on re-run: identical files give identical ids, so check 4 returns `DUPLICATE_DELIVERY_IGNORED`. A corrected file gets a new hash, hence a new id, and per-record checks 8 and 10 still protect against double application.
- Length stays under the 100-character limit.

**Dual-run isolation.** The AT-5 comparison needs the legacy path to build its own state. Run the same pipeline under a second profile (`dual-run`) with its own database schema, consumer group and topic suffix (`.dual`), so legacy events do not collide with the Kafka path as `CREATE_EXISTING_IGNORED` or `STALE_IGNORED`. Compare `CONTROL_EVENT` from both schemas on (`eventKey`, `workflowCode`, `status`, `closed`, `lastModified`). Version counts will differ, since legacy collapses intermediate versions.

## 12. Non-functional design

### 12.1 Idempotency (AT-6)

- `PROCESSED_MESSAGE` insert is part of the record transaction; a second delivery hits the primary key and returns `DUPLICATE_DELIVERY_IGNORED`.
- Unique key on (MESSAGE_ID, RECORD_INDEX, VERSION_NO) backs this up at the fact level.
- Publishing the whole feed twice changes nothing except new `DUPLICATE_DELIVERY_IGNORED` outcomes.
- Do not record a messageId in `PROCESSED_MESSAGE` for messages that fail checks 1 to 3, so a corrected whole message could be re-sent.

### 12.2 Ordering

- Key by first record's `eventKey` keeps a given key on one partition, in order. Note the limit: a message holds many events but is keyed only by its first record. A later message for an event whose key differs can land on another partition and be processed in parallel.
- Mitigations: (a) AT-1 is run with a single publisher in file order; (b) the converter uses phase barriers; (c) see risk R1 and question Q4 for a consumer-side guard.

### 12.3 Resilience (AT-8)

- Failure to reach the database is TRANSIENT. Do not commit the offset.
- Backoff list 2, 5, 10, 20, 40 s from `application.yml`; the case opens only after the fifth failure.
- Recommended mechanism: in-place backoff using the Spring Kafka error handler, which preserves per-event order, with each attempt also published to `sentinel.feed.retry` as a visible marker for counters and Kafka UI. A fully non-blocking retry topic can reorder an event's versions; see R2.
- A failure writing `FACT_EXTRA_FIELD` is logged and counted but never blocks the record.

### 12.4 Throughput (AT-7)

- Target: 50,000 records (`gen_volume.py`, 500 per message) in under 10 minutes on a laptop, about 83 records per second.
- Techniques: JDBC batch inserts, per-message (not per-record) archive directory handling, prepared statements, connection pool sized for the consumer concurrency, and `max.poll.records` tuned in config.
- Report the actual time and hardware honestly.

### 12.5 Observability

- Micrometer counters tagged by topic: `received`, `accepted`, `rejected`, `retried`, `parked`.
- Consumer lag in Kafka UI; per-topic lag also exposed to the console monitoring panel.
- Structured logs include messageId, recordIndex, eventKey, outcome, reasonCode, caseId.

### 12.6 Configuration

All timeouts, retry intervals, batch sizes, archive root, SMTP host, digest time, directory path and converter batch size live in `application.yml`, with overrides per profile.

### 12.7 Quality

- At least 80% line coverage on new code; Sonar or equivalent with no blocker or critical issues.
- Testcontainers integration tests for Kafka and the database run in CI.
- AI use recorded in every pull request, with human review on each change.

## 13. Deployment (local)

```mermaid
flowchart LR
    subgraph Laptop[Developer laptop, Docker Compose]
        K[kafka<br/>apache/kafka 3.7.0 :9092]
        KI[kafka-ui :8085]
        O[(oracle free 23.5 :1521<br/>user sentinel)]
        M[mailpit :8025 / :1025]
        KINIT[kafka-init<br/>creates 5 topics]
    end
    APP1[feed-consumer instance 1]
    APP2[feed-consumer instance 2]
    HOSP[hospital service]
    NG[Angular console :4200]
    APP1 --> K
    APP2 --> K
    HOSP --> K
    APP1 --> O
    APP2 --> O
    HOSP --> O
    HOSP --> M
    NG --> HOSP
    KI --> K
    KINIT --> K
```

Start with `docker compose up -d`. Reset with `docker compose down -v && docker compose up -d`. If Oracle will not run (ARM or memory), use PostgreSQL 16, keep SQL portable and note it in the demo. No cloud services.

## 14. Test strategy and acceptance traceability

| AT | Test | Pass when | Built from |
|---|---|---|---|
| AT-1 | Publish three topic files in order | 1,205 rows match, 0 mismatches | C2, C3, C5, scorer |
| AT-2 | Workflow state after first run | `CONTROL_EVENT` = initial final state (619 events) | C4 |
| AT-3 | Hospital cases opened | 37 cases match on message, record, class, reason | C3, C8 |
| AT-4 | Work the Hospital | 645 events; 26 REPLAYED, 11 DISCARDED | C8, C10, C12 |
| AT-5 | Dual run | Differences = the 27 expected rows | C11, dual-run profile |
| AT-6 | Publish everything again | Only `DUPLICATE_DELIVERY_IGNORED`; no new rows or cases | Section 12.1 |
| AT-7 | Volume feed | 50,000 `ACCEPTED_CREATE` in under 10 minutes | Section 12.4 |
| AT-8 | Database stopped 30 s mid-run | No loss; cases open after five failures | Section 12.3 |
| AT-9 | Six star-schema queries | Correct on loaded data | Section 8.3 |
| AT-10 | Console end to end (Playwright) | Find, review, edit, replay, discard; full audit trail | C12 |

Layers: unit tests for each check and each state transition; Testcontainers integration for consumer, store and Hospital; contract tests against the JSON Schema; Playwright for the console; the scorer in CI after every merge.

## 15. Delivery plan and roles

| Role | Owns |
|---|---|
| Architect (practice lead) | Setup, design decisions, questions log, review, demo |
| Java lead | Consumer, validator, outcome log, transaction boundaries |
| Java dev 1 | Hospital service: state machine, retry, DLQ, replay, alerts |
| Java dev 2 | Star schema, Liquibase, workflow engine, six queries |
| Angular lead | Console: list, detail, monitoring |
| Full-stack | Converter for four formats, dual-run reconciliation |
| QA | Testcontainers, Playwright, volume and resilience tests, daily scoring |

Suggested build order: (1) Docker stack, Liquibase, envelope classes; (2) happy path to `CONTROL_EVENT` and fact rows, first score run; (3) validator checks in order, re-scoring after each group; (4) Hospital cases, DLQ, state machine, replay, auto-replay; (5) console and alerts; (6) converter and dual run in parallel from day 1; (7) idempotency, two-instance ordering, database-down and volume tests. Day 5 is the first score run; freeze on day 8; demo on day 10.

## 16. Risks

| ID | Risk | Mitigation |
|---|---|---|
| R1 | Messages are keyed by the first record only, so versions of one event in different messages can be processed in parallel, giving wrong outcomes such as `NO_OPEN_EVENT` or `STALE_IGNORED` instead of `ACCEPTED_UPDATE` | Run AT-1 with a single ordered publisher; converter phase barriers; consider a short consumer-side wait-and-retry for `NO_OPEN_EVENT` (question Q4) |
| R2 | Non-blocking retry reorders an event's versions | In-place backoff plus retry-topic markers (section 12.3) |
| R3 | Replay blocked by messageId dedup | Fresh replay messageId (section 9.3) |
| R4 | Legacy and Kafka paths collide in one database | Separate schema and profile (section 11.3) |
| R5 | Oracle Free does not run on the laptop | PostgreSQL 16 fallback, portable SQL |
| R6 | Throughput target missed | Batch inserts early; run a 5,000-record rehearsal on day 4 |
| R7 | Manifest disagrees with spec | Log as a spec question; do not hide the mismatch |

## 17. Decisions and open questions

| ID | Question | Status | Notes |
|---|---|---|---|
| D-1 | Should the converter output cover only clean legacy data? | **Decided: yes** | Defects exist only in the Kafka feed. The 27 expected differences are events the Kafka path has not accepted yet, plus `TF-45991804` |
| D-2 | Is `RULE_BREACH_01` really "reject then discard" for every case? | **Undecided** | See below |
| D-3 | How does the converter set `lastModified` and `messageId`? | **Recommended** (section 11.3) | Pass source `lastModified` through; deterministic content-hash `messageId`; fixed `generatedAt` |
| Q4 | Out-of-order delivery across partitions (R1) | Open | Options: accept and rely on ordered publishing, or a bounded wait-and-retry before opening `NO_OPEN_EVENT` cases |
| Q5 | Credit `Modified` timezone | Open | Assumed UTC |
| Q6 | Dual-run isolation approach | Recommended | Separate schema, consumer group and topic suffix |

### D-2: options for `RULE_BREACH_01`

The manifest marks all three cases "expected: discard", and all three are credit-desk records, so a source-side defect in one layout is plausible.

| Option | Behaviour | Effect on tests | Trade-off |
|---|---|---|---|
| A. Park then operator discard (manifest default) | Normal VALIDATION case; operator discards with reason | AT-3 gets 37 cases; AT-4 counts 11 discards | Matches the spec literally; some manual effort |
| B. Park then system auto-discard | Case opens, then the system discards it with reason "Not a breach: breachValue not above limitValue", actor SYSTEM | AT-3 still sees 37 cases; the Hospital discard step changes (8 manual discards plus 3 automatic) | Less manual work; hides a possible source defect unless reported |
| C. Ignore and log | No case | Breaks AT-3 (34 cases) and the "nothing dropped silently" rule | Not recommended |

**Suggested path while undecided:** implement A, and make the suggested disposition configurable per reason code (for example `hospital.suggested-action.RULE_BREACH_01: DISCARD`), so the console pre-fills the discard reason with one click. Switching to B later is then configuration plus a system-actor audit entry, not a redesign. Also report the per-source rate of `RULE_BREACH_01` in the monitoring panel so the credit-desk pattern stays visible.

## 18. Glossary

| Term | Meaning |
|---|---|
| Envelope | One JSON message: header plus a list of records, each with common, mandatory and extra blocks |
| Hospital | Case management for failed records: triage, fix, replay or discard |
| DLQ | Dead-letter topic `sentinel.feed.dlq` |
| Referential wait | Case opened because a person is not yet in the directory; replays on load |
| Dual run | Legacy files converted to envelopes and run through the same pipeline for comparison |
| Protected field | `isTechnical` on MANDATE_BREACH: set at creation, owned by Sentinel afterwards |
