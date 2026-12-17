# Low-Level Design: `sentinel-feed-service`

Component LLD for Project Sentinel. Covers HLD C2, C3 (checks not supplied by `sentinel-contract`), C7 and C13; validator placement is confirmed against the existing contract LLD.

| Item | Value |
|---|---|
| Repo | `sentinel-feed-service` |
| Owners | Java lead (consumer, validator, outcome log and transaction boundaries; HLD 15); named person **to confirm** |
| Estimate | 38 hours (section 7) |
| Depends on | `sentinel-contract` 1.0.0; `sentinel-store` transaction/workflow/persistence APIs; Kafka topics and database; pack feed, expected and directory files; unresolved decisions in `SENTINEL_CONTEXT.md` |
| Status | Draft v1; not independently reviewed. Cross-repo packaging and transaction boundaries marked **to confirm** |

---

## 1. Purpose and scope

Implement the BRD Spec A/B feed path: consume the common envelope topics, apply the checks not owned by `sentinel-contract`, coordinate per-record persistence and commit Kafka offsets only after durable processing. This repo contributes to AT-1, AT-3, AT-5, AT-6, AT-7 and AT-8; it does not own the Hospital UI or star-schema migrations.

**In scope:**
- Spring Kafka consumers for sign, alert and breach topics; per-topic consumer groups and replay-compatible handling.
- Check 4, checks 6-7 and the directory decision for check 12, using `sentinel-contract` for checks 1-3 and 5. The store applies checks 8-11 and owns workflow mutation transactionally.
- Routing accepted, ignored, rejected, referential-wait and transient outcomes to the store transaction boundary.
- Offset acknowledgment, retry/DLQ publication, dual-run profile, metrics, tests and a runbook.

**Out of scope:**
- Envelope POJOs, JSON Schema and checks 1-3/5 (`sentinel-contract`).
- Liquibase schema, fact persistence, workflow persistence, export views and archive writer (`sentinel-store`).
- Hospital lifecycle, edit/discard operations, directory orchestration, alerts and REST API (`sentinel-hospital-service`).
- Legacy parsing and dual-run publishing (`sentinel-converter`); this service only consumes its compatible `.dual` topics/profile.
- Kafka/database provisioning, end-to-end scorer and CI orchestration (`sentinel-platform`).

## 2. Interfaces with other repos

The contract, store and platform LLDs exist in this workspace. The `sentinel-converter` design exists under the workspace folder `sentinel-convertor` (spelling differs from the canonical repo name). No unsupported HTTP endpoint or independently committed transaction boundary is assumed.

| Counterpart | What this repo provides | What this repo needs from them | Status |
|---|---|---|---|
| `sentinel-contract` | Calls the parser, schema validator and Kafka conventions; provides ordered business/state decisions to the store | Maven artifact `com.meridian.sentinel:sentinel-contract:1.0.0`; `EnvelopeParser.parse(byte[])`, `RecordSchemaValidator.validate(modelCode, record)`, `ParseOutcome`, typed envelope model and `KafkaConventions` | Artifact is specified in its LLD and `pom.xml`; feed build/install compatibility **to confirm** |
| `sentinel-store` | Supplies ordered validation results, envelope/record data, delivery identity, raw archive path and Kafka coordinates | A transaction-participating operation that checks completed-message status before invoking feed validation, then writes outcomes, progress, facts and cases atomically in that transaction; `FACT_EXTRA_FIELD` failures must not roll back the main record | **to confirm**: packaging, Spring bean boundary and concrete implementation of the agreed atomic callback |
| `sentinel-hospital-service` | Opens rejected/transient cases through the store transaction boundary; passes through the `RULE_BREACH_01` reason unchanged; accepts replayed events from the original topics | The Hospital service consumes shared case/audit data and republishes edited/original records with a fresh message ID and `replayed-from` header (BRD Spec D; HLD 9.3); D-2 suggested disposition belongs to Hospital, not feed | Shared schema/event contract **to confirm**; no direct HTTP call is specified |
| `sentinel-platform` | Exposes the consumer and health/metrics endpoints for local runs and scoring | Kafka topics, database, test harness and profile wiring (HLD 5, 13-14) | Platform repo exists; stack prerequisites and integration remain **to confirm** |
| `sentinel-converter` | Consumes the same envelope topics in normal and dual-run modes | Clean v1.0 envelopes; `.dual` topic suffix, isolated consumer groups and the matching database schema/profile for AT-5 | **to confirm** with converter/store owners; current folder is named `sentinel-convertor` |

### 2.1 Store transaction boundary

The store exposes `RecordTransactionService.processDeliveryBatch(...)`, `processRecord(...)` and `processEnvelopeFailure(...)`; these coordinate progress, outcome, workflow and case writes in Spring transactions. The feed must not call a remote Hospital endpoint and then claim those writes are atomic. A same-process library artifact, transaction proxy and production handler wiring have PostgreSQL evidence at IG-2; Oracle is unverified. An HTTP or separate-process boundary is not interchangeable without a revised transaction/idempotency design.

The BRD requires check 4 before check 5. The user-selected design is a store-owned atomic check-and-process operation: return a completed-delivery duplicate result without invoking feed validation; otherwise invoke the feed callback and process its records in the same store transaction. The callback and feed adapter have PostgreSQL transaction evidence at IG-2a and IG-2. Do not run check 5 before the duplicate decision or create a separately committed reservation.

The store's `WorkflowEngine` applies checks 8-11 before calling the feed's directory decision within the same transaction. For a new CREATE it provisionally inserts the unique event key before the callback and removes it on referential rejection; this arbitrates concurrent CREATEs without a separately committed preflight. This user-selected store-first design deviates from the original feed-first orchestration. Focused PostgreSQL concurrency and rollback tests passed; Oracle remains unverified.

## 3. Repo structure

```text
sentinel-feed-service/
  pom.xml                              Java 17 / Spring Boot 3.3; dependency versions managed centrally
  .gitattributes, .editorconfig
  config/
    application.yml                   normal consumer, retry, archive and metrics settings
    application-dual-run.yml          topic/group suffix and isolated store profile
  scripts/
    doctor.ps1                        read-only tool and port preflight
  docs/                               LLD, implementation plan and runbook
  data/pack/                          byte-identical kafka/, expected/, contract/ and reference/ test fixtures
  src/main/java/com/meridian/sentinel/feed/
    FeedServiceApplication.java
    config/                           typed consumer, retry and dual-run settings
    consumer/                         one listener per model topic; manual ack after durable processing
    processing/                       envelope coordinator and ordered record loop
    validation/                       checks 4, 6, 7 and state-dependent checks 8-12
    persistence/                      adapter to the store's transaction API
    retry/                            in-place error handler, retry marker and DLQ sidecar publisher
    observability/                    topic-tagged Micrometer counters and health details
  src/test/java/                      unit, golden-pack and integration tests
```

The feed repo must not carry a second copy of the envelope schema or create store-owned tables. Test fixtures are copies of only the pack files named in section 5 and are compared byte-for-byte to the source pack.

## 4. Design

### 4.1 Consume and order messages

Use three model-topic listeners: `sentinel.feed.sign`, `sentinel.feed.alert` and `sentinel.feed.breach`. `KafkaConventions` from the contract library supplies the model-to-topic mapping, headers, key rule and retry/DLQ topic names. Each topic has its own consumer group; two instances may join each group. A message key is the first record's `eventKey` (BRD Spec A). Configure concurrency and poll/batch values; do not rely on defaults for delivery behavior.

For each Kafka delivery:
1. Retain the exact bytes, topic, partition, offset and headers for rejection reporting and archive integration.
2. Call `EnvelopeParser.parse` for checks 1-3. Archive a rejected payload using its Kafka timestamp's UTC date, then send the failure to the store transaction. Because the rejection type exposes no trusted header, use the raw SHA-256 identity and export ID `UNPARSEABLE`, including for parseable rejections. Null payloads and missing timestamps fail without acknowledgment.
3. Perform check 4 once per delivery, before record schema validation. For a successfully parsed envelope, the delivery identity is exactly `header.messageId`. The current rejection type exposes no trustworthy header ID, so rejected envelopes use the raw-byte SHA-256 identity. If already complete, record only `DUPLICATE_DELIVERY_IGNORED` and stop processing that delivery. Header identity extraction remains **to confirm** with the contract owner.
4. For each record in index order, call `RecordSchemaValidator` for check 5, then checks 6 and 7, then checks 8-12 against the transactionally consistent store/directory state.
5. Commit the Kafka offset only after every record's store transaction (including any case and outcome writes) has completed. On a database/transaction failure, do not acknowledge the delivery; redelivery must resume from durable per-record progress.

Check 6 rejects a repeated `eventKey` within one envelope. Check 7 implements `RULE_SIGN_01..03`, `RULE_ALERT_01` and `RULE_BREACH_01..02` exactly as BRD Spec B and `contract/validation_rules.csv` define. Checks 8-12 preserve the specified first-failure order: existing CREATE ignored; unknown UPDATE/CLOSE; stale timestamp; closed-event guard; directory lookup. In particular, a stale closed event returns `STALE_IGNORED`, not `EVENT_CLOSED`.

### 4.2 Routing and persistence

The store owns checks 8-11, typed rows, workflow transitions, message progress, outcome logging, archive paths and transactional case creation; the feed supplies the directory decision through the transaction-scoped callback after those checks. Per-record failures at checks 5-7 produce rejected facts/outcomes and cases. The user resolved OI-10: validation failures at whole-envelope checks 1-3 create a rejection outcome and progress, without a fact, Hospital case or DLQ copy. Original bytes remain archived; transient retry exhaustion retains its case and DLQ path. `CREATE_EXISTING_IGNORED` and `STALE_IGNORED` are recorded outcomes, not Hospital cases. Referential failures become waiting cases; the directory/Hospital owner triggers later replay.

Use the store's `FeedRecordInput` with the original header/record, index, topic/partition/offset, received timestamp and archive path. Call `processRecord` for record outcomes and `processEnvelopeFailure` for checks 1-3. The coordinator archives raw bytes before persisting a rejected envelope and supplies its committed result, without a case ID, to the notification handler. The raw-hash/`UNPARSEABLE` fallback is user-approved pending the P3 decision in the Open decisions section of `SENTINEL_CONTEXT.md`.

The archive writer is store-owned (HLD 5, 8.4). The feed may only acknowledge a rejected message after raw bytes are durably archived and the corresponding store transaction commits. For record-level validation failures, publish the DLQ copy with reason, failure class, source topic, partition, offset and case identity as an error sidecar (BRD Spec D; HLD 6-7). Whole-envelope validation failures are audit-only under the user's OI-10 decision. The selected same-process integration stages applicable sidecars in the case transaction, then publishes pending entries before acknowledgment. Publication is at least once: downstream consumers must deduplicate by the stable sidecar key. A failed DLQ send must be visible and must not turn a failed database transaction into an acknowledgment.

The store must isolate recoverable `FACT_EXTRA_FIELD` write failures so the main record, outcome and workflow/case effects can still commit (BRD NFR; HLD 8.1 and 12.5; store LLD 4.1-4.2). The feed/store integration test must inject such a failure and prove the record remains durable and the offset advances only after the main transaction commits. A connection-fatal failure remains retryable and must roll back the whole transaction.

For `RULE_BREACH_01`, the default is to keep a validation case and preserve the reason; the feed does not auto-discard or choose an operator action. Context D-2's recommended configurable suggested disposition (`hospital.suggested-action.RULE_BREACH_01: DISCARD`) belongs to the Hospital/console boundary and remains undecided.

### 4.3 Retry and recovery

Database/downstream failures use the Spring Kafka in-place error handler so the source offset stays uncommitted and per-partition order is preserved (HLD 12.3). Publish a visible marker to `sentinel.feed.retry` for each retry attempt. Plan default: attempt 1 runs immediately; attempts 2-5 follow waits of 2, 5, 10 and 20 seconds; after attempt 5 fails, persist one transient outcome/case and park the message with a DLQ sidecar. The HLD's 40-second delay is unused under this five-total-attempt default. If P4 instead means five retries, there are six total attempts with waits 2, 5, 10, 20 and 40 seconds, and the case opens after attempt 6. The practice lead must confirm which interpretation applies. Do not block unrelated partitions longer than the configured policy.

Persist message and record progress with each record's outcome in the same DB transaction. A completed delivery produces no new facts or cases on redelivery; the only additional outcome is `DUPLICATE_DELIVERY_IGNORED` (AT-6). For a repeated parsed envelope, assert that the identity is `header.messageId`; for repeated validation-rejected bytes, assert the same raw SHA-256, one original rejection outcome, no case/fact and only the duplicate outcome on redelivery. Incomplete multi-record deliveries resume at the first uncommitted record. The feed stops the delivery after the store reports `DUPLICATE_DELIVERY`.

### 4.4 Dual-run and ordering limits

The converter expects a `dual-run` profile with topic suffix `.dual`, separate consumer groups, and a store/database schema isolated from the normal feed (context Q6; converter LLD section 2). The converter creates the `.dual` topics according to its current LLD; topic provisioning ownership is **to confirm**. AT-5 comparison remains a converter/platform integration result, not a feed-owned test.

When store integration is enabled, the dual profile selects the pre-existing dual schema on the Hikari pool and for Liquibase. Startup requires an explicitly declared, different normal schema and verifies the selected PostgreSQL schema before the datasource is used; Oracle and non-Hikari pools are not supported by this guard. The normal-schema declaration must match the normal deployment. Retry and DLQ topics remain shared; input topics and store schemas are isolated.

Kafka preserves order only within a partition. Because an envelope is keyed by its first record, a later record in a multi-event envelope can share an event key with a message on another partition (HLD 12.2, Q4/R1). Use the ordered pack publisher and converter phase barrier for their specified runs; the store's row locking prevents lost updates but is not a cross-partition sequencing guarantee. Any bounded wait for `NO_OPEN_EVENT` is an open decision, not an implicit retry.

### 4.5 Observability

Expose Micrometer counters tagged by topic for `received`, `accepted`, `rejected`, `retried` and `parked`. Count received processing attempts, committed applied outcomes, successful retry-marker sends and successful DLQ sends respectively; duplicate or ignored outcomes are not accepted/rejected, and at-least-once re-publication counts again. Kafka client fetch-lag gauges use restored original feed topic tags and represent consumer position, not committed group offsets; platform group-lag verification remains separate. Structured logs carry message ID, record index, event key, outcome, reason, partition/offset and case ID where available; do not log payloads or raw bytes. Health reports listener state, assignment for each listener, locally observed blocked partitions, store connectivity and Kafka cluster reachability; blocked state is process-local and an idle instance with no assignment reports out of service. Management HTTP binds to loopback by default and exposes unauthenticated health details and metrics; restrict access before changing the bind address.

## 5. Test strategy

| Layer | Where it lives | Tooling | What it covers | Runs |
|---|---|---|---|---|
| Unit | `src/test/java/.../validation`, `processing`, `retry` | JUnit 5, Mockito | First-failure order; checks 6-12; no-ack on transaction error; retry boundary | Every change |
| Golden pack | `src/test/java/.../pack` | JUnit 5, `data/pack` fixtures | Expected outcomes and case routing for feed-owned checks | Every change; AT-1/3 comparison |
| Component | `src/test/java/.../consumer` | Spring test, embedded/stand-in Kafka and store adapter | Listener routing, offsets, partition handling, DLQ marker and duplicate resume | Every change |
| Database/Kafka integration | `src/test/java/.../integration` | Testcontainers once available | Real store transaction, rollback, progress, recoverable `FACT_EXTRA_FIELD` failure, two consumer instances, DB-down recovery | CI/integration gates |
| Performance | `src/test/java/.../performance` | generated 50,000-record feed | AT-7 under 10 minutes; record actual environment and throughput | Before release |

**Acceptance traceability** (BRD section 12; HLD section 14):

| AT or requirement | Covered by | Fixture from the pack | Needs other repos |
|---|---|---|---|
| AT-1 (contributes) | Ordered three-topic golden run; compare all expected outcome rows | `kafka/*.jsonl` (60 messages; 1,257 record arrays in JSON-valid lines; 1,250 records dispatched after contract checks 1-3 on the current copied fixtures); `expected/expected_outcomes.csv` (1,205 rows). The approved feed-specific snapshot accounts for OI-3 and OI-13; unchanged-pack alignment remains open. | contract, store, platform |
| AT-2 (contributes only) | Before Hospital work, export and compare the initial state exactly; assert 619 `CONTROL_EVENT` rows | `expected/expected_final_state_initial.csv` (619 rows) | store owns state/export; platform owns runner; feed supplies ordered input |
| AT-3 | Validation case routing and failure class/reason comparison | `expected/expected_hospital_cases.csv` (37 rows); the approved feed-specific initial-case snapshot has 33 rows, excluding four envelope cases under OI-12. Unchanged-pack and Hospital alignment remain open. | contract, store, Hospital, platform |
| AT-4 (replay compatibility) | Consume a fresh-ID replay on the original topic and revalidate it | `expected/expected_final_state_after_hospital.csv` (645 rows); directory late-user fixture (8 rows) | store, Hospital, platform |
| AT-5 (profile contribution) | Verify `.dual` topic/group/schema isolation; converter owns reconciliation | `expected/expected_dual_run_differences.csv` (27 rows) | converter, store, platform |
| AT-6 | Redeliver all feeds; assert parsed identity is `header.messageId`; malformed replay has stable raw hash, no second case/fact and only a duplicate outcome | `expected/expected_outcomes.csv`; repeated message in `kafka/*.jsonl` | contract, store, platform |
| AT-7 | Run 50,000 accepted records and measure elapsed time (<10 minutes) | pack `tools/gen_volume.py` | store, platform; real benchmark gate |
| AT-8 | Stop database for 30 seconds; verify no loss, no early transient case, then recovery | feed fixtures and generated fault-injection input | store, platform, Hospital |
| Per-event ordering (BRD NFR) | Two instances, three partitions; verify same-key order and document multi-record limitation | ordered `kafka/*.jsonl` | platform, store |
| Observability (BRD NFR) | Assert counter deltas and topic tags for receive/accept/reject/retry/park | feed fixtures | platform |

`probe_pack.py` counts records in JSON-valid JSONL arrays but does not apply the contract parser. The current copied fixtures include three contract-invalid envelopes (sign offset 28 `MODEL_WORKFLOW_MISMATCH`, alert offset 16 `CONTRACT_UNSUPPORTED`, breach offset 12 `ENV_INVALID`) and one malformed alert line; these are routed as whole-envelope failures and contribute no record dispatches. The counts above were verified by the Phase 2 consumer tests.

## 6. Configuration

All deployment-specific values belong in `application.yml` or a named profile. Topic identifiers and header names come from the contract library and must not be redefined.

| Key | Default | Notes |
|---|---|---|
| `spring.kafka.bootstrap-servers` | `127.0.0.1:9092` | HLD local broker; override per environment |
| `sentinel.feed.consumer.group-prefix` | `sentinel-feed` | One derived group per model topic; exact IDs **to confirm** with platform/converter |
| `sentinel.feed.consumer.concurrency` | `1` | Scale with two service instances and three partitions; configurable |
| `sentinel.feed.consumer.max-poll-records` | **to confirm** | Tune against message sizes and AT-7 |
| `sentinel.feed.consumer.ack-mode` | `MANUAL` | Commit only after durable per-record processing |
| `sentinel.feed.retry.backoff-seconds` | `[2, 5, 10, 20, 40]` | HLD 12.3; with five total attempts, only 2/5/10/20 are used; 40 applies if P4 selects five retries |
| `sentinel.feed.retry.max-attempts` | `5` | Attempt 1 immediate; then waits 2/5/10/20; park after attempt 5 fails. P4 **to confirm** |
| `sentinel.feed.archive.root` | `./archive` (provisional) | Store owns file writer; deployment path must be shared and writable and remains **to confirm** |
| `sentinel.feed.dual-run.topic-suffix` | `.dual` | Dual profile only; converter/platform topic provisioning **to confirm** |
| `sentinel.feed.dual-run.group-suffix` | `.dual` | Isolate consumer offsets from normal run |
| `sentinel.feed.dual-run.store-schema` | `sentinel_dual` | Q6 recommended; exact schema/profile **to confirm** with store |
| `sentinel.feed.dual-run.normal-store-schema` | Required with dual store enabled | Actual normal deployment schema; must differ from the provisioned dual schema |
| `management.endpoints.web.exposure.include` | `health,metrics` | Unauthenticated actuator endpoints bind to loopback port 8081 by default; deployment access **to confirm** with platform |

## 7. Task breakdown and estimate

Planning estimates only; HLD section 15 assigns this work to the Java lead. Do not treat hours as measured delivery time.

| # | Task | Hours | When |
|---|---|---:|---|
| 1 | Bootstrap Spring application, config binding and explicit contract/store adapter boundaries | 4 | Build order 1 |
| 2 | Implement three Kafka listeners, message coordination, whole-envelope routing and offset rules | 5 | Build orders 2-3 |
| 3 | Implement check 4, checks 6-7, ordered failure results and validation/DLQ sidecar routing | 5 | Build order 3 |
| 4 | Implement checks 8-12 against store workflow/directory state, including ordering subtleties | 6 | Build orders 2-4 |
| 5 | Integrate per-record store transaction, message progress, raw archive contract and post-commit acknowledgment | 5 | Build orders 1-2 |
| 6 | Implement in-place retries, retry markers, transient exhaustion and parked-message behavior | 4 | Build orders 4 and 7 |
| 7 | Prove duplicate delivery, multi-record recovery, dual-run isolation and two-instance behavior | 5 | Build orders 6-7 |
| 8 | Metrics, AT-1/3/6 golden checks, volume/resilience tests and quality gates | 4 | Build order 7 |
| | **Total** | **38** | |

Start with task 1 because the real store/contract boundary and check-4 ordering affect every later listener and test. Tasks 2-8 depend on those boundaries; integration tests remain blocked until the gates in the plan are met.

## 8. Risks and open questions

| ID | Item | Mitigation or decision needed |
|---|---|---|
| P1 | Store is a separate Spring Boot repo; current atomic transaction API has no documented published library boundary | Confirm same-process bean/module packaging and one transaction manager with store owner; do not invent HTTP or claim cross-service atomicity |
| P2 | Check 4 must precede check 5; the older per-record operation receives a validation result before its internal progress check | The delivery-wide callback has scoped PostgreSQL evidence at IG-2a; full IG-2 remains blocked on remaining integration |
| P3 | HLD 12.1 conflicts with BRD AT-6 for checks 1-3; rejected-envelope parser output may not expose `header.messageId` | Use a trustworthy `header.messageId` when available and `RAW_SHA256` otherwise; confirm extraction and identity policy with practice lead and contract owner |
| P4 | “Fifth failure” may mean five attempts or five retries | Default to five total attempts: immediate attempt 1, then waits 2/5/10/20 before attempts 2-5; the 40-second wait applies only if five retries/six total attempts are chosen |
| P5 | The first-record Kafka key cannot guarantee order for every event in a multi-record envelope across three partitions | Use ordered publisher/barriers for golden and dual-run; define and test a bounded `NO_OPEN_EVENT` policy before claiming general ordering |
| P6 | Retry marker/DLQ publication and DB transaction cannot be atomically committed together | Define idempotent marker key, retry behavior and observable send failure; never acknowledge before DB work commits |
| P7 | Platform stack prerequisites and integration are unverified; converter workspace folder is misspelled; ports, group IDs and dual-schema wiring are not jointly confirmed | Keep integration gates BLOCKED; align with platform, store and converter owners before real integration |
| P8 | Pack inventory and document lint scripts could not run because Python launcher/runtime is unavailable | Plan records PowerShell-derived counts; rerun official `probe_pack.py` and `check_plan.py` when Python 3 is available |
| P9 | Feed validator ordering and store-owned workflow mutation overlap for checks 8-12 | Agree one ordered state/lookup API and transaction-time recheck with store owner; gate IG-2 |
| P10 | D-2 `RULE_BREACH_01` suggested disposition is undecided | Feed preserves the rejection; Hospital owns the recommended configurable `DISCARD` suggestion; confirm with Hospital owner/practice lead |
| P11 | BRD Spec D broadly says validation checks 1-7 create a fact | User resolved OI-10: checks 1-3 use rejection outcome and progress only, without fact, case or DLQ; retain archive and separate transient recovery |

## 9. Definition of done

- Checks 4 and 6-12 return the BRD reason/outcome in the specified first-failure order, with negative tests for each rule group.
- Checks 1-3 and 5 are delegated to `sentinel-contract`; no duplicate schema or validation implementation exists here.
- Each record's outcome, fact/workflow mutation and any case use one store transaction; Kafka offsets advance only after durable completion.
- Recoverable `FACT_EXTRA_FIELD` write failure does not block the main fact/outcome/workflow/case transaction; connection-fatal failure rolls back and withholds the offset.
- Invalid envelopes and rejected records are archived/routed without logging payloads; a failed persistence or DLQ path is explicit and recoverable.
- AT-1, AT-3 and AT-6 golden comparisons pass; AT-2 exports exactly 619 initial `CONTROL_EVENT` rows before Hospital work; AT-7 and AT-8 have measured real-stack evidence before release (integration gates).
- Duplicate and partial multi-record redelivery create no duplicate facts/cases; per-topic counters and consumer lag are observable.
- New-code line coverage is at least 80%; CI/integration suite has no blocker/critical findings (BRD NFR).
- The runbook gives start, test, profile, verify, recovery and troubleshooting steps; unresolved decisions and blocked gates remain visible.
