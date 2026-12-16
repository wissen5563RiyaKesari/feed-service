# Implementation Plan: `sentinel-feed-service`

Executable, phase-by-phase plan for building `sentinel-feed-service` (HLD components C2, C3 contribution, C7 and C13). This plan is the durable handoff; the current checkout was restarted at Phase 0 because prior implementation artifacts were absent.

| Item | Value |
|---|---|
| Component | `sentinel-feed-service` (repo root `<USER_PROFILE>\project-sentinel\sentinel-feed-service`) |
| Design inputs | [LLD](./LLD_sentinel-feed-service.md), [Project_Sentinel_HLD.md](../../docs/Project_Sentinel_HLD.md), [SENTINEL_CONTEXT.md](../../docs/SENTINEL_CONTEXT.md), [brd_extracted.md](../../docs/brd_extracted.md) |
| Mock data pack (source) | `<USER_PROFILE>\project-sentinel\sentinel-pack` |
| Plan status | Local phases 0-9 and IG-2 DONE; IG-1, IG-3 through IG-6 and QG-1 remain BLOCKED |
| Effort | 38 h (LLD tasks 1-8) plus 4 h not in the LLD (2 h bootstrap and 2 h hand-over) = 42 h |
| Precedence on conflict | BRD, then pack files, then HLD, then LLD, then this plan's decisions (section 3) |

---

## 0. How to use and track this plan

1. **Resume procedure**:
   1. Read section 6 and find the first phase in execution order that is not `DONE`.
   2. Run `.\scripts\doctor.ps1` from the repo root; resolve or explicitly record missing prerequisites before side effects.
   3. Read that phase and the relevant LLD sections, complete the first unchecked task, run its verification and append evidence.
2. Task markers are `[ ]` not started, `[~]` in progress, `[x]` done and verified, `[!]` blocked with the reason. Phase states are `TODO`, `DOING`, `DONE`, `BLOCKED`.
3. A task is `[x]` only after its verification passes and an evidence row is appended in section 11. No evidence means not done.
4. A phase is `DONE` only after all tasks pass, the exit gate passes and a `Phase N gate` evidence row exists. Update tracker and Current position together.
5. Record a deviation before departing from this plan; do not silently change a decision in section 3.
6. Destructive actions (deleting files, Kafka topics, schemas, volumes or Docker resources) need the user's explicit approval for that specific action. Record it in section 12; approval does not carry forward.
7. This file is the durable source of truth; session todos are only a temporary mirror. Do not commit or create a branch without an explicit request.
8. Use Windows PowerShell 5.1. Python commands use `py -3` only after it is installed; `python` currently resolves to a Microsoft Store stub. Do not use bare `bash`; Git Bash is not installed. No tool or dependency installation is part of the baseline probe.
9. Run `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` before marking a phase done. Python 3.15.2 and Maven 3.10.3 are now installed in user scope; see the deviation and evidence logs.

---

## 1. Scope

**In scope** (LLD sections 1 and 4): Kafka consumers, feed-owned validation checks, store transaction orchestration, retries/DLQ, offset handling, dual-run profile, metrics and tests.

**Out of scope**: contract parser/schema checks 1-3 and 5 (`sentinel-contract`); schema migrations, workflow persistence, archive writer and store exports (`sentinel-store`); Hospital REST/state machine and directory orchestration (`sentinel-hospital-service`); legacy conversion (`sentinel-converter`); Kafka/database Compose and end-to-end scoring (`sentinel-platform`).

**Self-sufficiency rule.** Unit and golden tests use byte-identical pack fixtures and test doubles for contract/store boundaries. Real Kafka, store transaction, Hospital replay, dual-run reconciliation and performance claims require the integration gates in section 8 and cannot be marked complete on stand-ins alone.

## 2. Verified environment baseline (checked 2026-12-14)

The prescribed read-only probe instructions are in the skill's `references\environment-baseline.md`. Environment and pack facts below were re-probed for the Phase 0 restart; the official `probe_pack.py` completed successfully.

The current workspace and pack paths exist. The historical `D:\Projects\sentinel\...` paths and tool availability recorded in `SENTINEL_CONTEXT.md` do not match this runtime; use the current C: baseline and do not treat the context's machine-specific claims as current.

### 2.1 Toolchain

| Item | Found | Implication |
|---|---|---|
| OS and shell | Windows NT 10.0.26300; Windows PowerShell 5.1.26100.10248 | Use PowerShell 5.1-compatible syntax and Windows paths |
| Java | OpenJDK 17.0.21.1 LTS at `<USER_PROFILE>\java17\jdk-17.0.21.103-hotspot\bin\java.exe` | Matches the Java 17 target |
| Python | Python 3.15.2 via `py -3`; launcher at `<USER_PROFILE>\AppData\Local\Programs\Python\Launcher\py.exe`; `python3` resolves to the WindowsApps alias | Use `py -3` for `probe_pack.py` and `check_plan.py` |
| Maven | Apache Maven 3.10.3 at `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd` | Build tool available; no project dependencies have been installed |
| Docker | Baseline probe found CLI missing; recheck 2026-12-14 confirms Docker Desktop 4.102.0 and Docker Engine 29.10.1 are responding (`linux/amd64`) | Docker runtime is available; container inventory and Kafka/database/Testcontainers readiness remain unverified |
| Node/npm | Missing; not required for this Java component | No direct impact |
| Git/Git Bash | Baseline probe found Git missing; recheck 2026-12-14 confirms Git 2.56.1 at `<USER_PROFILE>\AppData\Local\Programs\Git\cmd\git.exe`. The feed directory is not a Git worktree; Git Bash is absent at `C:\Program Files\Git\bin\bash.exe` (`bash` resolves to `C:\Windows\system32\bash.exe`). | Git CLI is available, but this component has no repository metadata; do not use the system Bash as Git Bash |
| HLD service ports | None of 9092, 8085, 1521, 1025 or 8025 appeared in the listening-port probe | No observed conflict; Docker state could not be inspected |

### 2.2 Other software on this machine (must be left alone)

| Item | Detail | Handling |
|---|---|---|
| Listening services | Windows listeners were present on system ports; no HLD Kafka/Oracle/Mailpit ports were listed | Do not stop or modify any process |
| Docker containers/images | Docker engine is responding; inventory not inspected | Do not infer that no containers exist; no Docker cleanup or provisioning |
| Existing components | `sentinel-contract`, `sentinel-store` and `sentinel-convertor` directories exist; platform is absent; feed-service now has Phase 0 bootstrap and fixture files, but no Maven build or application source | Read counterpart docs; do not rename or modify other repos |

### 2.3 Pack facts checked against the data (2026-12-14)

`py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\probe_pack.py <USER_PROFILE>\project-sentinel\sentinel-pack` completed successfully. These counts describe the source pack, not parser-accepted dispatch totals.

| Fact | Value |
|---|---|
| `kafka/sentinel.feed.sign.jsonl` | 29 lines; 852 records inside JSON-valid envelope arrays |
| `kafka/sentinel.feed.alert.jsonl` | 18 lines; 140 records inside JSON-valid envelope arrays; one malformed JSON line |
| `kafka/sentinel.feed.breach.jsonl` | 13 lines; 265 records inside JSON-valid envelope arrays |
| Feed total | 60 nonblank message lines; 1,257 records inside JSON-valid envelope arrays |
| `expected/expected_outcomes.csv` | 1,205 data rows; CRLF |
| `expected/expected_hospital_cases.csv` | 37 data rows; CRLF |
| `expected/expected_final_state_initial.csv` / `...after_hospital.csv` | 619 / 645 data rows; CRLF |
| `expected/expected_dual_run_differences.csv` | 27 data rows; CRLF |
| `contract/field_dictionary.csv` / `contract/validation_rules.csv` | 37 / 19 data rows; CRLF |
| `reference/directory_users.csv` / `directory_users_late.csv` | 400 / 8 data rows; CRLF |
| TradeFix legacy input | UTF-16 LE with BOM and semicolon delimiter; converter-owned, not consumed by this service |

The official `probe_pack.py` counts record arrays in JSON-valid JSONL lines; it does not apply the contract parser's checks 1-3. The Phase 2 consumer verification distinguishes raw pack record arrays from records dispatched after `EnvelopeParser` acceptance.

## 3. Decisions locked for this plan

| ID | Decision | Why |
|---|---|---|
| D-P1 | Use `sentinel-contract` for checks 1-3 and 5; feed owns check 4, checks 6-7 and the directory decision for check 12; store applies checks 8-11 and owns transactional workflow mutation | Original feed-first coordination was changed by the user-approved Phase 4 deviation in section 12; scoped PostgreSQL tests passed |
| D-P2 | Store/case/outcome writes must remain in one database transaction; prefer a same-process store bean/library boundary | BRD Spec B and HLD 4.1/8.4 require atomic record effects; current cross-repo packaging is unresolved |
| D-P3 | Use `header.messageId` for parsed deliveries; rejected envelopes use `RAW_SHA256` and export `UNPARSEABLE` when the contract exposes no trusted ID, including parseable rejections | User approved the Phase 5 fallback in section 12; header extraction and the HLD 12.1 conflict still need owner/practice-lead confirmation |
| D-P4 | Retry exhaustion defaults to five total attempts: attempt 1 immediately, then waits of 2, 5, 10 and 20 seconds before attempts 2-5; park after attempt 5 fails | HLD also lists 40 seconds; that delay is unused under five total attempts and applies only if the practice lead selects five retries/six total attempts |
| D-P5 | Golden-data tests use copied pack fixtures and stand-ins; real integration is never considered passed by those tests | Other repos/platform are unavailable or have unresolved interfaces |
| D-P6 | Use `.dual` topic and group suffixes with a separate store schema in dual-run mode | Context Q6 and converter LLD; exact profile/schema creation ownership remains an integration question |
| D-P7 | Store exposes one atomic check-and-process operation: check completed delivery before invoking validation work, then run per-record processing in that same transaction | User decision for OI-2; avoids a separately committed reservation and preserves duplicate-before-schema ordering |

### Open items (defaults are used until the owner decides)

| ID | Question | Default used in this plan | Affects |
|---|---|---|---|
| OI-1 | How is the store's Spring API packaged/injected into feed service while preserving one transaction manager? | Same-process bean/library; no HTTP contract invented | Phases 1, 5; IG-2 |
| OI-3 | Does P3 identity use `header.messageId` for all check 1-3 failures, and how is it obtained when `ParseOutcome.Rejected` exposes no candidate header ID? | User approved retaining raw SHA-256 identity and exported `UNPARSEABLE`; compare rejected-envelope outcomes as a multiset so all four remain visible. Pack/export alignment and practice-lead confirmation remain open. | Phase 7; contract/feed boundary |
| OI-4 | Does â€œfifth failureâ€ mean five attempts or five retries? | Five total attempts: immediate attempt 1, then waits 2/5/10/20 before attempts 2-5; 40 seconds is used only if five retries are selected | Phase 6 |
| OI-5 | How is same-event order guaranteed when multi-record envelopes have different first-record keys? | Ordered fixture publisher and converter phase barrier; bounded wait is not enabled without confirmation | Phase 7; IG-3/5 |
| OI-6 | Who creates `.dual` topics and configures the isolated schema/profile? | Converter creates dual topics; store/platform provide isolated schema | Phase 7; IG-5 |
| OI-7 | What is the durable/idempotent key and failure policy for retry/DLQ sidecar publication? | At-least-once delivery with a deterministic source topic/partition/offset/record-index key; failures remain visible and unacknowledged; downstream deduplication is required and remains unverified | IG-3 |
| OI-8 | Is the store-first state/directory callback portable beyond PostgreSQL? | User confirmed the feed/store interfaces on the store owner's behalf; focused PostgreSQL tests passed, Oracle is unverified | IG-2 |
| OI-9 | How should Hospital present/act on D-2 for `RULE_BREACH_01`? | Keep it a validation case; feed preserves the reason and does not auto-discard. Hospital may expose configurable suggestion `hospital.suggested-action.RULE_BREACH_01: DISCARD` pending owner/practice-lead decision | Phase 3 boundary; IG-4; Hospital/console owner |
| OI-10 | Does BRD Spec D's fact-row rule for validation checks 1-7 include whole-envelope checks 1-3? | User decision verified on PostgreSQL/Kafka: validation-envelope failures create a rejection outcome and idempotency progress only; no fact, Hospital case or DLQ copy. Retain the raw archive and existing transient-failure handling. Pack conflict tracked separately as OI-12. | Phases 2, 5, 6; IG-2 |
| OI-11 | How are exhausted transient failures for whole-envelope parser rejects represented as a transient case atomically with a DLQ sidecar? | Use raw SHA-256 identity and `UNPARSEABLE`; persist a transient case and outbox entry in one transaction. Scoped PostgreSQL/Kafka tests pass; counterpart integration remains unverified | IG-2/IG-3 |
| OI-12 | How should the four validation-envelope cases in the pack's Hospital expectations be reconciled with the user's audit-only decision? | User approved a separate feed snapshot omitting exactly those four cases; do not modify the pack or claim its unchanged Hospital comparison passes. Counterpart alignment remains open. | Phase 8; IG-4 |
| OI-13 | How should a rejected record's overlength event key appear in the outcome export when the store column cannot represent it? | User approved a separate feed snapshot with an empty event key for `TRADEFIX-20261104-000011` record 7, without truncating or changing the pack. Store/export contract alignment remains open. | Phase 8; IG-2/IG-3 |

## 4. Target repository layout

```text
sentinel-feed-service/
  .gitattributes                  LF scripts/config; fixture copies data -text
  .editorconfig
  pom.xml                         Java 17, Spring Boot 3.3, tests and coverage
  config/
    application.yml               Kafka, retry, archive and metrics settings
    application-dual-run.yml      isolated topic/group/schema settings
  scripts/
    doctor.ps1                    read-only tool/port check
  docs/
    LLD_sentinel-feed-service.md
    IMPLEMENTATION_PLAN_sentinel-feed-service.md
    runbook.md
  data/pack/
    kafka/
    expected/
    contract/
    reference/
  src/main/java/com/meridian/sentinel/feed/
    config/
    consumer/
    processing/
    validation/
    persistence/
    retry/
    observability/
  src/test/java/com/meridian/sentinel/feed/
    unit/
    pack/
    consumer/
    integration/
    performance/
```

## 5. Cross-cutting rules (apply in every phase)

1. **Line endings:** `.gitattributes` first; scripts, YAML and SQL use LF; copied data uses `-text` and is never reformatted.
2. **Portable verification:** PowerShell scripts are PS 5.1 compatible. Do not use bare `bash`; no shell script is needed unless a later decision requires one.
3. **Preflight:** verify tool availability, ports and resource ownership before starting a broker/database or writing external files.
4. **Resource ownership:** prefix resources with `sentinel-feed`; never globally prune or delete another component's resources.
5. **No secrets:** only fictional local credentials; no credentials or tokens committed.
6. **Cleanup:** remove only throw-away resources created by the same verification task, after checking ownership. Any destructive cleanup requires explicit user approval for that action.
7. **Tests ship with code:** every rule/handler gets a positive and negative case; verify persisted effects, offsets, counters or exit codes, not a success log.
8. **Configuration:** no hard-coded ports, timeouts, retries, batch sizes or dependency versions; keep values in config/properties.
9. **Transactions:** no Kafka acknowledgment before record effects commit; errors propagate visibly and do not become success-shaped fallbacks.
10. **Evidence:** record command, expected and observed effect per completed task; keep all integration gates `BLOCKED` until real counterpart repos are exercised.

## 6. Phase tracker

| Phase | Name | LLD task | Hours | Depends on | Status | Gate evidence |
|---|---|---:|---:|---|---|---|
| 0 | Repo bootstrap and baseline | not in LLD | 2 | none | DONE | V0.1-V0.3 passed; plan lint passed with 0 errors and 0 warnings |
| 1 | Contract/store boundaries and configuration | 1 | 4 | 0 | DONE | V1.1-V1.2 passed (6 tests); IG-1/IG-2 remain BLOCKED |
| 2 | Kafka listeners and envelope coordination | 2 | 5 | 1 | DONE | V2.1-V2.3 passed (12 tests); IG-1/IG-2 remain BLOCKED |
| 3 | Duplicate, schema and source-rule routing | 3 | 5 | 2 | DONE | V3.1-V3.2 and IG-2a passed; broader IG-2 subsequently verified |
| 4 | Stateful checks 8-12 | 4 | 6 | 3 | DONE | Ordered decisions and PostgreSQL callback, rollback and concurrency checks verified |
| 5 | Store transaction and offset boundary | 5 | 5 | 4 | DONE | V5.1-V5.3 and scoped PostgreSQL transaction, archive and resume checks passed |
| 6 | Retry, transient and DLQ behavior | 6 | 4 | 5 | DONE | Local retry, outbox, rollback and isolated Kafka/PostgreSQL gate passed; downstream deduplication remains IG-3 |
| 7 | Idempotency, ordering and dual-run | 7 | 5 | 6 | DONE | V7.1-V7.2 and isolated two-consumer ordering checks passed; real AT-5/AT-6 remain gated |
| 8 | Metrics, golden outcomes and NFR verification | 8 | 4 | 7 | DONE | Local metrics, state and approved feed-specific golden comparisons passed; real-stack NFRs and unchanged-pack alignment remain gated |
| 9 | Runbook and hand-over | not in LLD | 2 | 0,1,2,3,4,5,6,7,8 | DONE | Clean-copy runbook checks, negative configuration and definition-of-done mapping recorded; external gates remain blocked |

Hours check: 2 + 4 + 5 + 5 + 6 + 5 + 4 + 5 + 4 + 2 = **42**.

**Execution order:** 0, 1, 2, 3, 4, 5, 6, 7, 8, 9. Each implementation phase depends on the preceding interface/behavior; phase 9 documents the verified state and open gates.

**Current position:** Phase 9 DONE; local implementation and handover are complete, not release approval. Phase 8 used explicitly approved feed-specific snapshots; unchanged-pack comparisons and counterpart alignment remain open under OI-3, OI-12 and OI-13. Phases 0-9 and IG-2 are DONE on PostgreSQL; IG-1, IG-3 through IG-6 and QG-1 remain BLOCKED. Oracle remains unverified. OI-4 remains open with the five-total-attempt default.

## 7. Phases

### Phase 0: Repo bootstrap and baseline (2 h)

**Goal:** establish repository conventions, baseline checks and byte-identical fixtures without changing global tools or resources.

**Tasks**
- [x] **0.1** Create `.gitattributes` first, `.editorconfig`, project skeleton and `scripts/doctor.ps1`; make the doctor read-only and report missing Maven/Python/Docker/Git and target port conflicts.
- [x] **0.2** Copy only the needed pack files under `data/pack/` and verify their hashes against the source; keep data bytes unchanged.
- [x] **0.3** Record the real toolchain prerequisites. If Maven is unavailable, stop before installing anything and request approval through the normal workflow.

**Verification**
- **V0.1** PowerShell reads `.gitattributes` and shows LF rules for scripts/config and `-text` for `data/`; no Git CLI is required for this check.
- **V0.2** `Get-FileHash` over each copied fixture and its source produces matching SHA-256 values; missing or changed files fail.
- **V0.3** `.\scripts\doctor.ps1 -RepoRoot .\missing-root` exits non-zero and names the invalid root; normal doctor run reports current missing tools without changing files or listeners.

**Exit gate:** V0.1-V0.3 pass; source pack remains unchanged; no project dependencies, services or containers were installed/started. The user-approved Python/Maven toolchain installs are recorded in section 12.

### Phase 1: Contract/store boundaries and configuration (4 h)

**Goal:** a compilable service skeleton with explicit adapters and validated configuration, using local test doubles until counterpart artifacts are usable.

**Tasks**
- [x] **1.1** Add the Java 17/Spring Boot 3.3 build, application entry point and typed configuration for consumer, retries, archive and dual-run; keep dependency versions in Maven properties/BOM.
- [x] **1.2** Define narrow contract/store adapter interfaces matching existing contract types and `RecordTransactionService`; document the unresolved same-process packaging and check-4 preflight API rather than adding an undocumented HTTP client.

**Verification**
- **V1.1** `mvn -B -f pom.xml test` runs the application/config tests with test-scope stand-ins; assert expected defaults bind and invalid retry intervals fail startup validation.
- **V1.2** A negative configuration fixture with missing bootstrap server or invalid attempt count exits non-zero and identifies the key; no listener or database is started.

**Exit gate:** project compiles and configuration tests pass with stand-ins; IG-1/IG-2 remain BLOCKED until actual dependencies are confirmed.

### Phase 2: Kafka listeners and envelope coordination (5 h)

**Goal:** each model topic is consumed and whole-envelope outcomes are routed without premature acknowledgment.

**Tasks**
- [x] **2.1** Implement the three listeners using contract topic/header/key conventions, preserving raw bytes and Kafka coordinates.
- [x] **2.2** Implement checks 1-3 through `EnvelopeParser`, whole-envelope failure routing, record iteration order and manual post-processing acknowledgment.

**Verification**
- **V2.1** Run consumer tests over the copied 60-line pack and assert per-topic delivery counts (29 sign, 18 alert, 13 breach), all 1,257 record arrays in JSON-valid lines, and in-order dispatch only for records in envelopes accepted by `EnvelopeParser`.
- **V2.2** Negative case: the malformed alert fixture maps to `ENV_NOT_JSON`, a whole-message failure path is called once, and a subsequent valid alert delivery is processed; assert the failed delivery is not acknowledged when the handler test double fails.
- **V2.3** For every checks 1-3 failure, assert the whole-envelope path is called once and no record is dispatched; the later user decision on OI-10 requires an audit outcome and progress without fact, case or DLQ.

**Exit gate:** all whole-message fixtures route correctly, including the malformed line; no offset advances on failed persistence.

### Phase 3: Duplicate, schema and source-rule routing (5 h)

**Goal:** feed-owned checks 4, 6 and 7 stop at the correct first failure.

**Tasks**
- [x] **3.1** Route parsed deliveries through the store-owned atomic check-and-process boundary before schema validation; verify its real transaction implementation at IG-2a.
- [x] **3.2** Implement duplicate-event-key check 6 and source-specific rules check 7 from BRD Spec B and the pack rule catalogue.
- [x] **3.3** Map check failures to correct outcome, failure class, rejected record and DLQ sidecar request.

**Verification**
- **V3.1** Pack/validator tests compare first-seen, parser-accepted deliveries' checks 5-7 with the corresponding `REJECT_VALIDATION` rows in `expected/expected_outcomes.csv`; assert schema before duplicate key before source rules. A completed-delivery stand-in verifies the atomic boundary skips the callback; real store behavior is verified at IG-2a.
- **V3.2** Negative cases: repeated eventKey yields only `DUP_KEY_IN_MESSAGE`; invalid source-rule fixtures yield their exact `RULE_*` codes. The completed-delivery stand-in verifies no schema validation or record handling occurs before a duplicate result.

**Exit gate:** check ordering and failure mapping pass unit/golden tests; the agreed store-owned atomic operation is implemented and verified at IG-2a. Full IG-2 required later-phase integration and was subsequently verified.

### Phase 4: Stateful checks 8-12 (6 h)

**Goal:** records make the correct state-dependent decision using the store's current event and directory state.

**Tasks**
- [x] **4.1** Implement state-dependent validation for existing CREATE, unknown UPDATE/CLOSE, stale versions, closed events and unknown UIDs through the agreed store state/directory API.
- [x] **4.2** Preserve first-failure precedence and return the final store decision without mutating state for ignored/rejected records.

**Verification**
- **V4.1** Unit tests assert exact outcomes for CREATE existing, NO_OPEN_EVENT, STALE_IGNORED, EVENT_CLOSED and UNKNOWN_UID using a deterministic store/directory stand-in.
- **V4.2** Negative/ordering case: stale update to a closed event returns `STALE_IGNORED`; a non-stale update to a closed event returns `EVENT_CLOSED`; unknown UID is not checked before the closed-event guard.

**Exit gate:** every state rule and ordering edge is asserted; no state is mutated by a rejected/ignored test case.

### Phase 5: Store transaction and offset boundary (5 h)

**Goal:** store outcomes, facts/workflow/cases and message progress are durable before Kafka acknowledgment.

**Tasks**
- [x] **5.1** Adapt feed results to `FeedRecordInput`, `MessageIdentity`, `RecordTransactionService.processRecord` and `processEnvelopeFailure`; coordinate exact interface with store owner.
- [x] **5.2** Ensure archive path exists before persistence and every record's progress/outcome/case write is one store transaction; preserve best-effort `FACT_EXTRA_FIELD` behavior so recoverable extra-write failure cannot block the main record.
- [x] **5.3** Acknowledge only after all record transactions complete; resume partial multi-record messages at the first incomplete index.

**Verification**
- **V5.1** With a transactional test double, assert one transaction includes progress/outcome/case and success advances the offset only after commit.
- **V5.2** Negative case: force store transaction failure after a simulated record write; assert rollback, no progress completion and no offset acknowledgment; redelivery retries the same index.
- **V5.3** Contract test: simulate recoverable extra-field degradation with a committed main record and assert the feed acknowledges only after that commit; simulate fatal persistence failure and assert no offset advance. IG-2 verifies the real store savepoint behavior.

**Exit gate:** transaction/offset tests pass and message progress resumes safely; real store API and database remain IG-2/IG-3.

### Phase 6: Retry, transient and DLQ behavior (4 h)

**Goal:** transient failures retry without losing source offsets, and terminal failures are visible and parked.

**Tasks**
- [x] **6.1** Configure in-place Spring Kafka retry handling with the HLD backoff schedule and an observable marker per retry.
- [x] **6.2** Add deterministic retry/DLQ identity, terminal sidecar mapping and transient-case invocation after the selected attempt threshold; implement and verify rejected-envelope transient persistence and durable at-least-once sidecar publication with stable keys. Downstream deduplication is required and remains an IG-3 gate (OI-7/OI-11).

**Verification**
- **V6.1** Fake-clock tests observe attempt 1 immediately, then waits of 2/5/10/20 before attempts 2-5, and retry-topic marker count; no source offset advances before successful transaction.
- **V6.2** Negative case: fail attempts 1-4 and assert zero transient cases; fail attempt 5 and assert exactly one transient case and one terminal park; retry marker/DLQ failure is surfaced, not silently swallowed. If OI-4 selects five retries, revise the test to six attempts and include the 40-second wait.

**Exit gate:** boundary tests pass with five-total-attempt default; practice-lead P4 and real retry/DLQ broker behavior remain open.

### Phase 7: Idempotency, ordering and dual-run (5 h)

**Goal:** duplicate/replay behavior and separate dual-run consumers are explicit and repeatable.

**Tasks**
- [x] **7.1** Verify duplicate deliveries and partial multi-record recovery against message progress; assert parsed delivery identity is exactly `header.messageId` and use the approved raw-hash fallback for malformed input.
- [x] **7.2** Add `.dual` topic/group profile and isolated store schema configuration; preserve fresh-message-ID replay behavior.
- [x] **7.3** Exercise two consumers with same-key messages and document the first-record-key limitation for multi-record envelopes.

**Verification**
- **V7.1** Redeliver all copied feeds and assert no new facts/cases, only `DUPLICATE_DELIVERY_IGNORED`, and stable identity: parsed input uses `header.messageId`; repeated validation-rejected bytes use the same raw SHA-256 and create no case/fact.
- **V7.2** Negative case: run with the dual profile missing its schema/group setting and assert startup fails clearly; assert normal and dual group/schema values differ.

**Exit gate:** local duplicate/dual tests pass; no claim of cross-partition ordering beyond keyed records; real AT-6/AT-5 remain gated.

### Phase 8: Metrics, golden outcomes and NFR verification (4 h)

**Goal:** counters, error behavior, quality and measured throughput are visible.

**Tasks**
- [x] **8.1** Add topic-tagged received/accepted/rejected/retried/parked counters, health details and structured non-payload logs.
- [x] **8.2** Run golden outcome comparisons, 50,000-record performance measurement, coverage and resilience checks; record actual machine/hardware and results. Approved feed-specific snapshots pass; unchanged-pack and real-stack comparisons remain open.

**Verification**
- **V8.1** Assert metric counter deltas and topic tags for a successful, rejected, retried and parked fixture; assert payload bytes are absent from captured logs.
- **V8.2** Run the generated 50,000-record test and measure elapsed time against the <10-minute target; negative case stops the DB test double and asserts no lost records/offset commits. Real DB/Kafka AT-7 and the 30-second AT-8 are not passed until IG-3/IG-6 run.
- **V8.3** In the local golden run, compare the pre-Hospital state export with all 619 rows of `expected_final_state_initial.csv`; IG-3 repeats the exact comparison against the real `CONTROL_EVENT` export. Store/platform own the export and feed contributes the initial ordered delivery.

**Exit gate:** approved feed-specific golden/metric tests pass, coverage is at least 80%, and real performance/resilience results are recorded or explicitly blocked; do not substitute stand-in timing for AT-7 or claim unchanged-pack comparisons pass.

### Phase 9: Runbook and hand-over (2 h)

**Goal:** another developer can build, test, operate and resume the service without chat history.

**Tasks**
- [x] **9.1** Write `docs/runbook.md` with prerequisites, start, normal/dual profile, test, verify offsets, retry/DLQ recovery and troubleshooting.
- [x] **9.2** Map every LLD definition-of-done line to evidence or a named blocked integration gate; hand over unresolved OIs.

**Verification**
- **V9.1** In a clean temporary copy, follow only the runbook; expected commands and output effects match, and cleanup removes only resources created by that test.
- **V9.2** Check each definition-of-done row has evidence or an open gate; negative case with a missing required setting fails with a named diagnostic.

**Exit gate:** runbook is complete; all phases and evidence agree; unresolved decisions/gates remain visible and are not marked done.

## 8. Integration gates (need other repos, so `BLOCKED` until they exist)

These gates cannot be closed with golden fixtures or stand-ins.

| Gate | Needs | Run | Pass when | Status |
|---|---|---|---|---|
| IG-1 | `sentinel-contract` artifact | Install/build contract 1.0.0, then compile feed against its parser/model API | Real dependency resolves; checks 1-3/5 and topic conventions match contract tests | BLOCKED |
| IG-2a | `sentinel-store` atomic delivery callback and feed adapter | Run duplicate, commit, rollback and partial-resume tests against an isolated PostgreSQL store, including the feed adapter | Completed delivery skips validation callback; record effects commit or roll back with progress; partial delivery resumes without duplicating effects | DONE |
| IG-2 | `sentinel-store` owner/API and transaction manager | Agree check-4 preflight and ordered state/lookup API, package/inject store APIs, execute real record and envelope-failure transactions, inject extra-write failures | Check 4 precedes check 5; checks 8-12 retain first-failure order; progress/outcome/fact/case commit atomically where applicable; recoverable `FACT_EXTRA_FIELD` failure leaves the main record durable; fatal failure rolls back; OI-10 fact behavior is confirmed. PostgreSQL verified; Oracle unverified. | DONE |
| IG-3 | `sentinel-platform` Kafka/database stack | Run all three topics against three partitions with two feed instances; export initial state before Hospital work; inject retry-marker and terminal-sidecar publication failures; verify downstream deduplication by stable sidecar key | Offsets advance only after DB commit; no loss/duplicate facts; initial state exactly matches all 619 rows in `expected_final_state_initial.csv`; retry/DLQ sidecars recover without loss or duplicate cases, and duplicate DLQ copies are deduplicated downstream; observed resources are component-owned | BLOCKED |
| IG-4 | `sentinel-hospital-service` and shared store schema | Open validation cases, verify `RULE_BREACH_01` reason and configured suggestion ownership, reconcile OI-12 expectations, replay a fresh-ID edited record through original topic | Case/outcome/audit and replay result agree with approved expectations; Hospital behavior for D-2 is decided/configurable; no direct HTTP transaction assumption | BLOCKED |
| IG-5 | `sentinel-converter` dual-run and `sentinel-store` isolated schema | Run `.dual` consumer groups/topics and compare state with manifest | Dual results isolated from normal feed; AT-5 manifest comparison succeeds | BLOCKED |
| IG-6 | Real Kafka/store environment | AT-7 50,000 records and AT-8 30-second DB outage with two consumers | Under 10 minutes and zero loss; retry/case threshold matches confirmed P4 | BLOCKED |

| Quality gate | Needs | Pass when | Status |
|---|---|---|---|
| QG-1 | CI/integration quality and findings report | New-code coverage is at least 80% and no blocker/critical findings remain | BLOCKED: local coverage passed; a complete CI/integration findings report is not verified |

## 9. Configuration reference

Values below are the plan defaults; all remain overridable from `application.yml` or profiles.

| Variable | Default | Notes |
|---|---|---|
| `spring.kafka.bootstrap-servers` | `127.0.0.1:9092` | HLD local broker; environment override |
| `sentinel.feed.consumer.group-prefix` | `sentinel-feed` | Per-model group IDs; exact names to confirm |
| `sentinel.feed.consumer.concurrency` | `1` | Use two service instances; three partitions |
| `sentinel.feed.consumer.max-poll-records` | **to confirm** | Tune after message-size and throughput measurements |
| `sentinel.feed.consumer.ack-mode` | `MANUAL` | Commit only after durable processing |
| `sentinel.feed.retry.backoff-seconds` | `2,5,10,20,40` | HLD; five-total-attempt default uses only 2/5/10/20; 40 is used only if OI-4 selects five retries |
| `sentinel.feed.retry.max-attempts` | `5` | Attempt 1 immediate; waits 2/5/10/20 before attempts 2-5; park after fifth failure; OI-4 |
| `sentinel.feed.archive.root` | `./archive` (provisional) | Shared with store archive writer; deployment path remains **to confirm** |
| `sentinel.feed.dual-run.topic-suffix` | `.dual` | Isolated dual run |
| `sentinel.feed.dual-run.group-suffix` | `.dual` | Isolated consumer offsets |
| `sentinel.feed.dual-run.store-schema` | `sentinel_dual` | Context Q6 recommendation; store owner confirmation required |
| `sentinel.feed.dual-run.normal-store-schema` | Required with dual store enabled | Must name the actual normal deployment schema and differ from the provisioned dual schema |
| `management.endpoints.web.exposure.include` | `health,metrics` | Bind address/port to be confirmed with platform |
| `server.address` / `management.server.address` | `127.0.0.1` | Loopback by default; changing the management address exposes unauthenticated health details and metrics |
| `management.server.port` | `8081` | Management HTTP port; override with `MANAGEMENT_SERVER_PORT` |
| `sentinel.feed.health.store-validation-timeout-seconds` | `2` | Positive JDBC validation timeout in seconds |
| `sentinel.feed.health.kafka-validation-timeout-seconds` | `2` | Positive Kafka cluster validation timeout in seconds |

## 10. LLD amendments applied after alignment review

Corrections made to align this plan with reviewed source evidence.

| # | LLD section | Amendment |
|---|---|---|
| A1 | 2, 4.1, 8 | Explicitly gate check-4-before-check-5 preflight because the existing store API receives a validation result before its progress check |
| A2 | 2, 4.2, 8 | Clarify store package/transaction-manager boundary; prohibit assuming a separate HTTP service is atomic |
| A3 | 8 | Record that official Python pack probe and linter could not run; use PowerShell inventory only as a transparent fallback |
| A4 | 2, 4.1, 4.2, 8 | Clarify feed orchestration versus store-owned transactional state mutation for checks 8-12 |
| A5 | 2, 4.1, 4.3, 5, 8 | Specify `header.messageId` identity and raw-hash fallback; add duplicate-redelivery assertions |
| A6 | 2, 4.2, 5, 8 | Add recoverable `FACT_EXTRA_FIELD` failure as a store/feed integration invariant and rollback test |
| A7 | 2, 4.2, 8 | Assign D-2 suggested disposition to Hospital; keep feed responsible only for reason preservation |
| A8 | 4.2, 5, 8 | Recorded the checks 1-3 fact-row conflict as OI-10; the user subsequently chose audit-only without fact, case or DLQ |
| A9 | 4.3, 5, 6, 8 | Specify exact five-total-attempt retry waits and the unused 40-second delay |
| A10 | 5, 8 | Add explicit pre-Hospital AT-2 initial-state comparison against 619 expected rows |
| A11 | 2, 11 | Record that current C: probe supersedes stale D: paths/tool claims in the historical context baseline |

## 11. Evidence log (append-only)

The first row is the baseline probe used to create this plan. Phase 0 is complete; later phase evidence is appended as work proceeds.

| Date | Task or gate | Command run | Result |
|---|---|---|---|
| 2026-12-10 | Pre-plan baseline | Read-only PowerShell probes; `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\probe_pack.py <USER_PROFILE>\project-sentinel\sentinel-pack`; PowerShell fixture inventory | Java 17.0.21 and PowerShell 5.1 found; Python/Maven/Docker/Git/Node absent; `py -3` failed. PowerShell counted 60 feed lines, 1,257 valid-envelope records, 1 malformed alert line, 1,205 expected outcomes, 37 expected cases, 619/645 state rows and 27 dual-run differences. No target service ports listed as listening. |
| 2026-12-10 | Alignment-report review | Read review report and referenced LLD/context/store sources; re-probed current workspace/tool paths with PowerShell | Confirmed current C: paths and missing tools; D: paths/tool claims in `SENTINEL_CONTEXT.md` are stale for this runtime. Verified store LLD and DB tests cover recoverable extra-write behavior; added feed integration evidence and tracked unresolved decisions. |
| 2026-12-10 | 0.1 / V0.1 | PowerShell read of `.gitattributes`, LF byte check and PowerShell AST parse of `scripts\doctor.ps1` | Required LF rules and `data/pack/** -text` are present; doctor script parses without syntax errors. |
| 2026-12-10 | 0.2 / V0.2 | PowerShell `Copy-Item` and `Get-FileHash -Algorithm SHA256` for the selected pack fixtures | All 13 required fixtures match source hashes; source pack was only read. |
| 2026-12-10 | 0.3 / V0.3 | Child PowerShell runs of `scripts\doctor.ps1` with invalid and valid roots; before/after file hashes and target-port listener snapshots | Invalid root exited 2 with a diagnostic. Normal run reported Maven, `py`, Docker and Git missing; target ports were free; no files or listeners changed. Process-scoped execution-policy bypass was used only after user approval; persistent policy was not changed. |
| 2026-12-10 | Phase 0 gate review | `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` (not run; `py` unavailable) | V0.1-V0.3 passed, but the required plan lint could not run. Phase 0 remains BLOCKED and is not marked DONE. |
| 2026-12-11 | 0.1 / V0.1 recheck | PowerShell assertions on `.gitattributes`; PowerShell AST parse of `scripts\doctor.ps1` | LF rules for source/config and `data/pack/** -text` are present; doctor parses without syntax errors. |
| 2026-12-11 | 0.2 / V0.2 recheck | PowerShell SHA-256 comparison of each copied fixture with its source | All 13 repository fixtures match their pack sources; source files were only read. |
| 2026-12-11 | 0.3 / V0.3 recheck | Child PowerShell doctor runs for invalid and valid roots; before/after repository hash and target-port snapshots | Invalid root exited 2 with the expected diagnostic; normal doctor exited 0 and reported current missing tools; repository hashes and target-port listeners did not change. Execution-policy bypass was limited to the child process; persistent policy was not changed. |
| 2026-12-11 | Phase 0 gate review | `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | Lint could not start because `py` is not recognized. No tool was installed; Phase 0 remains BLOCKED and is not marked DONE. |
| 2026-12-11 | 0.3 / toolchain approval | `winget install Python.Python.3.15 --scope user`; verified Apache Maven 3.10.3 SHA-512 before extracting the official binary archive; `py -3 --version`; `mvn -v` | Python 3.15.2 and Apache Maven 3.10.3 run successfully. Installs were limited to the user profile/user PATH after explicit approval; no project dependencies, services or containers were installed/started. |
| 2026-12-11 | 0.3 / V0.3 post-install recheck | Child PowerShell doctor runs with invalid and valid roots; before/after repository hash and target-port snapshots | Invalid root exited 2 with the expected diagnostic; normal doctor found Java, Maven and `py`, reported Docker and Git missing, and showed target ports free. Repository hashes and target-port listeners did not change. |
| 2026-12-11 | Phase 0 gate | V0.1-V0.3 verification; `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | V0.1-V0.3 passed; plan lint reported 0 errors and 0 warnings. Source fixtures remain byte-identical; no project dependencies, services or containers were installed/started. Phase 0 DONE. |
| 2026-12-11 | Phase 1 baseline probe | PowerShell 5.1 read-only `Get-Command` for Java/Maven/Python/Docker/Git, `java -version`, `py -3 --version`, `mvn -v` and target-port listener snapshot | Java 17, Maven 3.10.3 and Python 3.15.2 are available; Docker and Git are missing; target ports 9092, 8085, 1521, 1025 and 8025 are free. Direct doctor invocation is blocked by execution policy; see section 12. |
| 2026-12-11 | 1.1 / V1.1 | `mvn -B -f pom.xml test` | Application configuration tests bound the documented defaults; all 3 tests passed with no failures or skips. |
| 2026-12-11 | 1.1 / V1.2 | `mvn -B -f pom.xml test` | Zero backoff and zero max-attempt values both failed startup validation with their property names in the diagnostic; no listener or database was started. |
| 2026-12-11 | 1.2 / adapter verification | `mvn -B -f pom.xml test` | All 4 tests passed; the application context loaded the dual-run profile and instantiated the real contract-library adapter. No Kafka broker or database was started or required; store transaction packaging and check-4 preflight remain unresolved. |
| 2026-12-11 | Phase 1 gate | `mvn -B -f pom.xml test`; `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | All 4 tests passed and the plan lint reported 0 errors and 0 warnings. The application/configuration skeleton compiles; IG-1 and IG-2 remain BLOCKED pending counterpart integration. Phase 1 DONE. |
| 2026-12-11 | Phase 2 baseline probe | PowerShell 5.1 read-only tool inventory, `java -version`, `py -3 --version`, `mvn -v` and target-port listener snapshot | Java 17, Maven 3.10.3 and Python 3.15.2 are available; Docker and Git are missing; ports 9092, 8085, 1521, 1025 and 8025 are free. The known doctor execution-policy deviation remains in effect. |
| 2026-12-11 | Phase 2 pack probe | `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\probe_pack.py <USER_PROFILE>\project-sentinel\sentinel-pack` | Source counts are 29 sign envelopes/852 records, 18 alert envelopes/140 records with one non-JSON line, and 13 breach envelopes/265 records: 60 lines and 1,257 records from valid envelopes. |
| 2026-12-11 | 2.1 / V2.1 | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | 9 tests passed. The copied files delivered 29/18/13 messages and contained 1,257 JSON record arrays; 1,250 records from parser-accepted envelopes were dispatched in order. |
| 2026-12-11 | 2.2 / V2.2-V2.3 | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | The three contract-invalid envelopes and one malformed alert were each routed once with no record dispatch; the handler failure did not acknowledge, and a subsequent valid alert stand-in delivery succeeded. No real broker/store integration was run. |
| 2026-12-11 | Phase 2 V2.1-V2.3 | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | All 9 tests passed. The copied fixtures delivered 29/18/13 messages, contained 1,257 JSON record arrays, and dispatched 1,250 records accepted by `EnvelopeParser`; the four envelope failures were routed once with no record dispatch. The failing handler left its acknowledgment untouched, the subsequent valid alert stand-in delivery was processed, and key/headers/raw bytes/coordinates were preserved. No Kafka broker or database was started. |
| 2026-12-11 | Phase 2 gate | V2.1-V2.3; `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | All planned stand-in listener and envelope checks passed; the pack/contract count differences and final-line malformed-alert limitation are recorded in section 12. No live broker/store integration was claimed; IG-1 and IG-2 remain BLOCKED. Phase 2 DONE. |
| 2026-12-11 | Phase 3 baseline probe | Java 17.0.21, Maven 3.10.3 and Python 3.15.2 version probes; target-port listener snapshot; Docker/Git lookup | Required build tools are available by full path; Docker and Git are missing; no listener was found on 9092, 8085, 1521, 1025 or 8025. The known doctor execution-policy restriction was not bypassed. |
| 2026-12-11 | 3.1 / OI-2 blocker | Read `StoreTransactionPort`, `RecordTransactionService` and `MessageProgressStore` | At that point the feed port exposed only record/envelope transactions. Store `processRecord` invokes `beginRecord` inside its transaction after receiving a validated record; no check-4 preflight/reservation method existed. The user later resolved OI-2 with decision D-P7; the implementation now defines the atomic callback contract, but the concrete store binding remains an IG-2 gate. |
| 2026-12-11 | 3.2 / V3.1-V3.2 | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | All 12 tests passed. The validator matched the pack's check-5/6/7 rejection rows on first-seen parser-accepted messages, including first-failure order and schema-before-source-rule precedence; one repeated message ID was excluded because check-4 preflight remains blocked. |
| 2026-12-11 | 3.3 / V3.1-V3.2 | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | All 12 tests passed. Each rejected result mapped to `REJECT_VALIDATION` / `VALIDATION`, retained the original record and Kafka delivery, and produced a matching DLQ sidecar request. |
| 2026-12-11 | 3.1 / V3.2 duplicate short-circuit | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | All 13 tests passed. A completed-delivery store stand-in returned `DUPLICATE_DELIVERY` without invoking schema validation or record handling, and the listener acknowledged after the duplicate result. This verifies feed ordering only; it does not prove a real store transaction implementation. |
| 2026-12-11 | Phase 3 plan lint | `<USER_PROFILE>\AppData\Local\Programs\Python\Launcher\py.exe -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | Lint reported 0 errors and 0 warnings. Phase 3 remains DOING because the concrete store implementation of task 3.1 is still an IG-2 integration gate. |
| 2026-12-14 | Phase 0 restart baseline | Read-only PowerShell inventory of `sentinel-feed-service`; `py -3 ...\check_plan.py plan ...` | The current checkout contains only `docs\adapter-boundaries.md`, the LLD and this plan; `.gitattributes`, `.editorconfig`, `pom.xml`, `scripts\doctor.ps1`, `data\pack` and `src` are absent. Java 17, Python 3 and Maven are available; Docker/Git are absent. Plan lint reports 0 errors and 0 warnings. Prior phase evidence is historical and does not verify artifacts in this checkout. |
| 2026-12-14 | 0.1 / V0.1 | PowerShell assertions on `.gitattributes`; PowerShell 5.1 AST parse of `scripts\doctor.ps1` | Required LF rules and `data/pack/** -text` are present; the doctor parses without syntax errors. |
| 2026-12-14 | 0.2 / V0.2 | PowerShell `Get-FileHash -Algorithm SHA256` comparison of all 13 copied fixtures against source pack files | All 13 repository fixtures match their source hashes; source pack files were only read. |
| 2026-12-14 | 0.3 / V0.3 | Child PowerShell runs of `scripts\doctor.ps1` for invalid and valid roots using process-scoped `-ExecutionPolicy Bypass`; before/after repository hash and target-port listener snapshots | Invalid root exited 2 with its path; normal run reported Java, Maven and Python available, Docker/Git missing, and no conflicts on target ports. Repository file hashes and target-port listeners were unchanged. Persistent execution policy was not changed. |
| 2026-12-14 | Phase 0 gate | V0.1-V0.3; `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | Phase 0 verifications passed; plan lint reported 0 errors and 0 warnings. The source pack remained read-only; no project dependencies, services or containers were installed or started. Phase 0 DONE; Phases 1-3 remain TODO pending rebuild. |
| 2026-12-14 | Phase 3 baseline probe | `java -version`; `mvn -v`; `py -3 --version`; read-only target-port and Docker/Git probes; official `probe_pack.py` | Java 17.0.21.1, Maven 3.10.3 and Python 3.15.2 are available; Docker/Git are missing; ports 9092, 8085, 1521, 1025 and 8025 are free. Pack probe confirms 29/18/13 messages, 1,257 records in JSON-valid envelope arrays and one malformed alert line. The doctor remains blocked by execution policy; no bypass was reused, and no broker/database was started. |
| 2026-12-14 | 3.1 design recheck | Read current `StoreTransactionPort`, `RecordInput`, `Rejection`, store writer/workflow and Phase 3/IG-2 definitions | The feed-side callback port exists, but no concrete same-process store bean or transaction manager binding is present. Feed-side routing can be verified with a stand-in; real atomicity remains blocked at IG-2. |
| 2026-12-14 | 3.1 / V3.1-V3.2 feed-side callback | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | Parsed deliveries enter `StoreTransactionPort.processDelivery` before feed validation. The completed-delivery stand-in skips the callback, validator and record handler on replay. All 14 tests pass; no real store transaction or database was exercised, so task 3.1 remains blocked at IG-2. |
| 2026-12-14 | 3.2 / V3.1-V3.2 golden validation | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | The validator matched all 25 `REJECT_VALIDATION` rows in `expected/expected_outcomes.csv` for parser-accepted pack deliveries, including schema paths, duplicate event keys and source-rule codes. A focused negative test asserts schema before duplicate key before source rules. |
| 2026-12-14 | 3.3 / V3.1-V3.2 failure mapping | `<USER_PROFILE>\AppData\Local\Programs\Apache\Maven\apache-maven-3.10.3\bin\mvn.cmd -B -f pom.xml test` | Every pack validation rejection maps to outcome `REJECT_VALIDATION`, failure class `VALIDATION`, the original record and a corresponding DLQ sidecar request. All 14 tests pass; sidecar publication and durable outbox behavior remain for later phases/gates. |
| 2026-12-14 | Phase 3 plan lint | `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | Lint reports 0 errors and 0 warnings. Phase 3 remains DOING because the real store-owned atomic transaction at IG-2 is still unverified. |
| 2026-12-14 | Phase 1 baseline probe | `scripts\doctor.ps1` direct invocation (blocked by execution policy); read-only PowerShell tool/version and target-port probes | Java 17.0.21.1, Maven 3.10.3 and Python 3.15.2 are available; Docker/Git missing; ports 9092, 8085, 1521, 1025 and 8025 are free. The earlier process-scoped bypass approval was one-time and was not reused. |
| 2026-12-14 | 1.1 / V1.1 | `mvn -B -f pom.xml test` | Initial assertion expecting `./archive` exposed `Path` normalization; corrected it to compare with `Path.of("archive")`. Final run: 6 tests passed, including default configuration, dual-run profile, and calls through the real contract parser/schema validator. |
| 2026-12-14 | 1.2 / V1.2 adapter boundary | `mvn -B -f pom.xml test`; inspected `sentinel-store` `RecordTransactionService` and feed-side adapter signatures | Missing `spring.kafka.bootstrap-servers`, zero retry attempts and a zero backoff each fail configuration validation with the relevant property. Feed-side store types match the current record/envelope service operations; the check-4 atomic callback and same-process binding are interface-only and remain unverified at IG-2. No Kafka broker or database was started. |
| 2026-12-14 | Phase 1 gate | `mvn -B -f pom.xml test`; `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | All 6 tests passed and plan lint reported 0 errors and 0 warnings. Spring Boot 3.3.13/Java 17 build and configuration tests pass; no Kafka broker or database was started. IG-1 and IG-2 remain BLOCKED. Phase 1 DONE; next is Phase 2. |
| 2026-12-14 | Phase 2 baseline probe | `scripts\doctor.ps1` direct invocation (blocked by execution policy); read-only PowerShell tool/version and target-port probes; official `probe_pack.py` | Java 17.0.21.1, Maven 3.10.3 and Python 3.15.2 are available; Docker/Git missing; target ports 9092, 8085, 1521, 1025 and 8025 are free. Pack probe confirms 29/18/13 messages, 1,257 records in JSON-valid envelope arrays and one malformed alert line. No bypass was reused; no broker/database was started. |
| 2026-12-14 | 2.1 / V2.1 | `mvn -B -f pom.xml test` | 12 tests passed. Pack tests delivered 29/18/13 messages, counted 1,257 record arrays in JSON-valid lines and dispatched 1,250 records accepted by `EnvelopeParser` in array order. Topic/group resolution uses contract topics; key, headers, raw bytes and Kafka coordinates are preserved. No broker was started. |
| 2026-12-14 | 2.2 / V2.2-V2.3 | `mvn -B -f pom.xml test` | Malformed alert input routed once as `ENV_NOT_JSON`; a subsequent valid alert was processed. A throwing failure handler propagated and left acknowledgment untouched. All four checks 1-3 failures routed once without record dispatch. These are stand-in/listener-method checks, not broker offset evidence. |
| 2026-12-14 | Phase 2 gate | `mvn -B -f pom.xml test`; `py -3 <USER_PROFILE>\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-feed-service.md` | All 12 tests passed and plan lint reported 0 errors and 0 warnings. Phase 2 exit checks passed using pack fixtures and stand-ins; no Kafka broker or database was started. IG-1/IG-2 remain BLOCKED. Phase 2 DONE; next is Phase 3. |
| 2026-12-14 | Phase 3 resume preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command` and listener probes; test-database environment presence checks | Doctor remains blocked by execution policy; no bypass used. Java, Maven and `py` are available; Docker, Git and `psql` are missing. No listener was observed on ports 9092, 8085, 1521, 1025, 8025 or 5432, and `SENTINEL_STORE_TEST_URL` is unset. No broker or database was started. |
| 2026-12-14 | 3.1 updated-store API review | Read feed `StoreTransactionPort` and `FeedEnvelopeCoordinator`, store `RecordTransactionService`, `MessageProgressStore` and `RecordTransactionDatabaseTest` | Store now supplies a transactional per-record `processDelivery` validator callback with duplicate/progress checks; feed expects one delivery-wide operations callback returning a result list. The contracts cannot be directly bound without reconciling transaction scope, record order and partial-delivery resume under D-P7. Store's real-database test is opt-in; its plan records it skipped without a test URL. Same-process packaging and live integration remain unverified. |
| 2026-12-14 | 3.1 local delivery-wide integration | Store `mvn -B -DskipTests package install:install`; feed `mvn -B test` | With user authorization, store now exposes a delivery-wide transactional callback and a library-classified jar; feed has an opt-in adapter and Spring configuration. The package/install command only made a local dependency available and did not verify store quality gates. Feed tests passed: 18 tests, 0 failures/errors/skips, including adapter mapping, transaction-proxy configuration and resume behavior; no real database was exercised. The store `verify` lifecycle failed on JaCoCo with tests skipped and, with JaCoCo skipped, on 26 SpotBugs findings; neither failure was treated as a passed quality gate. |
| 2026-12-14 | 3.1 store targeted tests and plan lint | Store `mvn -B -Dtest=DatabaseFailuresTest,RecordTransactionDatabaseTest test`; both component plan linters | Store reports 25 tests: 7 passed and 18 real-database tests skipped because no test URL is configured. Both plans lint with 0 errors and 0 warnings. The skipped tests include batch duplicate, rollback and partial-resume cases; IG-2 remains BLOCKED. |
| 2026-12-14 | 3.1 final local verification | Store `mvn -B -Dtest=DatabaseFailuresTest,RecordTransactionDatabaseTest test`; store `mvn -B -DskipTests package install:install`; feed `mvn -B test` | Store reports 7 unit tests passed and 19 database tests skipped; the local library artifact was rebuilt. Feed reports 18 tests passed and 2 adapter/database tests skipped. Callback duplicate, ordering, error propagation, adapter mapping and proxy wiring are locally tested; database commit/rollback, cross-repo integration and IG-2 remain unverified. No services were started. |
| 2026-12-14 | 3.1 PostgreSQL store callback tests | User ran the four delivery-batch cases in `RecordTransactionDatabaseTest` against the approved isolated PostgreSQL database; inspected Surefire XML and text reports | All four tests ran with 0 failures, errors or skips: batch commit/duplicate, rollback, caught-error rollback and partial-delivery resume. Feed adapter/database report still shows its earlier 2 skipped tests, so feed/store integration and IG-2 remain unverified. |
| 2026-12-14 | 3.1 PostgreSQL feed adapter tests | User ran `mvn -B -Dtest=StoreTransactionAdapterDatabaseTest test` against the approved isolated PostgreSQL database; inspected Surefire XML and text reports | Both tests ran with 0 failures, errors or skips. The real store transaction proxy and feed adapter committed rejected records and cases, skipped duplicate delivery work, and rolled back earlier record effects when the callback failed. The complete IG-2 remains BLOCKED by its additional state-check, envelope, extra-write and OI-10 requirements. |
| 2026-12-14 | Phase 3 gate / IG-2a | V3.1-V3.2; four PostgreSQL store batch tests; two PostgreSQL feed adapter tests; plan linter | Golden validation and mapping tests passed; all 6 scoped real-database tests passed without skips. The store callback and feed adapter demonstrate duplicate short-circuit, commit, rollback and partial resume; Phase 3 and IG-2a are DONE. Broader IG-2, production DLQ durability and store full verify remain open. |
| 2026-12-14 | Phase 4 preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command`, `pg_isready` and test-database environment presence probes | Doctor remains blocked by execution policy; no bypass used. Java, Maven and `py` are available; Docker and Git are missing. PostgreSQL accepts local connections, but test database environment variables are unset in this process; no database was modified. |
| 2026-12-14 | Phase 4 state boundary inspection | Read `StoreTransactionPort`, `StoreTransactionAdapter`, store `RecordTransactionService` and `WorkflowEngine` | The store enforces checks 8-11 during workflow mutation, but the feed callback has no transaction-scoped state or directory lookup operation. OI-8 and IG-2 remain open; no pre-transaction lookup or placeholder production adapter is treated as an agreed state API. |
| 2026-12-14 | Phase 4 decision logic (partial 4.1) | `mvn -B -f <USER_PROFILE>\project-sentinel\sentinel-feed-service\pom.xml test`; plan linter | 30 tests passed, 2 database tests skipped; plan linter had 0 errors and 0 warnings. Stand-in tests exercise exact ordered outcomes, UID fields, offset-aware stale comparisons and lookup failures. The validator is not wired to production; no claim is made about real transaction safety or the complete no-mutation gate. |
| 2026-12-14 | Phase 4 counterpart scope | User approved extending `sentinel-store` and its tests for transaction-safe integration | Store changes are authorized; the missing-key concurrency strategy and end-to-end PostgreSQL verification remain open. No store code was changed during this step. |
| 2026-12-14 | Phase 4 callback implementation (partial 4.1-4.2) | Store `DatabaseFailuresTest` and `WorkflowDatabaseTest`; local store library package/install; feed `mvn test`; plan and LLD linters | Store: 7 passed and 13 database cases skipped; feed: 32 passed and 3 database cases skipped. Both linters reported 0 errors and 0 warnings. Store-first callback, provisional CREATE reservation and feed mapping compile and have stand-in coverage; new PostgreSQL rejection, rollback, ordering and concurrency cases have not run. Phase 4 remains DOING and IG-2 remains BLOCKED. |
| 2026-12-14 | Phase 4 gate / V4.1-V4.2 | Feed unit suite; user-run targeted `WorkflowDatabaseTest` and `StoreTransactionAdapterDatabaseTest` on approved isolated PostgreSQL; inspected Surefire XML reports | Stand-ins verified all five outcomes and three UID fields. Six store database cases and one feed adapter database case passed without skips, including CREATE reservation rollback, rejected-update state, stale/closed precedence, concurrent CREATE and persisted referential case. Phase 4 is DONE; broader IG-2 and Oracle verification remain open. |
| 2026-12-14 | Phase 5 preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command` and localhost TCP probes; database environment-variable presence checks | Doctor is blocked by execution policy; no bypass used. Java, Maven and `py` are available; Docker, Git, `psql` and `pg_isready` are missing. PostgreSQL port 5432 is reachable; test database URLs are unset in this process. No database or external resource was modified. |
| 2026-12-14 | Phase 5 envelope adapter (partial 5.1) | `mvn -B -f pom.xml -Dtest=StoreTransactionAdapterTest,FeedTopicListenerTest,FeedEnvelopeCoordinatorPackTest test` | 12 tests passed. The separate envelope operation maps both identity kinds and all failure fields to the store's transactional API, maps its result and propagates failures. Coordinator invocation, rejected-envelope archiving and identity extraction are not yet implemented; no database was exercised. |
| 2026-12-14 | Phase 5 transaction/offset checks (partial 5.2-5.3) | `FeedTopicListenerTest`; user-run `StoreTransactionAdapterDatabaseTest#extraWriteFailuresControlCommitAndAcknowledgment` against the approved isolated PostgreSQL database; inspected Surefire XML | Transactional stand-in tests verify staged progress/outcome/case effects commit before acknowledgment, rollback leaves no acknowledgment, and redelivery retries. Both real-database failure-injection cases passed without skips: recoverable extra-field failure committed the archived rejected fact, outcome, case and progress before acknowledgment; connection-fatal failure rolled back database effects without acknowledgment. Whole-envelope archival/routing and partial-resume verification remain open. |
| 2026-12-14 | 5.3 / V5.1-V5.3 record boundary | Listener transactional stand-in tests; user-run `StoreTransactionAdapterDatabaseTest#resumesPreviouslyCommittedRecordWithoutRepeatingItsEffects`; inspected Surefire XML | The listener acknowledges after the delivery transaction returns; simulated failure rolls back and redelivery retries. The real adapter resumed a previously committed first record without duplicating its fact, outcome or case and completed the second record. Both recoverable and fatal extra-field cases passed in the preceding PostgreSQL test. This does not resolve post-commit sidecar publication. |
| 2026-12-14 | Phase 5 envelope transaction (partial 5.1) | User-run `StoreTransactionAdapterDatabaseTest#persistsAndDeduplicatesArchivedEnvelopeFailure` on approved isolated PostgreSQL; inspected Surefire XML | One test passed without skips: the separately archived bytes were linked to the store's envelope case, raw-hash progress completed and a duplicate short-circuited. The coordinator still does not archive or call this operation; OI-3 and whole-envelope routing remain open. |
| 2026-12-14 | Phase 5 V5.1-V5.3 / envelope and archive | Store `ArchiveWriterTest`; feed `mvn test`; user-run combined `StoreTransactionAdapterDatabaseTest` against approved isolated PostgreSQL; inspected Surefire XML | Store archive tests: 6 passed, including empty bytes. Feed: 44 passed and 7 database tests skipped locally. Five selected PostgreSQL cases passed without skips: whole-envelope archive/commit/duplicate, separately mapped envelope transaction, partial resume, recoverable extra-field degradation and fatal rollback; acknowledgment checks occurred after committed effects. Owner confirmation, OI-3 and broader IG-2 remain open. |
| 2026-12-14 | 5.1 store interface confirmation | User confirmed the feed/store transaction and envelope interfaces on the store owner's behalf | Scoped coordination is confirmed; OI-3, OI-10 and broader IG-2 remain open. |
| 2026-12-14 | Phase 5 gate | V5.1-V5.3; store archive tests; feed tests; five user-run PostgreSQL adapter/listener cases; plan and LLD linters | Transactional stand-in and real-database checks passed for archive, commit-before-ack, rollback, recoverable extras and partial resume. Plan and LLD linted with 0 errors and 0 warnings. Phase 5 is DONE; Kafka broker integration, Oracle and post-commit sidecar durability remain unverified. |
| 2026-12-14 | Phase 6 preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command`, local TCP and test-database environment presence probes | Doctor is blocked by execution policy; no bypass used. Java, Maven and `py` are available; Docker and Git are missing. PostgreSQL port 5432 is reachable, Kafka port 9092 is unavailable and test database URLs are unset in this process. No service or database was modified. |
| 2026-12-14 | Phase 6 preflight recheck | Direct `scripts\doctor.ps1`; read-only `Get-Command`, TCP probes for 9092/5432 and test-database environment presence | Doctor remains blocked by execution policy; no bypass used. Java, Maven, `py`, Docker and Git are now found. PostgreSQL port 5432 is reachable, Kafka port 9092 is unavailable and test database URLs are unset in this process. No service or database was modified. |
| 2026-12-14 | Docker engine availability update | `docker version` | Docker Desktop 4.102.0 and Docker Engine 29.10.1 respond; Linux/amd64 server is available. Container inventory was not inspected; no containers, images or services were started, stopped or changed. |
| 2026-12-14 | Git availability update | `git --version`; PowerShell `Get-Command git`/`bash`; expected Git Bash path check | Git 2.56.1 is available at the user-profile Git install. Git Bash is not installed at the expected path; `bash` resolves to the Windows system executable and is not used. Prior `git status` in the component directory reported it is not a Git worktree. No repository state was changed. |
| 2026-12-14 | Phase 6 focused test attempt | `mvn -B -f pom.xml -Dtest=RetryErrorHandlerFactoryTest,RetryMarkerKafkaPublisherTest,FeedEnvelopeCoordinatorPackTest,FeedConfigurationPropertiesTest test` | Initial run: 13 tests, 10 passed, one failed and two context errors. Failures identified the absent `ObjectMapper` bean and that a failed marker was not replayed before advancing to a later retry; configuration and pending-marker replay were implemented. |
| 2026-12-14 | Phase 6.1 / V6.1 and parsed-delivery V6.2 | Focused Maven retry, publisher, pack coordinator and Spring configuration tests | 13 tests passed with no failures/errors/skips. Fake backoff observed 2/5/10/20 seconds and markers for attempts 2-5; the Spring listener factory loaded the retry error handler; parsed deliveries mapped to transient outcomes and deterministic sidecar keys. No live Kafka or store database was exercised. |
| 2026-12-14 | Phase 6 verification correction | Focused Maven selector; restored the `ObjectMapper` import removed during cleanup after the verification compile identified it | One intermediate compile failed before tests ran (0 tests) because the publisher configuration import was removed; import restored. The marker replay implementation and final test rerun followed. No dependency or service changes. |
| 2026-12-14 | Phase 6.1 / V6.1 and parsed-delivery V6.2 final rerun | `mvn -B -f pom.xml -Dtest=RetryErrorHandlerFactoryTest,RetryMarkerKafkaPublisherTest,FeedEnvelopeCoordinatorPackTest,FeedConfigurationPropertiesTest test` | 14 tests passed with 0 failures, errors or skips. Fake backoff observed 2/5/10/20 seconds and retry markers for attempts 2-5; Spring listener factory loaded the handler; parsed deliveries mapped transient cases and deterministic sidecars; terminal sidecar failures propagated. No live Kafka or store database was exercised. |
| 2026-12-14 | Phase 6 retry-marker replay final verification | `mvn -B -f pom.xml -Dtest=RetryErrorHandlerFactoryTest,RetryMarkerKafkaPublisherTest,FeedEnvelopeCoordinatorPackTest,FeedConfigurationPropertiesTest test` | 14 tests passed with 0 failures, errors or skips after marker replay was implemented. A failed marker is retried using its stable attempt key before the later retry marker is emitted. No live Kafka or store database was exercised. |
| 2026-12-14 | Phase 6.2 resume preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command`, TCP probes, `docker version`, `docker ps -a`, `docker image ls`, and Git worktree checks | Doctor remains blocked by execution policy; no bypass used. Java, Maven, Python, Docker and Git are available; Docker engine responds but lists no containers or images. PostgreSQL port 5432 is reachable; Kafka 9092 is not; feed database test environment variables are unset. Neither component directory is a Git worktree. No external resources were changed. |
| 2026-12-14 | Phase 6.2 store boundary, partial | `mvn -o -B '-Dtest=DatabaseFailuresTest,DlqOutboxRepositoryTest' test` in `sentinel-store` | 10 unit tests passed with no failures or skips. Store source now has a transaction-scoped transient-envelope operation and a standalone outbox schema/repository with locking and publication-state operations. Neither is wired to feed or verified against a database or broker; task 6.2 remains in progress. An initial unquoted PowerShell selector failed to parse before Maven started. |
| 2026-12-14 | Phase 6.2 database test readiness | `mvn -o -B '-Dtest=DatabaseFailuresTest,DlqOutboxRepositoryTest,RecordTransactionDatabaseTest#transientEnvelopeAndOutboxCommitAndRollbackTogether' test` in `sentinel-store` | 11 tests were discovered: 10 passed and the database case was skipped because no isolated test database is configured. The new database case compiles but has not proved outbox migration, rollback, persistence or locking. |
| 2026-12-14 | Phase 6.2 store primitives, PostgreSQL | `mvn -o -B '-Dtest=RecordTransactionDatabaseTest#transientEnvelopeAndOutboxCommitAndRollbackTogether' test` in `sentinel-store` against the approved isolated PostgreSQL container; read-only SQL counts | One test passed with no skips: Liquibase applied the outbox schema; a forced exception rolled back progress and outbox; a transient case and sidecar then committed together, an 8 KiB payload round-tripped, and a published row left the pending query. Duplicate envelope processing returned duplicate without another case. SQL confirmed one transient case and one published outbox row. This tests store primitives, not feed wiring or Kafka. |
| 2026-12-14 | Phase 6.2 isolated PostgreSQL cleanup | Verify container ID, `sentinel.owner=feed-phase6` label and exclusive anonymous volume; `docker stop` and `docker rm -v` for that exact approved container; verify absence | Removed only approved container `sentinel-feed-phase6-postgres` and its own anonymous volume; both absence checks passed. The pulled `postgres:16-alpine` image was retained. No other container, volume or database was changed. |
| 2026-12-14 | Phase 6.2 DLQ publisher, partial | `mvn -B -f <USER_PROFILE>\project-sentinel\sentinel-feed-service\pom.xml -Dtest=DlqKafkaPublisherTest test` | Three tests passed with no failures, errors or skips: original bytes and headers, deterministic key and sidecar, send failure propagation, and message serialization round trip. The publisher is not wired to the outbox or listener; task 6.2 and broker verification remain open. |
| 2026-12-15 | Phase 6.2 outbox dispatcher, partial | `mvn -o -B '-Dtest=DlqOutboxDispatcherTest,DlqOutboxRepositoryTest,RecordTransactionDatabaseTest#outboxDispatchFailureRollsBackMarksAndRedeliveryRetriesPendingEntries' test` in `sentinel-store`, against approved isolated PostgreSQL | Five tests passed with no failures, errors or skips. A Spring transaction proxy rolled back an earlier publication mark when a later send failed; redelivery resent both pending entries and marked them published. This demonstrates at-least-once dispatch, not feed integration or real Kafka publication. An earlier test compile failed on ambiguous assertions and was fixed before the passing run. |
| 2026-12-15 | Phase 6.2 dispatch PostgreSQL cleanup | Verify exact container ID, ownership label and exclusive volume; stop and remove only that container and its own volume; verify absence | Approved container `sentinel-feed-phase62-dispatch-test` and its own anonymous volume were removed and their absence verified; the image was retained. An initial safety check failed without removing anything; ownership was rechecked before cleanup. |
| 2026-12-15 | Phase 6.2 resume preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command` and loopback TCP probes | Direct doctor invocation remains blocked by Windows execution policy; no bypass used. Java, Maven, Python, Docker and Git are available; TCP ports 9092 and 5432 are reachable. No assumptions were made about the owner or data at either port. |
| 2026-12-15 | Phase 6.2 local store library refresh | Initial feed test compile; `mvn -o -B -DskipTests package install:install` in `sentinel-store`; inspect installed library | Feed compile found the existing local store artifact lacked the outbox classes. The current store library was built and installed locally without running tests; inspection confirmed both repository and dispatcher classes are present. |
| 2026-12-15 | Phase 6.2 feed outbox bridge, partial | `mvn -o -B '-Dtest=FeedDlqOutboxTest,DlqKafkaPublisherTest' test` in `sentinel-feed-service` | Seven tests passed with no failures, errors or skips. The bridge preserves message payload and headers, checks persisted metadata and raw-hash identity, and propagates publication failures. These are mock-based tests; the bridge is not yet registered or connected to feed processing. |
| 2026-12-15 | Phase 6.2 boundary regression | `mvn -o -B '-Dtest=FeedEnvelopeCoordinatorPackTest,FeedTopicListenerTest,StoreTransactionAdapterTest,StoreIntegrationConfigurationTest,RetryErrorHandlerFactoryTest' test` in `sentinel-feed-service` | 28 tests passed with no failures, errors or skips. These existing tests do not exercise the unregistered bridge or prove live Kafka/database behavior. |
| 2026-12-15 | Phase 6.2 / V6.2 coordinator and isolated broker | `mvn -o -B '-Dtest=FeedOutboxEndToEndTest,StoreTransactionAdapterDatabaseTest,FeedEnvelopeCoordinatorPackTest,FeedTopicListenerTest,StoreTransactionAdapterTest,StoreIntegrationConfigurationTest,FeedDlqOutboxTest,DlqKafkaPublisherTest,RetryErrorHandlerFactoryTest' test` with approved isolated PostgreSQL and Kafka | 46 tests passed with no failures, errors or skips. The isolated test verified case/outbox rollback on staging failure, no acknowledgment after an injected DLQ failure, recovery after recreating the consumer/coordinator, duplicate redelivery, transient envelope persistence, original bytes and headers, and a real Spring Kafka listener's five attempts, four retry markers, one transient case and DLQ copy, and recovered offset. The live retry test used one-second waits; the earlier V6.1 fake-clock test verified the default 2/5/10/20-second schedule. An intermediate fixture used an unsupported archive topic, and a later polling helper discarded a batch; both were corrected before the final passing run. No multi-instance or downstream deduplication claim is made. |
| 2026-12-15 | Phase 6.2 isolated broker cleanup | Verify exact container IDs, ownership labels and exclusive anonymous volumes; stop and remove only the approved test containers and their own volumes; verify absence | Removed `sentinel-feed-phase62-e2e-kafka` and `sentinel-feed-phase62-e2e-postgres` and their own volumes. Both images and the user's existing Kafka broker were left running or retained as applicable. |
| 2026-12-15 | Phase 6 gate | V6.1 fake-clock and focused retry tests; V6.2 isolated PostgreSQL/Kafka and boundary selector; plan and LLD linters | The local five-total-attempt gate passed. OI-4/P4 remains open; IG-1, full IG-2 and IG-3, including downstream deduplication and multi-instance/counterpart verification, remain BLOCKED. Publication is at least once, not exactly once. |
| 2026-12-15 | Phase 7 preflight | Direct `scripts\doctor.ps1`; read-only `Get-Command`, loopback port and Docker inventory | Windows execution policy blocks the doctor; no bypass used. Java, Maven, Python, Docker and Git are available; ports 9092 and 5432 are reachable and an existing Kafka container is running. Existing services will not be used or changed. |
| 2026-12-15 | 7.1 / V7.1 | `mvn -B -Dtest=FeedPackRedeliveryDatabaseTest,StoreTransactionAdapterDatabaseTest,FeedEnvelopeCoordinatorPackTest test` against approved isolated PostgreSQL | 15 tests passed, none skipped. All 60 copied feed lines were redelivered: persisted fact, case and progress counts did not change; exactly 60 duplicate outcomes were added. Parsed identities matched `header.messageId`, rejected envelopes used their raw SHA-256, and the database tests covered partial-record resume and rollback. DLQ publication was mocked in the pack-redelivery test; this is not an integration-gate result. |
| 2026-12-15 | 7.3 / keyed ordering | `mvn -B -Dtest=FeedKeyOrderingKafkaTest test` against approved isolated Kafka | One test passed: two consumers in the same group each received one partition, and two keys assigned to different partitions each retained their 20-message sequence at its assigned consumer. The test proves only per-partition Kafka delivery, not cross-partition sequencing or real AT-5/AT-6 integration. |
| 2026-12-15 | 7.2 / V7.2 | Focused 31-test feed selector on isolated PostgreSQL/Kafka; `DualRunSchemaDatabaseTest` using the actual `dual-run` profile; store `ArchiveWriterTest` | All passed with no skips (31 feed tests, one actual-profile test, seven store archive tests). Missing group/schema, equal or wrong schemas, unsupported datasources and unsafe search paths fail startup. Dual parsed, fresh-ID replay and malformed input wrote only to the dual schema while normal facts/cases/progress remained unchanged; DLQ publication was mocked. PostgreSQL/Hikari only; the actual normal deployment schema must be declared. |
| 2026-12-15 | Phase 7 gate | V7.1-V7.2, isolated Kafka ordering test, store archive tests and actual-profile PostgreSQL test | Local duplicate, partial-recovery, dual isolation and keyed ordering checks passed. No cross-partition ordering is claimed. Real AT-5/AT-6, converter reconciliation, downstream deduplication and other counterpart integration gates remain BLOCKED. |
| 2026-12-15 | Phase 7 cleanup | Remove the two user-approved isolated containers with their anonymous volumes; inspect container and volume inventory | Both Phase 7 containers and their four anonymous volumes are absent; the pre-existing Kafka container remains running. |
| 2026-12-15 | OI-10 fixture conflict | Inspect copied `expected_hospital_cases.csv` and `expected_outcomes.csv` | The pack expects four validation-envelope cases (`MODEL_WORKFLOW_MISMATCH`, `CONTRACT_UNSUPPORTED`, `ENV_NOT_JSON`, `ENV_INVALID`), conflicting with the user's audit-only decision. The source fixtures remain unchanged; OI-12 tracks approval of revised comparison expectations. |
| 2026-12-15 | OI-10 / IG-2 verification | Focused store `RecordTransactionDatabaseTest` selector; full store `WorkflowDatabaseTest`; feed `DualRunConfigurationTest,FeedConfigurationPropertiesTest,FeedProductionWiringDatabaseTest,FeedEnvelopeCoordinatorPackTest,FeedTopicListenerTest,LoggingFeedEnvelopeHandlerTest,FeedDlqOutboxTest,FeedOutboxEndToEndTest,FeedPackRedeliveryDatabaseTest,StoreTransactionAdapterDatabaseTest,StoreTransactionAdapterTest` on approved isolated PostgreSQL/Kafka | Store selector: 10 passed; workflow: 14 passed; feed selector: 46 passed; no failures or skips. Real store/feed transactions verify duplicate-before-validation, state guard order, commit/rollback and recoverable versus fatal extra-write failures. The actual Spring context uses the production notification handler and transactional adapter; validation envelopes archive and commit rejection/progress before acknowledgment without a fact, case or DLQ, while transient envelopes retain case/DLQ recovery. A test-context bean collision and offset-based assertion collision in intermediate runs were corrected before the successful rerun. Oracle, multi-instance integration and downstream deduplication remain unverified. |
| 2026-12-15 | OI-10 isolated test cleanup | Inspect container IDs and exclusive volume attachments; stop and remove only the approved containers and their own volumes; inspect inventory | Both OI-10 containers and their four anonymous volumes are absent; the pre-existing Kafka broker remains running. |
| 2026-12-15 | Phase 8 preflight | Direct `scripts\doctor.ps1`; read-only input, tool, Docker inventory and localhost TCP probes | Direct doctor invocation is blocked by Windows execution policy; no bypass used. Required design inputs, Java, Maven, Python, Docker and Git are available; ports 5432 and 9092 respond and an existing Kafka container is running. Existing services and their data will not be used or changed. |
| 2026-12-15 | Phase 8 observability, partial | `mvn -B -Dtest=FeedObservabilityTest,FeedProcessingHealthTest,RetryObservabilityTest,FeedTopicListenerTest,FeedDlqOutboxTest,FeedConfigurationPropertiesTest,RetryErrorHandlerFactoryTest,LoggingFeedEnvelopeHandlerTest test` | 29 tests passed, none skipped. Counters distinguish committed outcomes from transaction failures, count successful retry-marker and DLQ sends, and retain source topic tags; health tests exercise store, assignment and blocked/recovered states. HTTP endpoint and consumer-lag integration remain to verify; no live broker or database used. |
| 2026-12-15 | Phase 8 local volume, coverage and HTTP | Pack `tools\gen_volume.py --records 50000`; feed `mvn -B org.jacoco:jacoco-maven-plugin:0.8.12:prepare-agent test org.jacoco:jacoco-maven-plugin:0.8.12:report`, with `SENTINEL_FEED_VOLUME_PATH` pointing to the generated file | 91 tests ran: 79 passed, 12 database/broker tests skipped, no failures or errors. The generated 50,000 records passed parser/feed validation using a store stand-in in 4.322 seconds (<10 minutes); this is not AT-7 or a real-store throughput claim. JaCoCo reported 735/817 lines (89.96%). HTTP test verified topic-filtered metrics and unavailable health on isolated ephemeral loopback ports; existing listener tests verify rollback, no acknowledgment and successful redelivery against a transaction stand-in. Hardware: Intel i5-13420H, 8 cores/12 logical processors, 16,890,322,944 bytes RAM, Windows and Java 17. An earlier full run exposed a missing metrics bean in an isolated test context and was corrected before the successful rerun. |
| 2026-12-15 | Phase 8 / V8.3 initial state | `mvn -B -Dtest=FeedGoldenStateDatabaseTest test` against a fresh schema in approved isolated PostgreSQL, with 400 imported directory users and mocked DLQ publication | One test passed without skips: all 619 `CONTROL_EVENT` rows matched `expected_final_state_initial.csv` exactly on key, workflow, status, closed flag, version and timestamp. This is a local component comparison, not the two-instance real-platform IG-3 test. |
| 2026-12-15 | Phase 8 golden outcome and Hospital comparison | Query ordered `OUTCOME_LOG` and `HOSPITAL_CASE` from that isolated schema and compare copied pack rows using the pack checker's last-row-per-key semantics | The pack's `check_outcomes.py` key/outcome/reason comparison matches 1,201 of 1,205 expected rows; four mismatches arise because four rejected envelopes share exported ID `UNPARSEABLE` under OI-3. Comparing event keys too reveals one further mismatch: overlength `TRADEFIX-20261104-000011` record 7 exports an empty key (OI-13). The store produced 33 Hospital cases versus the pack's 37, exactly four fewer envelope cases under OI-12. Neither golden comparison is claimed to pass; no fixture was modified. |
| 2026-12-15 | 8.1 / V8.1 live observability | Focused `FeedLiveObservabilityTest,FeedProcessingHealthTest,FeedKafkaMetricsConfigurationTest`, then `FeedLiveObservabilityTest` with Actuator lag HTTP assertion, against approved isolated PostgreSQL/Kafka | The first selector passed 4 tests and the endpoint rerun passed 1, with no failures or skips. Real assignment, rejection counters, Kafka connectivity and the original-topic-tagged fetch-lag endpoint were verified; an unavailable broker is detected. Kafka client lag represents consumer position, not committed group offsets, which remain a platform integration check. Prior focused tests verified accepted, rejected, retry and parked deltas and non-payload logging. |
| 2026-12-15 | Phase 8 final local suite and outbox regression | Separate `FeedOutboxEndToEndTest` on approved isolated PostgreSQL/Kafka; full Maven test/JaCoCo run with only `SENTINEL_FEED_VOLUME_PATH` enabled | Outbox test passed without skips. Full suite: 94 tests, 80 passed, 14 skipped, no failures or errors; 761/854 lines covered (89.11%). The 50,000-record stand-in completed in 3.174 seconds on the previously recorded hardware; this is not real-stack AT-7. The skipped integration cases do not constitute evidence of passing. |
| 2026-12-15 | Phase 8 isolated test cleanup | Inspect all container IDs, approval labels and volume attachments; stop and remove only the two approved containers and their four exclusively attached volumes; verify inventory | Both approved Phase 8 containers and all four volumes are absent. The pre-existing `intelligent_bhabha` Kafka container remains running; no images or other volumes were removed. |
| 2026-12-15 | 8.2 approved golden snapshots and negative checks | `py -3 scripts\generate_golden_snapshots.py` and `--check`; compare SHA-256 hashes of copied/source pack inputs; negative in-memory missing-envelope and shortened-key cases; `mvn -B -Dtest=FeedGoldenStateDatabaseTest test` against a fresh approved isolated PostgreSQL schema | Generation and check passed; source and copied pack input hashes match, and both altered-input cases failed explicitly. One database test passed without skips, comparing all 619 state rows to the unchanged pack, all 1,205 outcomes as a multiset and all 33 initial Hospital case identities/classes/reasons to the approved snapshots. Original pack discrepancies remain documented under OI-3, OI-12 and OI-13; no Hospital operator-action or downstream integration behavior is implied. |
| 2026-12-15 | 8.2 final local regression | Full Maven test/JaCoCo run with the generated 50,000-record input and database/broker test variables unset | 94 tests: 80 passed, 14 skipped, no failures or errors; 761/854 lines covered (89.11%). The stand-in processed 50,000 records in 3.800 seconds on the recorded hardware; this is not AT-7. Stand-in rollback, no-acknowledgment and redelivery evidence remains in the prior V8.2 row. |
| 2026-12-15 | Phase 8 snapshot database cleanup | Verify exact approved container ID, label and exclusive volume attachment; remove only that container and its own volume; inspect remaining containers | Approved container `sentinel-feed-phase8-snapshots-2f56701a836c` and its single volume are absent. Existing `intelligent_bhabha` remains running; images and unrelated volumes are unchanged. |
| 2026-12-15 | Phase 8 gate | V8.1 metrics/logging and live observability, V8.2 approved snapshot comparison/volume/coverage/resilience and V8.3 exact initial state; pre-gate plan lint | Local gate passed using the approved deviations; coverage exceeds 80%. IG-1 and IG-3 through IG-6, unchanged-pack alignment, real-stack AT-7/AT-8 and Oracle remain open or unverified. |
| 2026-12-15 | Phase 9 preflight | Direct `scripts\doctor.ps1`; read-only input/tool checks, Docker inventory and loopback port probes | Doctor is blocked by Windows execution policy; no bypass used. Required design inputs, Java, Maven, Python, Docker and Git are available; an existing Kafka container is running and ports 9092/5432 respond. Existing services and their data will not be used or changed without approval. |
| 2026-12-15 | 9.1 / V9.1 clean-copy runbook | Follow the runbook in a clean session copy with approved isolated PostgreSQL/Kafka; snapshot check, `mvn -B test`, package, normal and dual starts, health/metric requests and read-only Kafka Admin offset alternative | Snapshot check passed; local suite ran 94 tests, 79 passed, 15 opt-in tests skipped; package succeeded. Both profiles reached health UP with three assigned listeners; a malformed test envelope produced one rejection audit, alert received count 1 and group offset 1/end 1/lag 0. The optional external Kafka CLI was not available; the documented Java client alternative was executed instead. No real-platform integration is claimed. |
| 2026-12-15 | 9.2 / V9.2 handover and negative check | Map every LLD definition-of-done line in section 13 to evidence or an explicit blocked gate; focused `FeedConfigurationValidationTest`; start packaged dual profile without normal schema; run offset alternative without `FEED_GROUP` | Five focused tests passed. Packaged startup exited 1 with `Dual run requires valid store-schema and explicit normal-store-schema.` Missing `FEED_GROUP` exited 1 with its named diagnostic. Section 13 identifies QG-1 as blocked for an unverified complete CI/integration findings report; unresolved OIs are handed over in the runbook and section 3. |
| 2026-12-15 | Phase 9 clean-copy cleanup | Stop the two isolated feed processes; verify exact approved container IDs, labels and exclusive volume attachments; remove only those containers, four volumes and the approved session copy; inspect inventory | Approved Phase 9 resources and copy are absent. The pre-existing `intelligent_bhabha` Kafka container remains running; no other volumes or images were removed. |
| 2026-12-15 | Phase 9 gate | V9.1-V9.2, pre-gate plan lint and approved cleanup | Runbook and local handover pass. IG-1, IG-3 through IG-6 and QG-1 remain BLOCKED; Oracle, original-pack alignment and release readiness are not claimed. |

## 12. Deviation log

| Date | Section or task | Deviation | Reason | Approved by |
|---|---|---|---|---|
| 2026-12-10 | Baseline / plan lint | Used read-only PowerShell inventory for pack counts; official `probe_pack.py` and `check_plan.py` were not run | `py` is unavailable and `python` is a Microsoft Store stub; no tools were installed during baseline | Environment prerequisite; rerun when Python 3 is available |
| 2026-12-10 | V0.3 | Invoked the local doctor in a child PowerShell process with `-ExecutionPolicy Bypass` after user approval | The machine execution policy blocks direct script execution; bypass was process-scoped for this test only and did not change persistent policy | User approved one-time verification |
| 2026-12-11 | Phase 0 toolchain prerequisite | Installed Python 3.15.2 with winget in user scope and Apache Maven 3.10.3 under the user profile; added Maven `bin` to user PATH | Python was required for the plan linter and Maven for the recorded toolchain prerequisite; the user explicitly authorized installing only these tools | User (explicit approval via `authorize_install`) |
| 2026-12-11 | Phase 1 preflight | Direct `scripts\doctor.ps1` invocation was blocked by the machine execution policy; use equivalent read-only PowerShell tool and target-port probes instead of a policy bypass | The doctor is read-only, but this phase does not have approval for another process-scoped execution-policy bypass | Environment constraint; no persistent policy change |
| 2026-12-11 | Phase 2 / V2.1 | Clarify V2.1 to distinguish the probe's 1,257 JSON record-array count from records actually dispatched after contract checks 1-3 | The probe counts JSON-valid arrays without applying `EnvelopeParser`; source sign offset 28 has `MODEL_WORKFLOW_MISMATCH` and must be routed as a whole-envelope failure, so its two records must not be dispatched | Verified pack and contract behavior |
| 2026-12-11 | Phase 2 / V2.2 | Use a subsequent valid alert delivery from another copied fixture line in the stand-in test; the malformed alert line is the final physical line, so no next source line exists | Keep the pack byte-identical and test listener recovery after an unacknowledged handler failure without claiming broker poll/offset behavior | Verified fixture ordering; broker behavior remains unverified |
| 2026-12-11 | Phase 2 / V2.1 and V2.3 | Include the two alert records at source offset 16 in the whole-envelope rejection count; `EnvelopeParser` returns `CONTRACT_UNSUPPORTED`, so expected parsed dispatch is 1,253 records, not 1,255 | Contract checks 1-3 reject unsupported contract versions before record iteration; preserve the real parser behavior and test all three whole-envelope failures | Verified pack and contract behavior |
| 2026-12-11 | Phase 2 / V2.1 and V2.3 | Include the three breach records at source offset 12 in the whole-envelope rejection count; `EnvelopeParser` returns `ENV_INVALID`, reducing expected dispatch to 1,250 records | Contract checks 1-3 reject the invalid envelope before record iteration; preserve the real parser behavior and test the whole-envelope route | Verified pack and contract behavior |
| 2026-12-11 | Phase 3 / D-P7 | Add a store-owned atomic `processDelivery` callback boundary; the store must check completion before invoking feed validation and run record effects in the same transaction | User selected the atomic check-and-process semantics; no separately committed reservation or schema-before-duplicate behavior is allowed | User decision; concrete implementation remains at IG-2 |
| 2026-12-11 | Phase 3 / V3.1 | Keep golden validator comparisons to first-seen records while separately testing duplicate short-circuit with a store stand-in | Stand-in verifies feed ordering only; it cannot establish store locking, transaction atomicity, or crash recovery | Plan rule D-P5; IG-2 remains open |
| 2026-12-14 | Phase 3 / 3.1 counterpart scope | Extend `sentinel-store` with the delivery-wide atomic callback and library packaging needed by feed integration | Its new callback handles one record and cannot directly implement the agreed delivery-wide feed boundary | User authorized changes to `sentinel-store`; D-P7 remains unchanged |
| 2026-12-14 | Phase 3 exit gate / IG-2 | Split the verified atomic-callback portion into IG-2a for the Phase 3 exit; retain the full IG-2 gate as BLOCKED | Full IG-2 also requires Phase 4-5 work, while those phases depend on Phase 3; the PostgreSQL callback evidence permits a separate scoped gate without claiming the rest | User approved splitting the Phase 3 callback gate while keeping full IG-2 blocked |
| 2026-12-14 | Phase 0 restart | Reset Phase 0 tasks to not started and Phases 1-3 to TODO; previous completion claims are retained only as historical evidence | Current checkout inventory contains documentation only and none of the implementation artifacts claimed by the prior evidence rows; user requested Phase 0 restart | User selected restart-phase0 |
| 2026-12-14 | V0.3 doctor execution | Used `-ExecutionPolicy Bypass` only in child PowerShell processes to run the read-only doctor after the machine policy blocked normal invocation | Required to verify invalid/valid root handling; persistent policy was not modified and the user approved this one-time verification | User |
| 2026-12-14 | Phase 4 / OI-8 orchestration | Let the store make authoritative checks 8-11 before invoking the feed's directory decision inside the same transaction; provisionally reserve a new event and remove the reservation on referential rejection | Existing row locks cannot protect an absent key; store's unique CREATE insertion arbitrates concurrent deliveries without a separately committed preflight | User selected store-first integration; scoped PostgreSQL concurrency and rollback tests passed |
| 2026-12-14 | Phase 5 / OI-3 envelope fallback | When no trusted ID is exposed by the rejected-envelope contract, use the raw SHA-256 identity and export `UNPARSEABLE` even for parseable JSON; archive using the Kafka timestamp's UTC date, allow empty bytes, and fail without acknowledgment for null payloads or missing timestamps | The rejection result exposes no trusted header or business date; the existing store requires `UNPARSEABLE` for raw-hash identities | User selected fallback and authorized the necessary `sentinel-store` change |
| 2026-12-14 | Phase 6 / 6.2 terminal transient mapping | Implement transient case and sidecar mapping for parsed deliveries; rejected-envelope exhaustion fails visibly without acknowledgment, and the post-commit sidecar boundary remains open | The current store transaction API accepts transient rejections for records only; it has no transient whole-envelope operation or durable sidecar outbox. Do not mislabel envelope failures or claim durable parking without those boundaries. | Plan constraint; OI-7 and IG-2 remain BLOCKED |
| 2026-12-14 | Phase 6 / 6.2 outbox implementation | Extend `sentinel-store` schema and transaction API for an outbox and transient-envelope recovery, with feed-owned publication | Task 6.2 needs an atomic case/sidecar persistence boundary and a transient operation for rejected envelopes; these are store-owned capabilities outside the original feed-only scope. Retain OI-7's unacknowledged-on-publication-failure policy and integration gates until verified. | User requested starting task 6.2 following the proposed transactional outbox and coordinated store/feed approach |
| 2026-12-14 | Phase 6.2 isolated PostgreSQL test | Pull `postgres:16-alpine`, create `sentinel-feed-phase6-postgres` with a dynamically assigned localhost port, and afterward stop and remove only that container and its own anonymous volume | Verify the new transient-envelope/outbox database test without using the existing PostgreSQL listener or other users' resources | User explicitly approved this named container and its specific cleanup |
| 2026-12-15 | Phase 6.2 dispatch PostgreSQL test | Create `sentinel-feed-phase62-dispatch-test` from the existing `postgres:16-alpine` image with a dynamically assigned localhost port; afterward remove only that container and its own anonymous volume | Verify pending-row dispatch and rollback against an isolated database without touching existing services or other Docker resources | User explicitly approved an isolated PostgreSQL container and its own volume cleanup |
| 2026-12-15 | Phase 6.2 handler ownership | When outbox wiring is implemented, make the feed service the sole DLQ publisher; keep handler notifications but require handlers not to publish DLQ messages | Avoid double publication while retaining the existing handler extension point; other post-commit handler effects are not made durable | User selected feed-only DLQ publishing |
| 2026-12-15 | Phase 6.2 isolated end-to-end test | Create dedicated PostgreSQL and Kafka Docker containers using locally available images and unused localhost ports; remove only those containers and their own volumes after testing | Verify feed outbox publication and redelivery without writing to the user's existing broker or database | User approved isolated PostgreSQL and Kafka containers and cleanup of their own volumes |
| 2026-12-15 | Phase 6.2 publication semantics | Interpret durable/idempotent publication as at-least-once publication with stable keys and mandatory downstream deduplication; verify the downstream deduplication separately in IG-3 | A crash after Kafka accepts a message but before the outbox update commits can produce another copy; a stable key alone does not prevent duplicates | User explicitly accepted at-least-once delivery with downstream deduplication required |
| 2026-12-15 | Phase 7 isolated integration | Create dedicated PostgreSQL and Kafka test containers from the locally available images on unused localhost ports; remove only those containers and their own volumes after testing | Verify duplicate delivery, schema isolation and two-consumer behavior without affecting existing services or data | User approved isolated Phase 7 containers and cleanup of their own volumes |
| 2026-12-15 | Phase 7 dual schema | Require an explicitly declared normal schema distinct from the dual schema, select the pre-existing dual schema with Hikari and reject unverified datasource configurations before use | Existing `store-schema` is not connected to the datasource; safe isolation must be enforced before migrations or processing. Oracle and non-Hikari pools remain unverified | User approved fail-closed Hikari schema selection with a pre-existing schema |
| 2026-12-15 | OI-10 and production handler | Change validation-envelope failures to a rejection outcome and idempotency progress, without a fact, Hospital case or DLQ copy; retain archival and transient case/DLQ recovery. Wire a production notification handler before Phase 8 | User clarified that validation-envelope failures are audit-only, and no Phase 7-9 task explicitly implements a production `FeedEnvelopeHandler` | User specified audit-only behavior and requested immediate handler wiring |
| 2026-12-15 | OI-10 isolated database | Create a dedicated PostgreSQL test container from the local image and remove only that container and its own volume after verification | Verify store/feed transaction effects without touching existing services or data | User approved the isolated PostgreSQL container and its own volume cleanup |
| 2026-12-15 | OI-10 isolated Kafka | Create a dedicated Kafka test container from the local image and remove only that container and its own volumes after verification | Reverify the revised outbox end-to-end test without using the existing broker | User approved the isolated Kafka container and its own volume cleanup |
| 2026-12-15 | Phase 8 isolated integration | Create dedicated PostgreSQL and Kafka test containers on unused loopback ports; remove only those containers and their own volumes after verification | Check the golden state and live observability without using existing services or data | User approved both isolated containers and cleanup of their own volumes |
| 2026-12-15 | Phase 8 golden expectations | Generate separate feed-specific snapshots from the unchanged pack: retain all rejected-envelope outcomes as a multiset with `UNPARSEABLE`, omit exactly four audit-only Hospital cases, and represent the specified overlength key as blank | The unchanged pack conflicts with the approved feed/export behavior; derived snapshots test those explicit decisions without claiming the original pack comparison passes | User approved these expectations; counterpart/contract alignment remains open |
| 2026-12-15 | Phase 8 snapshot verification | Create a fresh isolated PostgreSQL container on an unused loopback port and remove only that container and its own volumes after verification | Re-run the real-store local golden comparisons without using shared services or data | User explicitly approved this container and cleanup |
| 2026-12-15 | Phase 9 clean-copy verification | Create a temporary feed copy in this session's workspace and dedicated loopback-only PostgreSQL and Kafka containers; remove only that copy, those containers and their own volumes after verification | Exercise runbook commands and operational checks without changing shared services or their data | User explicitly approved this verification and cleanup |

## 13. Definition of done (LLD definition of done) mapped to this plan

| LLD line | Evidence or open gate |
|---|---|
| Ordered checks 4 and 6-12 with negative cases | V3.1-V3.2, V4.1-V4.2; PostgreSQL IG-2; Oracle unverified |
| Checks 1-3 and 5 use the contract library without duplicate schema | V1.1; real counterpart IG-1 BLOCKED |
| Record effects commit atomically; offset after DB commit | V5.1-V5.2 and PostgreSQL IG-2; real-platform offsets IG-3 BLOCKED |
| Recoverable extra-field failure does not block the main record; fatal failure rolls back | V5.3 and PostgreSQL IG-2; Oracle unverified |
| Invalid/rejected input archived and routed; no payload logging; failed persistence/DLQ recoverable | V2.2, V3.2, V6.2, V8.1 and OI-10 PostgreSQL/Kafka evidence; downstream IG-3/IG-4 BLOCKED |
| AT-1/3/6 golden results; AT-2 exact initial state of 619 rows before Hospital; AT-7/8 real-stack evidence | V7.1 and V8.2-V8.3 passed locally using approved feed snapshots; unchanged-pack alignment and real-stack IG-3/IG-4/IG-6 BLOCKED |
| Idempotency, partial recovery, metrics and consumer lag observable | V5.2, V7.1 and V8.1 locally; committed group lag and downstream IG-3 BLOCKED |
| >=80% coverage and no blocker/critical findings | V8.2 line coverage 89.11%; CI/integration findings QG-1 BLOCKED |
| Runbook and visible unresolved gates | V9.1-V9.2 and Phase 9 gate evidence; IG-1, IG-3 through IG-6 and QG-1 remain BLOCKED |

## 14. Risks specific to execution

| ID | Risk | Mitigation |
|---|---|---|
| X1 | Tool availability has changed since the historical baseline; current rechecks find Python, Maven, Docker and Git, while Docker runtime readiness and repository metadata must still be verified per task | Re-run read-only probes before affected work; do not install or provision additional tools during a probe |
| X2 | Store Spring Boot app may not be consumable as a same-process library | Resolve packaging and transaction manager at IG-2 before committing to a code boundary |
| X3 | Existing store API does not expose a documented check-4-before-check-5 preflight | Design and test the API jointly; do not close check-order gate based only on a feed-side mock |
| X4 | HLD P3/P4 and cross-partition ordering remain unresolved | Use defaults in section 3 only; document decision and revise plan before changing behavior |
| X5 | Platform LLD and converter directory naming differ from canonical component names | Confirm owners, profile/config names and topic creation during integration; do not rename another repo |
| X6 | `SENTINEL_CONTEXT.md` contains D: paths and tool claims that do not match current runtime | Use the dated C: re-probe in section 2; re-run probes at execution time |
| X7 | BRD's broad validation fact-row requirement conflicts with whole-envelope behavior | User selected outcome/progress only, without fact, case or DLQ; PostgreSQL integration verified, Oracle unverified |
| X8 | Hospital D-2 handling is undecided and outside feed ownership | Preserve `RULE_BREACH_01`; confirm suggested disposition with Hospital/console owner at IG-4 |
| X9 | The pack expects four validation-envelope Hospital cases that the user's audit-only decision excludes | Keep the fixture unchanged and resolve OI-12 with the appropriate owner before claiming the golden comparison passes |
