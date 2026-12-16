# Implementation Plan: `sentinel-contract`

Executable, phase-by-phase plan for building `sentinel-contract` (HLD `contract/` of section 5.1 and the stateless checks 1, 2, 3 and 5 of section 7). Every task has a verification step and every phase has an exit gate, so progress can be checked and resumed at any point in a session.

| Item | Value |
|---|---|
| Component | `sentinel-contract` (repo root `C:\Users\Riya\project-sentinel\sentinel-contract`) |
| Design inputs | [LLD_sentinel-contract.md](./LLD_sentinel-contract.md), [Project_Sentinel_HLD.md](../../docs/Project_Sentinel_HLD.md), [SENTINEL_CONTEXT.md](../../docs/SENTINEL_CONTEXT.md), BRD extract [brd_extracted.md](../../docs/brd_extracted.md) |
| Mock data pack (source) | `C:\Users\Riya\project-sentinel\sentinel-pack` |
| Plan status | Implementation complete; integration gates blocked |
| Effort | 13.5 h (LLD tasks 1 to 7) plus 0 h not in the LLD = 13.5 h |
| Precedence on conflict | BRD, then pack files, then HLD, then LLD, then this plan's decisions (section 3) |

---

## 0. How to use and track this plan

1. **Resume procedure** (do this at the start of every session):
   1. Read section 6 (phase tracker) and find the first phase in the execution order that is not `DONE`.
   2. Run the environment check: `powershell -NoProfile -File .\scripts\doctor.ps1` (created in Phase 0; before that, the probes of section 2) and fix anything it flags. If execution policy blocks scripts, obtain approval for a process-scoped policy before using it.
   3. Open that phase, find the first unchecked task, work it, run its verification step.
2. **Status markers** on tasks: `[ ]` not started, `[~]` in progress, `[x]` done and verified, `[!]` blocked (say why on the line). Phases use `TODO`, `DOING`, `DONE`, `BLOCKED`.
3. **Done means verified.** A task is marked `[x]` only after its verification step passes and an entry is appended to the evidence log (section 11) with the date, the command and the result. No evidence entry means the task is not done.
4. **Phase gate.** A phase becomes `DONE` only when every task is `[x]`, the exit gate passes, and an evidence row named `Phase N gate` exists. Update the tracker (section 6) and the current position in the same edit.
5. **Deviations.** If something has to differ from this plan, record it in the deviation log (section 12) first, then proceed. Never silently change a decision from section 3.
6. **Destructive actions.** Deleting data (files outside the repo, entries in the local Maven repository other than this component's own artifact) needs the user's explicit approval for that action. Record the approval in the deviation log. Approval for one phase does not carry to the next.
7. **Session todos** (SQL `todos` table) mirror the phases for in-session tracking, but this file is the source of truth because the SQL database does not survive across sessions.
8. **Running commands on this machine.** Windows PowerShell 5.1, no Bash and no Git are installed (section 2.1). Maven runs through `.\scripts\mvn.ps1` (PATH first, then the Maven bundled with IntelliJ, then `SENTINEL_MVN`). The effective policy was Restricted on 2026-12-03; user approval for a process-scoped Bypass covered Phase 0 verification only. Do not use `python` (Microsoft Store stub). There is no `py` launcher, so `check_plan.py` cannot run here (risk X2).
9. **Linting this plan.** `py -3 <skill>/scripts/check_plan.py plan <this file>` must report 0 errors before a phase is marked `DONE`. Where Python is unavailable, check the same rules by hand and record that in the evidence row (deviation 2026-12-02).

---

## 1. Scope

**In scope** (LLD section 1): schema resource and loader; typed model; checks 1, 2, 3 (`EnvelopeParser`) and check 5 (`RecordSchemaValidator`); reason-code constants; envelope builder and serializer; transport conventions; pack contract tests; installing the artifact to the local Maven repository.

**Out of scope**: check 4 and checks 6 to 12, Kafka and database code (`sentinel-feed-service`, `sentinel-store`); Hospital cases and record editing (`sentinel-hospital-service`); legacy parsing (`sentinel-converter`); compose stack and scorer (`sentinel-platform`).

**Self-sufficiency rule.** The library needs only Java 17, Maven and its own test fixtures (copies of pack files). It needs no Kafka, no database, no Docker and no other Sentinel repo. It touches other repos only at run time, through the installed artifact (integration gates, section 8).

**Because the other repos may not exist yet**, each phase is verifiable on its own using the pack's `kafka/` and `expected/` files as golden data. Checks that need the real services are listed as integration gates (section 8) and stay `BLOCKED` until they exist.

---

## 2. Verified environment baseline (checked 2026-12-02)

Produced on this machine with read-only probes (`references/environment-baseline.md`), not copied from another plan.

### 2.1 Toolchain

| Item | Found | Implication |
|---|---|---|
| OS and shell | Windows 11 (NT 10.0.26300), Windows PowerShell 5.1.26100.10068; 15.7 GiB RAM, 12 logical CPUs | Scripts are PowerShell 5.1 compatible (no `&&`, no `?.`). Memory is ample for the 50,000-record speed test |
| Bash | No Git for Windows found (`C:\Program Files\Git` absent); WSL launcher not probed | No Bash scripts in this repo |
| Python | `python` and `python3` resolve to `C:\Users\Riya\AppData\Local\Microsoft\WindowsApps\` (Store stubs; `python --version` prints "Python was not found"); `py` is not recognised | `check_plan.py` and `probe_pack.py` cannot run; pack facts in 2.3 were computed with PowerShell; plans are linted by hand (X2) |
| Java | OpenJDK 17.0.21.1 (Microsoft build) at `C:\Users\Riya\java17\jdk-17.0.21.103-hotspot\bin`, on PATH; `JAVA_HOME` not set | Matches BRD stack (Java 17). `mvn.ps1` sets `JAVA_HOME` from the `java` found on PATH for the child process |
| Maven | Not on PATH. IntelliJ IDEA 2026.3.0.1 bundles Maven 3.9.16 at `C:\Program Files\JetBrains\IntelliJ IDEA 2026.3.0.1\plugins\maven-plugin\lib\maven3\bin\mvn.cmd`; `mvn -v` ran successfully with Java 17; platform encoding is Cp1252 | Use the bundled Maven through `scripts\mvn.ps1`; set UTF-8 explicitly in `pom.xml` and in every file read |
| Local Maven cache | `C:\Users\Riya\.m2\repository` holds `com.networknt:json-schema-validator:1.5.1`, `jackson-databind` 2.17.2, `jackson-datatype-jsr310` 2.17.2, `jackson-dataformat-yaml` 2.17.1, `com.ethlo.time:itu` 1.10.2, `slf4j-api` 2.0.13, JUnit Jupiter 5.10.3, AssertJ 3.26.3, `jacoco-maven-plugin` 0.8.12, surefire 3.3.1 and 3.5.6, compiler 3.13.0 and 3.15.0, jar 3.5.1, install 3.1.4 | Offline build is likely but not proven (X1); first build runs online if needed |
| Network | `https://repo.maven.apache.org/maven2/` answered HTTP 200 | Missing dependencies can be downloaded into `.m2` |
| Docker, Node, Git | none of `docker`, `node`, `git` is recognised | This component needs none of them. No `git init`, no commits (decision D-P3) |

### 2.2 Other software on this machine (must be left alone)

| Item | Detail | Handling |
|---|---|---|
| Listening TCP ports | 135, 139, 445, 5040, 7680 and a few high ports (49664 to 49680, 55529) | The library opens no port; no conflict possible |
| Containers | Docker is not installed, so there are none | Not applicable |
| Other projects | `C:\Users\Riya\IdeaProjects`, `.m2` shared with other projects | Never delete or prune anything in `.m2` except this component's own artifact directory `com\meridian\sentinel\sentinel-contract` and only with approval |

### 2.3 Pack facts checked against the data (2026-12-02)

Computed with PowerShell against `C:\Users\Riya\project-sentinel\sentinel-pack` (the skill's `probe_pack.py` could not run).

| Fact | Value |
|---|---|
| Kafka feed lines | sign 29, alert 18, breach 13 = 60 messages; line endings LF (0 carriage returns) |
| Records in the feed | sign 852, alert 140, breach 265 = 1,257 (matches `expected/summary.json` `records_in_feed`) |
| Unparseable line | exactly 1: `sentinel.feed.alert.jsonl` line 18 |
| Envelope-level defects | `LIMITGUARD-20261104-900001` (recordCount 99, 3 records), `WATCHTOWER-20261104-900002` (contractVersion 2.0), `LEDGERONE-20261104-900003` (M-SIGN with COMMS_ALERT; the only COMMS_ALERT line on the sign topic); these hold 2 + 2 + 3 = 7 records |
| Records in messages that pass checks 1 to 3 | 1,257 minus 7 = 1,250 (all have an `extra` block; `comments` and `priority` present in all 1,250) |
| Extra keys in `common` or `mandatory` | 0 in 1,250 records |
| `expected_outcomes.csv` | 1,205 data rows, CRLF; header `messageId,recordIndex,eventKey,outcome,reasonCode` |
| `REJECT_ENVELOPE` rows | 4: `ENV_NOT_JSON` (messageId `UNPARSEABLE`), `ENV_INVALID`, `CONTRACT_UNSUPPORTED`, `MODEL_WORKFLOW_MISMATCH` |
| `SCHEMA_` rows | 10: `SCHEMA_MISSING:mandatory.ownerUid` 2 (`LEDGERONE-20261102-000001#0`, `LEDGERONE-20261103-000003#11`), `SCHEMA_ENUM:mandatory.region` 3 (`TRADEFIX-20261103-000008#9`, `#22`, `TRADEFIX-20261104-000012#15`), `SCHEMA_LENGTH:common.eventKey` 1 (`TRADEFIX-20261104-000011#7`), `SCHEMA_EMPTY:mandatory.subjectIds` 2 (`WATCHTOWER-20261103-000006#4`, `WATCHTOWER-20261104-000010#0`), `SCHEMA_ENUM:mandatory.deskFamily` 2 (`LIMITGUARD-20261103-000005#29`, `LIMITGUARD-20261103-000006#1`) |
| Contract files | `sentinel-envelope-v1.0.schema.json` 295 lines, LF; `field_dictionary.csv` 38 lines (37 data rows), CRLF; `validation_rules.csv` 20 lines (19 data rows), CRLF |
| Pack tools | `check_outcomes.py` always exits 0 and `publish.py` prints success without checking delivery; neither is used by this component |

---

## 3. Decisions locked for this plan

| ID | Decision | Why |
|---|---|---|
| D-P1 | Maven is run through `scripts\mvn.ps1`, resolving PATH, then the IntelliJ-bundled Maven, then `SENTINEL_MVN`; no Maven Wrapper | Maven is not on PATH but a working 3.9.16 exists; the wrapper would download a distribution and add files not asked for |
| D-P2 | Repo scripts are PowerShell 5.1 (`doctor.ps1`, `mvn.ps1`), ASCII only, not Bash | No Bash on this machine; library needs no Linux tooling |
| D-P3 | Git is not installed: `.gitattributes` and `.gitignore` are still created first so the repo is ready, but there is no `git init`, no commit and no `git check-attr` check; verification uses file content and SHA-256 | Installing Git is outside this plan; open item OI-8 |
| D-P4 | Test fixtures are copies inside the repo (`src/test/resources/pack/`), proven byte-identical by SHA-256; the pack path is only an optional drift check (`sentinel.pack.dir`) | The repo must build with no other repo or folder present |
| D-P5 | First build tries `mvn -o` (offline); if an artifact is missing, rerun online so Maven downloads into `.m2`. This is allowed as an implementation prerequisite and recorded in the evidence log | Cache likely complete, not proven |
| D-P6 | Coordinates `com.meridian.sentinel:sentinel-contract:1.0.0`, package `com.meridian.sentinel.contract`, Java release 17 | No source defines them (LLD OI-7); consumers must copy them exactly |
| D-P7 | Versions: Jackson 2.17.2, networknt json-schema-validator 1.5.1, JUnit 5.10.3, AssertJ 3.26.3, JaCoCo 0.8.12, all as `pom.xml` properties | All are in the local cache; Jackson matches the Spring Boot 3.3 line |
| D-P8 | Schema keyword mapping, header leniency and `format` assertion follow LLD section 4 defaults until the open items below are decided | The fallback code, format assertion and duplicate-key strictness are configurable; the selected keyword mappings and spec-defined identifiers remain fixed pending a contract change |
| D-P9 | Hand-run `check_plan.py` rules while Python is missing; the first row of the deviation log records it | Hard rule: facts come from running something; the linter cannot be run, so say so |

### Open items (defaults are used until the owner decides)

| ID | Question | Default used in this plan | Affects |
|---|---|---|---|
| OI-1 | Reason code for pattern, type and format failures; meaning of `SCHEMA_EMPTY` for null and blank values | `SCHEMA_ENUM` (configurable); null, blank and empty give `SCHEMA_EMPTY` | Phase 3 |
| OI-2 | Whether checks 6 and 7 belong in this library | They do not; only checks 1, 2, 3, 5 | Phase 2, 3; IG-1 |
| OI-3 | `ENV_INVALID` for header enum, format and extra-key problems; no `sourceSystem` to `modelCode` check | As LLD section 4.2 | Phase 2 |
| OI-4 | Assert `date` and `date-time` formats | Assert (configurable) | Phase 3 |
| OI-5 | Reject extra keys in `common` and `mandatory` ("closed schema" in the BRD) | Accept, as the pack schema does | Phase 3 |
| OI-6 | P3: identity of unparseable and envelope-failed messages for AT-6 | Library provides `rawSha256` only | Phase 2; IG-1 |
| OI-7 | Artifact coordinates and package | D-P6 | Phase 6; IG-1 to IG-3 |
| OI-8 | Install Git and Python (`py`) so commits and `check_plan.py` become possible | Not installed; work proceeds without them | all phases |
| OI-9 | Independent LLD review by a different model family | Not done; LLD not independently reviewed | before IG-1 |

---

## 4. Target repository layout

```text
sentinel-contract/
  .gitattributes        first file created: LF for text, src/test/resources/pack/** -text
  .editorconfig  .gitignore
  pom.xml               Java 17, UTF-8, versions as properties, JaCoCo rule 0.80
  scripts/
    doctor.ps1          read-only environment check, exits non-zero on a missing tool or pack
    mvn.ps1             resolves Maven and runs it with JAVA_HOME set for the child process
  docs/                 LLD, this plan, runbook.md
  src/main/java/com/meridian/sentinel/contract/   see LLD section 3
  src/main/resources/contract/                    schema copy and sentinel-contract.properties
  src/test/java/com/meridian/sentinel/contract/   unit, pack and throughput tests
  src/test/resources/pack/                        contract, kafka and expected fixtures (never reformatted)
```

---

## 5. Cross-cutting rules (apply in every phase)

1. **Line endings.** Source, XML, properties and scripts are LF (`.gitattributes` first). Fixture data is never reformatted (`-text`); CSV fixtures stay CRLF as in the pack.
2. **Encoding.** `project.build.sourceEncoding` is UTF-8; every byte-to-string conversion names the charset (the platform default is Cp1252).
3. **Scripts.** PowerShell 5.1 compatible, `$ErrorActionPreference = 'Stop'`, every path quoted, a non-zero exit code on failure.
4. **Preflight before side effects.** Check the tool and the target path before writing outside the repo. The only write outside the repo is Maven's `.m2`.
5. **Resources.** The component owns only `target/`, its own files and `.m2\repository\com\meridian\sentinel\sentinel-contract`; never prune `.m2` globally.
6. **No secrets in git.** The library has none; no credentials appear in any file.
7. **Cleanup.** Throw-away files created during verification (temp copies, mutated fixtures, consumer project) are removed in the same task and the removal is named in the evidence row.
8. **Tests ship with code.** Every class and every script behaviour gets a test with a tiny input, including one negative case.
9. **Configuration in one place.** Supported version, configurable fallback, format assertion and test limits are in section 9; spec-defined identifiers and selected keyword mappings are fixed contract behavior.
10. **Verify effects.** Read surefire reports (`target\surefire-reports\*.txt`), the JaCoCo XML and file hashes, not the tool's "BUILD SUCCESS" line alone.

---

## 6. Phase tracker

Update this table whenever a phase changes state. Hours are the plan estimate; LLD task numbers refer to the LLD task breakdown.

| Phase | Name | LLD task | Hours | Depends on | Status | Gate evidence |
|---|---|---|---|---|---|---|
| 0 | Repo bootstrap, conventions, fixtures | 1 | 1.5 | none | DONE | Phase 0 gate, 2026-12-03 |
| 1 | Schema loader, options, reason codes | 2 | 1.5 | 0 | DONE | Phase 1 gate, 2026-12-03 |
| 2 | Envelope parser (checks 1 to 3) | 3 | 2 | 1 | DONE | Phase 2 gate, 2026-12-03 |
| 3 | Record schema validator (check 5) | 4 | 2.5 | 1 | DONE | Phase 3 gate, 2026-12-03 |
| 4 | Model, binder, builder, serializer, conventions | 5 | 2.5 | 3 | DONE | Phase 4 gate, 2026-12-03 |
| 5 | Pack contract, concurrency, speed and coverage tests | 6 | 2 | 2 to 4 | DONE | Phase 5 gate, 2026-12-03 |
| 6 | Install, runbook, definition of done, hand-over | 7 | 1.5 | 0 to 5 | DONE | Phase 6 gate, 2026-12-03 |

Hours check: 1.5 + 1.5 + 2 + 2.5 + 2.5 + 2 + 1.5 = **13.5**.

**Execution order:** 0, 1, 2, 3, 4, 5, 6. Phases 2 and 3 are independent after Phase 1 and may swap; the consumer repo needs Phase 2 first.

**Current position:** All phases complete; IG-1 to IG-3 remain blocked.

---

## 7. Phases

### Phase 0: Repo bootstrap, conventions, fixtures (1.5 h)

**Goal:** a buildable empty Maven project with conventions, an environment check and the pack fixtures proven identical to the source, so every later phase starts from a known state.

**Tasks**
- [x] **0.1** Create `.gitattributes` first (`* text=auto eol=lf`, `src/test/resources/pack/** -text`, `src/main/resources/contract/*.json -text`), then `.editorconfig` (LF, UTF-8, final newline) and `.gitignore` (`target/`, IDE folders).
- [x] **0.2** Create `pom.xml`: Java release 17, UTF-8, dependencies from D-P7, surefire, JaCoCo with a `check` rule at `coverage.min` bound to `verify`, `maven-jar-plugin` and `maven-install-plugin`. All versions are properties.
- [x] **0.3** Create `scripts\doctor.ps1` (Java major version 17 or higher, Maven resolved, pack path if given, reports versions, changes nothing) and `scripts\mvn.ps1` (PATH, then the IntelliJ bundled path found by wildcard, then `SENTINEL_MVN`; sets `JAVA_HOME` for the child only).
- [x] **0.4** Copy the fixtures from the pack: `contract\*` (3 files), `kafka\*.jsonl` (3), `expected\expected_outcomes.csv` into `src\test\resources\pack\<same subfolder>`, and the schema also into `src\main\resources\contract\`. Copy bytes, never through a text editor.
- [x] **0.5** Resolve dependencies once: `.\scripts\mvn.ps1 -o -q dependency:resolve`; if it fails on a missing artifact, rerun without `-o` and log it (D-P5).

**Verification**
- **V0.1** Read `.gitattributes`: it exists, was created before every other repo file (earliest creation time), and contains the two `-text` rules. Negative: a `.gitattributes` missing the data rule is reported by the same check; verify against a temp copy lacking the line, then delete it.
- **V0.2** Compare SHA-256 of the 7 fixture copies and of the main-resource schema copy with their pack sources: zero missing, zero different (8 comparisons). Negative: append one byte to a temp copy of `expected_outcomes.csv`; the comparison reports a mismatch; delete the temp copy.
- **V0.3** `powershell -NoProfile -File .\scripts\doctor.ps1 -Pack C:\Users\Riya\project-sentinel\sentinel-pack` exits 0 and prints Java 17 and Maven 3.9.x. Negative: `-Pack C:\does\not\exist` exits non-zero and names the path; ordinary `-ExecutionPolicy` is not changed.
- **V0.4** `.\scripts\mvn.ps1 -o -q verify` exits 0 with no sources (check `target` exists). Negative: add a temp class with a syntax error, expect a non-zero exit and a compiler error naming the file; delete it.

**Exit gate:** V0.1 to V0.4 pass; no temp file left behind; tracker updated.

---

### Phase 1: Schema loader, options, reason codes (1.5 h)

**Goal:** the compiled schema is available to all later phases, configuration is read from one place and every reason code has a single spelling.

**Tasks**
- [x] **1.1** `ContractOptions` and `sentinel-contract.properties` with the keys and defaults of LLD section 6; system property overrides file; builder for tests; a blank `supported-version` or an unknown `other-keyword-code` is refused with `IllegalArgumentException`.
- [x] **1.2** `SchemaLoader`: read the resource named in the options as UTF-8, compile `$defs/common` and the block listed for each key of `x-model-mandatory` once; immutable and thread-safe; fail fast with a message naming the resource or the missing model key.
- [x] **1.3** `ReasonCode` and `FailureClass` (LLD 4.5) plus `ReasonCodeCatalogueTest` that reads `validation_rules.csv` (CRLF) and compares codes and failure classes.

**Verification**
- **V1.1** `ContractOptionsTest`: defaults equal LLD section 6; a system property overrides a file value; a blank supported version is refused with an error. Read `target\surefire-reports` for `Failures: 0, Errors: 0` and the test count.
- **V1.2** `SchemaLoaderTest`: the dispatch table has exactly three entries `M-SIGN`, `M-ALERT`, `M-BREACH` read from the file; a missing resource fails with a message naming it; a temp schema without `x-model-mandatory` is rejected.
- **V1.3** `ReasonCodeCatalogueTest`: all codes of V1 to V6 and the failure classes agree with the 19 data rows of `validation_rules.csv`; a tiny CSV containing an unknown code is reported missing (negative).

**Exit gate:** V1.1 to V1.3 pass; `.\scripts\mvn.ps1 -o -q verify` exits 0.

---

### Phase 2: Envelope parser (checks 1 to 3) (2 h)

**Goal:** `EnvelopeParser.parse(byte[])` returns `Parsed` or `Rejected` with the exact reason code for every whole-message defect in the pack and never throws.

**Tasks**
- [x] **2.1** `ParseOutcome` (`Parsed`, `Rejected`) with reason code, field detail and `rawSha256` (hex of the received bytes).
- [x] **2.2** Step 1a and 1b of LLD 4.2: complete JSON value check (trailing tokens refused), object root, `header` and `records`, eight header fields present with the right JSON types, `messageId` length at most 100, `recordCount` at least 1 and equal to the record count, extra root or header keys.
- [x] **2.3** Steps 2 and 3: supported version from options, the four valid (model, workflow) pairs; steps evaluated in order, first failure wins.

**Verification**
- **V2.1** `EnvelopeParserTest`: one positive and one negative case per step (empty bytes and a truncated object give `ENV_NOT_JSON`; a JSON array root, a missing header field, `recordCount` 0, a 101-character `messageId` and an extra header key give `ENV_INVALID`).
- **V2.2** Order cases: version 2.0 with an unknown pair gives `CONTRACT_UNSUPPORTED`; count mismatch with version 2.0 gives `ENV_INVALID`; M-SIGN with COMMS_ALERT gives `MODEL_WORKFLOW_MISMATCH`.
- **V2.3** Parse the four pack defect lines from the fixtures (alert line 18, `LIMITGUARD-20261104-900001`, `WATCHTOWER-20261104-900002`, `LEDGERONE-20261104-900003`): exact codes `ENV_NOT_JSON`, `ENV_INVALID`, `CONTRACT_UNSUPPORTED`, `MODEL_WORKFLOW_MISMATCH`; and parse one valid line per topic to `Parsed`.
- **V2.4** Never throws: 12 hostile inputs (null bytes, 1 MiB of `[`, invalid UTF-8, a lone BOM) return `Rejected` and the test fails on any exception; the same bytes give the same `rawSha256` on two calls.

**Exit gate:** V2.1 to V2.4 pass; surefire shows 0 failures.

---

### Phase 3: Record schema validator (check 5) (2.5 h)

**Goal:** `RecordSchemaValidator` reports the pack's 10 `SCHEMA_` reason strings exactly and nothing for valid records.

**Tasks**
- [x] **3.1** `SchemaViolation` and `RecordSchemaValidator.validate(modelCode, record)`: validate `common` against `$defs/common` and `mandatory` against the block named by the model; `extra` is not validated.
- [x] **3.2** Keyword mapping of LLD 4.3 (required to `SCHEMA_MISSING`, enum, min and max rules, null, blank and empty values, the configurable fallback code), dotted paths `common.<field>` and `mandatory.<field>`, bracketed array index.
- [x] **3.3** Stable ordering (block, schema order, keyword) and the `validate-formats` option.

**Verification**
- **V3.1** Using the 10 pack records named in section 2.3 (read from the fixtures by messageId and index): each returns a first violation equal to its `expected_outcomes.csv` reason, character for character.
- **V3.2** Mutation cases on a valid pack record: remove `ownerUid` gives `SCHEMA_MISSING:mandatory.ownerUid`; `region` `"XX"` gives `SCHEMA_ENUM:mandatory.region`; `subjectIds` `[]` gives `SCHEMA_EMPTY:mandatory.subjectIds`; a 65-character `eventKey` gives `SCHEMA_LENGTH:common.eventKey`; `ownerUid` `"x123"` gives the fallback code and the configured override changes it.
- **V3.3** Negative and order: a record with two violations returns the same first violation in 100 repeated runs; a `mandatory` that is a string is refused with a violation, not an exception; `format` assertion off lets a malformed `lastModified` pass, on rejects it.
- **V3.4** A valid pack record from each of the three models returns an empty list; wrong model code for the block (an alert record validated as M-SIGN) reports missing required fields.

**Exit gate:** V3.1 to V3.4 pass; surefire shows 0 failures.

---

### Phase 4: Model, binder, builder, serializer, conventions (2.5 h)

**Goal:** typed access and construction of envelopes with exact decimal values and a deterministic JSON form.

**Tasks**
- [x] **4.1** Model: `Envelope`, `Header`, `EnvelopeRecord`, `Common`, sealed `Mandatory` with `SignMandatory`, `AlertMandatory`, `BreachMandatory`, enums for model, workflow, source, action, priority, control type, business line, region, alert type, desk family, breach type.
- [x] **4.2** `EnvelopeBinder.bind` for records that passed check 5; money fields as `BigDecimal`.
- [x] **4.3** `EnvelopeBuilder` (count always equals records, version from options, default `1.0`, refuses empty list and wrong-model record) and `EnvelopeSerializer.toBytes` (UTF-8, key order header then records, `common`, `mandatory`, `extra`; optional fields omitted, never null).
- [x] **4.4** `KafkaConventions`: five topic names, model to topic map, three header names, `kafkaKey(envelope)`.

**Verification**
- **V4.1** Bind one record of each workflow (PNL_SIGNOFF, TRADE_AMEND, COMMS_ALERT, MANDATE_BREACH) from the fixtures and compare every field with the JSON; `notionalEur`, `breachValue` and `limitValue` keep their exact decimal text.
- **V4.2** Round trip all 1,240 schema-valid records of the 1,250 records in parsed pack messages: filter the 10 schema-invalid records, update each affected envelope's count, bind, serialize, parse again and compare the resulting JSON trees (decimal-normalised). Separately verify the 10 invalid records are rejected before binding. Read both counts from test output.
- **V4.3** Negative: the builder refuses an empty record list, a record of the wrong model and a hand-set mismatched count; the serializer output contains no `null` literal for an absent optional field.
- **V4.4** `KafkaConventionsTest`: topic names equal BRD Spec A; the key is the first record's `eventKey`; an envelope with no records is refused; unknown model code has no topic and raises an error. Everything built here passes `EnvelopeParser` and `RecordSchemaValidator` with no violation.

**Exit gate:** V4.1 to V4.4 pass; surefire shows 0 failures.

---

### Phase 5: Pack contract, concurrency, speed and coverage tests (2 h)

**Goal:** the library is proven against the whole pack and a regression in any check fails the build.

**Tasks**
- [x] **5.1** `PackContractTest` as described in LLD section 5 (60 lines, 4 envelope rejects, 56 parsed messages, 1,250 records, exactly the 10 `SCHEMA_` keys flagged with identical strings); parse `expected_outcomes.csv` with the CRLF line endings and quoted fields handled.
- [x] **5.2** `ThroughputTest`: shared validator on 8 threads gives results identical to one thread; 50,000 generated records within `perf.max-seconds`; print the measured time and CPU count.
- [x] **5.3** Drift check test: when `sentinel.pack.dir` is set, compare fixtures and schema with the pack by SHA-256; when unset, report "skipped" rather than pass silently. Enforce the JaCoCo 0.80 rule in `verify`.

**Verification**
- **V5.1** `.\scripts\mvn.ps1 -o verify`: `PackContractTest` reports 60 lines, 59 parseable, 4 envelope rejects with the four exact codes, 56 parsed messages, 1,250 records validated, 10 flagged. Check the numbers in `target\surefire-reports`, not the build banner.
- **V5.2** Negative (mutation): run the pack check against a temp copy of the fixtures with one `ownerUid` removed from a record that was valid; the check must fail naming that record; delete the temp copy.
- **V5.3** Concurrency: 8 threads over all 1,250 records give the same violation list as a single thread; result equality asserted, not just no exceptions.
- **V5.4** Speed: 50,000 records validate in under `perf.max-seconds` (30); record the measured seconds and 12 CPUs in the evidence row.
- **V5.5** Coverage: `verify` passes at 0.80; negative: `.\scripts\mvn.ps1 -o verify -Dcoverage.min=0.99` exits non-zero with the JaCoCo rule violation. Record the actual line coverage from `target\site\jacoco\jacoco.xml`.
- **V5.6** Drift check with `-Dsentinel.pack.dir=C:\Users\Riya\project-sentinel\sentinel-pack` passes; with the property pointing to a pack copy with one changed byte (temp) it fails; delete the temp copy.

**Exit gate:** V5.1 to V5.6 pass; coverage at or above 80%; all temp files removed.

---

### Phase 6: Install, runbook, definition of done, hand-over (1.5 h)

**Goal:** another repo can depend on the artifact, and a new team member can run and verify the library from one page.

**Tasks**
- [x] **6.1** `.\scripts\mvn.ps1 -o install` (use the online flag only if D-P5 applies) puts `sentinel-contract-1.0.0.jar` in `C:\Users\Riya\.m2\repository\com\meridian\sentinel\sentinel-contract\1.0.0`.
- [x] **6.2** Write `docs\runbook.md` (one page: prerequisites, build, test, install, coordinates for consumers, usage of parser and validator in 10 lines, reset, troubleshooting including the Python and Maven notes).
- [x] **6.3** Map every definition-of-done line (section 13) to an evidence row.
- [x] **6.4** Throw-away consumer project in the temp folder that depends on the artifact and calls the parser on one pack line; remove it afterwards.

**Verification**
- **V6.1** The jar exists; `jar tf` lists `contract/sentinel-envelope-v1.0.schema.json` and the public classes; the schema inside the jar has the same SHA-256 as the pack file.
- **V6.2** The consumer compiles and prints `Parsed` for a valid pack line and `ENV_NOT_JSON` for the alert line 18. Negative: the same consumer with version `9.9.9` fails to resolve offline with a non-zero exit.
- **V6.3** Runbook test: copy the repo without `target` to a temp folder, follow only `docs\runbook.md`, and `doctor.ps1` plus `verify` pass; remove the copy.
- **V6.4** Every definition-of-done line has an evidence row; a missing row is a failure.

**Exit gate:** V6.1 to V6.4 pass; tracker shows phases 0 to 6 `DONE` while gates IG-1 to IG-3 stay `BLOCKED` in section 8.

---

## 8. Integration gates (need other repos, so `BLOCKED` until they exist)

These cannot be verified by this component alone. A gate is never marked `DONE` because the golden-data version passed.

| Gate | Needs | Run | Pass when | Status |
|---|---|---|---|---|
| IG-1 | `sentinel-feed-service` consuming the installed artifact | In that repo: add the D-P6 dependency, publish the three pack topic files in order, run the scorer | AT-1 envelope and schema rows match (4 `REJECT_ENVELOPE` rows and 10 `SCHEMA_` reason strings identical); no consumer-side copy of the schema | BLOCKED |
| IG-2 | `sentinel-converter` producing envelopes with `EnvelopeBuilder` | Run the converter on the clean legacy days and validate every output message with `EnvelopeParser` and `RecordSchemaValidator` | Zero violations; AT-5 differences equal the 27 expected rows (owned by the converter repo) | BLOCKED |
| IG-3 | `sentinel-hospital-service` editing and replaying records | Apply a manifest edit (for example `mandatory.region` fixed) and revalidate through this library before replay | The edited record returns no violation; a wrong edit still returns the original reason code (AT-3, AT-4) | BLOCKED |

---

## 9. Configuration reference

No value is hard-coded in code; all come from here, from `pom.xml` properties or from flags.

| Variable | Default | Notes |
|---|---|---|
| `sentinel.contract.schema-resource` | `/contract/sentinel-envelope-v1.0.schema.json` | classpath location |
| `sentinel.contract.supported-version` | `1.0` | check 2 |
| `sentinel.contract.validate-formats` | `true` | assert `date` and `date-time` (OI-4) |
| `sentinel.contract.other-keyword-code` | `SCHEMA_ENUM` | OI-1 |
| `sentinel.contract.strict-duplicate-json-keys` | `false` | no source rule asks for it |
| `java.release` | `17` | `pom.xml` |
| `jackson.version` | `2.17.2` | `pom.xml` |
| `json-schema-validator.version` | `1.5.1` | `pom.xml` |
| `junit.version` | `5.10.3` | `pom.xml` |
| `jacoco.version` | `0.8.12` | `pom.xml` |
| `coverage.min` | `0.80` | `-Dcoverage.min=` overrides |
| `sentinel.pack.dir` | unset | optional drift check |
| `sentinel.test.fixture.dir` | unset | optional test-only fixture-copy root; does not change the bundled-fixture drift check |
| `perf.records` | `50000` | `-Dperf.records=` |
| `perf.max-seconds` | `30` | `-Dperf.max-seconds=` |
| `SENTINEL_MVN` | unset | full path to `mvn.cmd` |

---

## 10. Amendments to apply to the LLD

Corrections found while planning. Apply them to the LLD and keep the row.

| # | LLD section | Amendment |
|---|---|---|
| A1 | 3 and 6 | `mvn.ps1` resolves Maven as PATH, then the IntelliJ-bundled Maven, then `SENTINEL_MVN` (LLD lists only `SENTINEL_MVN`) |
| A2 | 5 | Pack facts in LLD and plan were computed with PowerShell because `py` is missing; rerun `probe_pack.py` when Python is available |
| A3 | 8 | Add the machine-specific risk: Git is also not installed, so no commit and no `git check-attr` check (D-P3, OI-8) |

---

## 11. Evidence log (append-only)

One row per completed task or gate. A task cannot be marked `[x]` without a row naming its id. A `DONE` phase needs a row named `Phase N gate`. Escape a literal pipe inside a cell as `\|`.

| Date | Task or gate | Command run | Result |
|---|---|---|---|
| 2026-12-02 | Pre-plan baseline | PowerShell probes: `$PSVersionTable`, `Get-Command python,python3,java,mvn,node,docker,git`, `java -version`, IntelliJ `mvn.cmd -v` with `JAVA_HOME` set, `Get-NetTCPConnection -State Listen`, `curl.exe` to repo.maven.apache.org, directory listings of `.m2`, row and line counts of the pack with `ConvertFrom-Json` and `Import-Csv` | Facts recorded in section 2: Java 17 and bundled Maven 3.9.16 usable; Python, Git, Docker, Node absent; 60 messages, 1,257 records, 1,205 expected rows, 4 envelope and 10 `SCHEMA_` rows |
| 2026-12-03 | 0.1, 0.3, 0.4 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\test-bootstrap.ps1` | V0.1 attribute rules and missing-rule negative passed; V0.2 eight matching SHA-256 hashes and mutated-byte mismatch passed; V0.3 Java 17, Maven 3.9 and missing-pack rejection passed. Script removed its own scratch directory. All seven implementation text files verified LF. |
| 2026-12-03 | 0.5 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -q dependency:resolve`, then without `-o`, then offline `dependency:resolve` | First offline attempt failed: dependency plugin not cached; online retry succeeded. Final offline resolution exited 0 and listed 19 resolved project artifacts. |
| 2026-12-03 | 0.2 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -q verify` | V0.4: initial offline verify needed missing JaCoCo plugin dependencies; online retry then offline verify passed. A temporary invalid `Phase0Invalid.java` caused exit 1 with compiler errors naming the file; it was removed and offline verify passed again. The built jar contains the schema. |
| 2026-12-03 | Phase 0 gate | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\test-bootstrap.ps1`; `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -q verify`; `check_plan.py plan` using temporary Python 3.13.5 | V0.1 to V0.4 passed, including negative cases; offline verify produced the jar and schema; test scratch and deliberately invalid Java file removed; pre-gate linter reported 0 errors and 0 warnings. |
| 2026-12-03 | Phase 0 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase0-python` directory and checked the scratch paths | Post-gate lint: 0 errors, 0 warnings. Temporary Python, test scratch and invalid Java file are absent. |
| 2026-12-03 | 1.1 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -Dtest=ContractOptionsTest,SchemaLoaderTest,ReasonCodeCatalogueTest test` | V1.1: 3 options tests passed, including defaults, overrides and invalid inputs. |
| 2026-12-03 | 1.2 | Same targeted test command as 1.1 | V1.2: 6 schema loader tests passed, including all three models, missing resource and dispatch, model references, format assertions, local references and concurrent validation. Schema resource remains byte-identical to the pack. |
| 2026-12-03 | 1.3 | Same targeted test command as 1.1 | V1.3: 2 catalogue tests passed, checking all 19 pack rows and unknown-code rejection. First offline test attempt lacked `surefire-junit-platform:3.3.1`; online retry resolved it under D-P5, and the final targeted run passed offline. |
| 2026-12-03 | 1.2 | Re-ran the targeted offline tests and `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify` | After adding resource-named compilation errors, 7 loader tests and all 12 tests passed; the invalid schema ID is rejected with the resource named. JaCoCo: 104 of 114 lines covered (91.2%). |
| 2026-12-03 | Phase 1 gate | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify`; temporary Python ran `check_plan.py plan` | V1.1 to V1.3 passed; offline verify: 12 tests, 0 failures, 0 errors, 0 skipped; 104 of 114 lines covered. Pre-gate plan lint: 0 errors and 0 warnings. |
| 2026-12-03 | Phase 1 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase1-python` directory | Post-gate lint: 0 errors, 0 warnings. Temporary Python is absent; persistent PowerShell policies remain unchanged. |
| 2026-12-03 | 2.1 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -Dtest=EnvelopeParserTest test` | V2.4: 12 hostile inputs rejected without exceptions; repeated byte-identical inputs produced the same SHA-256; null input has no hash and empty bytes have the standard empty-payload digest. |
| 2026-12-03 | 2.2 | Same targeted test command as 2.1 | V2.1 and V2.3: invalid JSON and envelope structures rejected; all 60 pack lines processed with 56 parsed and the four expected envelope rejection codes. Empty, whitespace and BOM-only cases were corrected after the first test run. |
| 2026-12-03 | 2.3 | Same targeted test command as 2.1 | V2.2: all four valid model/workflow pairs accepted; mismatched pairs and unsupported versions rejected in the specified first-failure order; configured supported version verified. |
| 2026-12-03 | Phase 2 gate | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify`; temporary Python ran `check_plan.py plan` | V2.1 to V2.4 passed; offline verify: 32 tests, 0 failures, 0 errors, 0 skipped; 94.47% line coverage. Pre-gate plan lint: 0 errors and 0 warnings. |
| 2026-12-03 | Phase 2 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase2-python` directory | Post-gate lint: 0 errors, 0 warnings. Temporary Python is absent; persistent PowerShell policies remain unchanged. |
| 2026-12-03 | 3.1 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -Dtest=RecordSchemaValidatorTest test` | V3.1 and V3.4: all 10 pack reasons matched exactly; all other records in 56 parsed messages passed, 1,250 records total; wrong model produced missing fields; `extra` was ignored. |
| 2026-12-03 | 3.2 | Same targeted test command as 3.1 | V3.2: missing, enum, empty, null, blank, length, pattern fallback and override passed; array index and custom-schema `maxItems` mapping passed. Schema-valid empty comments were accepted. |
| 2026-12-03 | 3.3 | Same targeted test command as 3.1 | V3.3: stable full ordering across 100 runs; non-object and missing blocks, unknown model and format on/off tested. Schema alias required order tested. Targeted result: 7 tests, 0 failures, 0 errors, 0 skipped. |
| 2026-12-03 | Phase 3 gate | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify`; temporary Python ran `check_plan.py plan` | V3.1 to V3.4 passed; offline verify after LF normalization: 39 tests, 0 failures, 0 errors, 0 skipped; 302 of 318 lines covered (94.97%). Pre-gate plan lint: 0 errors and 0 warnings. |
| 2026-12-03 | Phase 3 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase3-python` directory | Post-gate plan lint: 0 errors, 0 warnings. Temporary Python is absent; persistent PowerShell policies remain unchanged. LLD lint: 0 errors, 1 warning for a cross-document section reference. |
| 2026-12-03 | 4.1 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o -Dtest=EnvelopeModelTest,EnvelopeParserTest,RecordSchemaValidatorTest test` | V4.1: complete JSON field equality after typed binding for all four workflows; decimal values checked as `BigDecimal`, including a high-precision scale-preserving case. |
| 2026-12-03 | 4.2 | Same targeted test command as 4.1 | V4.2: 1,240 schema-valid records bound and round-tripped; all 10 schema-invalid records rejected before binding. Additional schema-permitted fields and nested exact decimals preserved. |
| 2026-12-03 | 4.3 | Same targeted test command as 4.1 | V4.3: empty list, wrong model, mismatched count and version, and invalid schema record refused; absent optional fields omitted; configured version and deterministic output verified. All filtered pack envelopes passed builder, parser and validator. |
| 2026-12-03 | 4.4 | Same targeted test command as 4.1 | V4.4: five topics, three header identifiers, model mappings and first-record Kafka key verified; empty envelopes and unknown model rejected. Targeted result: 32 tests, 0 failures, 0 errors, 0 skipped. |
| 2026-12-03 | Phase 4 gate | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify`; temporary Python ran `check_plan.py plan` | V4.1 to V4.4 passed; offline verify after LF normalization: 44 tests, 0 failures, 0 errors, 0 skipped; 510 of 538 lines covered (94.8%). Pre-gate plan lint: 0 errors and 0 warnings; schema SHA-256 matches the pack. |
| 2026-12-03 | Phase 4 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase4-python` directory | Post-gate plan lint: 0 errors, 0 warnings. Temporary Python is absent; persistent PowerShell policies remain unchanged. LLD lint: 0 errors, 1 warning for a cross-document section reference. |
| 2026-12-03 | 5.1 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify`; mutation run with `-Dtest=PackContractTest -Dsentinel.test.fixture.dir=<scratch fixtures>` | V5.1: 60 lines, 59 parseable, 4 exact envelope rejects, 56 parsed, 1,250 records and 10 matching schema reasons; quoted CRLF CSV cases passed. V5.2: removed `ownerUid` from scratch `LEDGERONE-20261102-000001#1` and the test failed naming that record and field; scratch removed. Offline dependency resolution initially failed; D-P5 online retry downloaded Jackson CSV 2.17.2 and its parent POM, then offline passed. |
| 2026-12-03 | 5.2 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify` | V5.3: shared validator on 8 threads returned the identical violation lists for all 1,250 records. V5.4: 50,000 unique generated records validated in 0.456 s against the 30 s limit; JVM reported 12 CPUs. |
| 2026-12-03 | 5.3 | Offline `verify`; `-Dcoverage.min=0.99 verify`; drift test with `-Dsentinel.pack.dir` set to the pack and a one-byte-mutated scratch copy | V5.5: 510 of 538 lines covered (94.8%); 0.80 passed and 0.99 failed specifically at the JaCoCo line rule. V5.6: all 7 bundled fixtures and main schema matched the original pack; mutated `expected_outcomes.csv` failed by hash. Unset pack property was explicitly reported as one skipped test; scratch removed. |
| 2026-12-03 | Phase 5 gate | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify`; temporary Python ran `check_plan.py plan` | V5.1 to V5.6 passed; final offline verify: 49 tests, 0 failures, 0 errors, 1 intentionally skipped external-pack check; separate real-pack drift check passed. Coverage 510 of 538 lines (94.8%); scratch removed; pre-gate plan lint 0 errors, 0 warnings. |
| 2026-12-03 | Phase 5 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase5-python` directory | Post-gate plan lint: 0 errors, 0 warnings. Temporary Python is absent; persistent PowerShell policies remain unchanged. LLD lint: 0 errors, 1 warning for a cross-document section reference. |
| 2026-12-03 | 6.1 | `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o install`; `jar tf` and SHA-256 of embedded schema | V6.1: installed JAR and POM in the local repository; all 31 public top-level classes and schema were present. Embedded schema SHA-256 `409F2CBD3A4D5B11A1D877B708B41A0617C7743624173BED9D4F7B7FCF4FF03E` matched the pack. Initial offline install lacked Maven resolver API and util 1.9.22; online retry under D-P5 downloaded both, then offline install passed. |
| 2026-12-03 | 6.2 | In a clean copy without `target`, run the `docs\runbook.md` doctor and offline verify commands; compile and run its Java usage snippet | V6.3: doctor and offline verify passed from the clean copy: 49 tests, 0 failures, 0 errors, 1 skipped drift check; 510 of 538 lines covered. The documented Java snippet validated all 6 records of a schema-valid pack message. Clean copy removed. |
| 2026-12-03 | 6.4 | Offline compile and `java` of throw-away Maven consumer against installed artifact; retry compile with `-Dcontract.version=9.9.9` | V6.2: valid sign line printed `Parsed`; alert line 18 printed `ENV_NOT_JSON`; both exited 0. Version 9.9.9 failed offline dependency resolution with exit 1. Consumer removed. |
| 2026-12-03 | 6.3 | Review `pom.xml`, `ContractOptions`, `EnvelopeParser`, `RecordSchemaValidator`, `FailureClass` and LLD sections 4 and 6; map definition-of-done lines in section 13 | Version, fallback, format, duplicate-key flag and performance limits are configured; fixed Spec A/B identifiers and selected mappings are documented, with OI-1 open. Each definition-of-done line is mapped to task evidence; counterpart integration gates remain blocked. |
| 2026-12-03 | 6.3 | Temporary Python audited section 13 against LLD section 9 and the section 11 task evidence; in-memory negative cases removed one mapping row and referenced missing task evidence | V6.4: all 8 definition-of-done lines have mapped evidence; all checked tasks had evidence; both negative cases failed as expected; IG-1 to IG-3 remain blocked. |
| 2026-12-03 | Phase 6 gate | Offline install, installed-JAR inspection, independent consumer, clean-copy runbook verification and definition-of-done audit; temporary Python ran `check_plan.py plan` | V6.1 to V6.4 passed; clean-copy verify: 49 tests, 0 failures, 0 errors, 1 intentionally skipped external-pack check, 510 of 538 lines covered. Consumer and clean-copy scratch removed; pre-gate plan lint 0 errors, 0 warnings; IG-1 to IG-3 remain blocked. |
| 2026-12-03 | Phase 6 post-gate lint and cleanup | Temporary `python.exe` ran `check_plan.py plan`; removed the approved `.phase6-python` directory | Post-gate plan lint: 0 errors, 0 warnings. Temporary Python is absent; persistent PowerShell policies remain unchanged. LLD lint: 0 errors, 1 warning for a cross-document section reference. |

---

## 12. Deviation log

Record any departure from this plan before acting on it.

| Date | Section or task | Deviation | Reason | Approved by |
|---|---|---|---|---|
| 2026-12-02 | Skill steps 4 and 7 (lint) | `check_plan.py` was not run on the LLD or this plan; both were checked by hand against the script's rules (section formats, tracker, hours, task and verification ids) | No `py` launcher and `python` is a Store stub; nothing is installed during planning | Pending user acknowledgement |
| 2026-12-03 | 0.1 and V0.1 | Create `.gitattributes` before all new implementation files and verify that ordering, excluding the existing design documents. | Both requested design documents existed before Phase 0, so earliest creation time across every repo file is impossible without rewriting user documents. | implementation prerequisite |
| 2026-12-03 | 0.3 and section 5 | Add a small PowerShell test script for bootstrap helpers; keep verification scratch files within the component directory. | The plan requires automated negative tests and forbids unapproved deletion outside the repo. | implementation prerequisite |
| 2026-12-03 | 0.3 and V0.3 | Run Phase 0 scripts with `powershell.exe -NoProfile -ExecutionPolicy Bypass -File`; no persistent policy change. | The machine reports Restricted and all policy scopes Undefined; `powershell.exe -File` exits 1 before loading scripts. | User approved process-scoped Bypass for verification |
| 2026-12-03 | 0.5 and Phase 0 gate | Download the official Python embedded runtime into the repo's temporary `.phase0-python` directory to run the plan linter, then remove that directory. | No installed Python is available; the gate requires the actual linter. | User approved temporary standalone Python and cleanup |
| 2026-12-03 | V0.4 | Retry `verify` online once, then offline, after its offline run failed to resolve JaCoCo plugin dependencies. | Online `dependency:resolve` did not populate Maven plugin transitive dependencies. | implementation prerequisite under D-P5 |
| 2026-12-03 | Phase 1 scripts and gate | Use process-scoped PowerShell Bypass for Phase 1 verification; download the official embedded Python into `.phase1-python` for plan linting and remove it afterward. | PowerShell is Restricted and no working Python is installed; no persistent policy change or system-wide Python install. | User approved Phase 1 process-scoped Bypass and temporary Python cleanup |
| 2026-12-03 | V1.2 | Exercise a malformed schema through an in-memory classpath resource rather than a temporary file. | It tests the same missing-dispatch failure without creating or deleting files outside the repo. | implementation prerequisite |
| 2026-12-03 | Phase 2 scripts and gate | Use process-scoped PowerShell Bypass for Phase 2 verification; download the official embedded Python into `.phase2-python` for plan linting and remove it afterward. | PowerShell is Restricted and no working Python is installed; no persistent policy change or system-wide Python install. | User approved Phase 2 process-scoped Bypass and temporary Python cleanup |
| 2026-12-03 | 2.1 and V2.4 | Represent the fingerprint as an optional value: absent for a null byte array, SHA-256 of exact input bytes otherwise. | A null input has no received bytes to hash; treating it as empty would falsely identify it as an actual empty payload. | implementation prerequisite |
| 2026-12-03 | Phase 3 scripts and gate | Use process-scoped PowerShell Bypass for Phase 3 verification; download the official embedded Python into `.phase3-python` for plan linting and remove it afterward. | PowerShell is Restricted and no working Python is installed; no persistent policy change or system-wide Python install. | User approved Phase 3 process-scoped Bypass and temporary Python cleanup |
| 2026-12-03 | 3.2 and OI-1 | Map null, blank and empty values to `SCHEMA_EMPTY` when they fail the schema; do not reject schema-valid empty values. | The BRD example explicitly includes empty `common.comments`; 290 pack records contain it, so a blanket empty-value rejection contradicts the BRD, schema and pack. | BRD and pack take precedence; open item OI-1 remains |
| 2026-12-03 | Phase 4 scripts and gate | Use process-scoped PowerShell Bypass for Phase 4 verification; download the official embedded Python into `.phase4-python` for plan linting and remove it afterward. | PowerShell is Restricted and no working Python is installed; no persistent policy change or system-wide Python install. | User approved Phase 4 process-scoped Bypass and temporary Python cleanup |
| 2026-12-03 | V4.2 | Round-trip the 1,240 schema-valid records after filtering the 10 schema-invalid records and updating affected envelope counts; verify those 10 failures separately. | The original 1,250-record gate includes records that violate check 5, but the typed binder is specified only for records that passed it. The pack probe counted 1,250 parsed records and 10 expected schema failures. | User approved the adjusted verification |
| 2026-12-03 | 4.2 and 4.3 | Preserve decimal precision when parsing JSON; use `ContractOptions.supportedVersion()` for builder output and require any supplied header version to match it, with `1.0` as the default. | Binding cannot recover precision already lost in parsing; version configuration and the existing parser must remain consistent with builder output. | implementation prerequisite under D-P8 |
| 2026-12-03 | Phase 5 scripts and gate | Use process-scoped PowerShell Bypass for Phase 5 verification; download official embedded Python into `.phase5-python` for plan linting; create and remove Phase 5 scratch files inside this component. | PowerShell is Restricted, Python is unavailable, and the gate requires the actual linter and negative tests; no persistent policy change or system-wide Python install. | User approved Phase 5 process-scoped Bypass and temporary-file cleanup |
| 2026-12-03 | 5.1 | Add test-scoped `jackson-dataformat-csv` using the existing `jackson.version` property; try offline first and use D-P5 if its artifact is missing. | Correctly parse CSV quoting and embedded line endings without a bespoke CSV parser; the existing Jackson modules use the same version. | implementation prerequisite under D-P5 |
| 2026-12-03 | Phase 6 scripts and gate | Use process-scoped PowerShell Bypass; install this component's artifact in the local Maven repository; download official embedded Python into `.phase6-python`; create and remove consumer and clean-copy scratch directories inside this component. | PowerShell is Restricted, Python is unavailable, and the final gate requires a consumer, clean-copy verification and the plan linter; no persistent policy change or system-wide Python install. | User approved Phase 6 setup, local artifact install and temporary-directory cleanup |
| 2026-12-03 | D-P8, section 5 and definition of done | Clarify that spec-defined identifiers and selected keyword-to-reason mappings are fixed, while the unspecified keyword fallback, supported version, format flag and test limits are configurable. | The previous blanket prohibition on hard-coded code mappings conflicted with the fixed contract rules and existing implementation; OI-1 remains open for the assumed mappings. | User approved retaining fixed mappings and clarifying the gate |

---

## 13. Definition of done (LLD definition of done) mapped to this plan

| LLD line | Verified by |
|---|---|
| Every pack feed line gives the expected parse outcome and the 10 `SCHEMA_` rows are reproduced exactly | Evidence 5.1; IG-1 remains blocked |
| Each parser step and keyword mapping has a positive and a negative test | Evidence 2.1, 2.2, 2.3, 3.2, 3.3 |
| Builder output passes the parser and validator; invalid builds are refused | Evidence 4.2, 4.3, 4.4; IG-2 remains blocked |
| Schema resource byte-identical to the pack; every reason code for checks 1 to 5 in `ReasonCode` with the right class | Evidence 0.1, 0.3, 0.4; 1.3; 5.3; 6.1 |
| Shared validator is thread-consistent and handles 50,000 records within the configured time | Evidence 5.2 |
| Supported version, configurable fallback, format assertion and test limits are configured; fixed mappings follow the contract and OI-1 | Evidence 1.1, 3.2, 3.3, 5.2, 6.3 |
| Line coverage at or above 80% | Evidence 5.3 |
| `install` puts the artifact in the local repository and a throw-away consumer compiles | Evidence 6.1, 6.2, 6.4 |

---

## 14. Risks specific to execution

| ID | Risk | Mitigation |
|---|---|---|
| X1 | The local Maven cache lacks a transitive artifact, so `-o` fails | D-P5: rerun online once; record the downloaded artifacts in the evidence row |
| X2 | `check_plan.py` cannot run (no Python); the plan format might have an error the script would find | Hand-checked; run the linter when `py -3` exists (OI-8); re-lint before the first phase is marked `DONE` |
| X3 | The networknt API for compiling `$defs` fragments or asserting formats differs from the LLD assumption | Fallback: build each block schema from the `JsonNode` of `$defs/<name>` with `$defs` embedded; decide in task 1.2 and record the choice as a deviation |
| X4 | Windows default charset Cp1252 corrupts non-ASCII text in tests | UTF-8 in `pom.xml`; explicit charsets in every conversion; one test with a non-ASCII `ownerName` |
| X5 | Library violation order or message wording is not stable across versions | Own sort by block and schema order; the 10 pack strings pinned in tests; version pinned in `pom.xml` |
| X6 | JSON tree equality fails on numeric scale (`1.0` versus `1`) in the round trip | Compare decimal-normalised; the exact-text check for money fields is V4.1 |
| X7 | `.gitattributes` has no effect because Git is absent, so a later `git add` on another machine could convert fixture line endings | `-text` rules are in place from Phase 0; V0.2 hashes prove the working copy; re-run V0.2 after the first commit on a machine with Git |
