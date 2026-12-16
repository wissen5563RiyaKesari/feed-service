# Low-Level Design: `sentinel-contract`

Component LLD for Project Sentinel. Covers the **envelope POJOs and JSON Schema loader** from HLD section 5.1 (`contract/`), plus the stateless whole-message and schema checks (checks 1, 2, 3 and 5 of HLD section 7) that the validator (C3) needs from it (placement **to confirm**, see section 2).

| Item | Value |
|---|---|
| Repo | `sentinel-contract` |
| Owners | HLD section 15 does not assign this repo. It is build-order step 1 ("envelope classes"). Suggested owner: Java lead (consumer and validator owner), **to confirm** |
| Estimate | 13.5 hours (section 7) |
| Depends on | Pack files `contract/sentinel-envelope-v1.0.schema.json`, `contract/field_dictionary.csv`, `contract/validation_rules.csv`; `kafka/*.jsonl` and `expected/expected_outcomes.csv` as test fixtures; BRD Spec A and Spec B; decisions P3, D-6/Q6 in `SENTINEL_CONTEXT.md` section 11 |
| Status | Draft v1. Not independently reviewed. Items marked **to confirm** need a decision from the practice lead or another repo owner |

---

## 1. Purpose and scope

`sentinel-contract` is the Java 17 library that every other Sentinel repo uses to read, build and validate the v1.0 envelope. BRD Spec A: "Every source sends one JSON envelope per Kafka message: a header plus a list of records, each with three blocks. The machine-readable contract is `contract/sentinel-envelope-v1.0.schema.json`". One library means the feed consumer, the Hospital edit-and-replay path and the converter cannot disagree about what a valid envelope is (HLD section 4.1, "one contract, one pipeline").

**In scope:**
- The v1.0 JSON Schema as a classpath resource, byte-identical to the pack file, and a loader for it.
- Typed model: `Envelope`, `Header`, `EnvelopeRecord` (`Common`, one `Mandatory` type per model, `extra`), and the enums of the schema.
- Whole-message checks that need no database: check 1 (`ENV_NOT_JSON`, `ENV_INVALID`), check 2 (`CONTRACT_UNSUPPORTED`), check 3 (`MODEL_WORKFLOW_MISMATCH`).
- Per-record schema check 5, producing exactly the reason codes `SCHEMA_MISSING`, `SCHEMA_ENUM`, `SCHEMA_EMPTY`, `SCHEMA_LENGTH` with the path form `<block>.<field>` (pack: `expected_outcomes.csv`, for example `SCHEMA_MISSING:mandatory.ownerUid`).
- Reason-code and failure-class constants taken from `validation_rules.csv`.
- An envelope builder and serializer (used by the converter and by tests) and the transport conventions of BRD Spec A (topic names, header names, Kafka key rule).

**Out of scope:**
- Check 4 (messageId seen), checks 8 to 12 and the record transaction: `sentinel-feed-service` and `sentinel-store`.
- Check 6 (`DUP_KEY_IN_MESSAGE`) and check 7 (`RULE_*`): `sentinel-feed-service` (**to confirm**, OI-2; the contract exposes typed records so they are small to write there).
- Kafka clients, Spring, database access, Hospital case logic, editing a record by dotted path (`sentinel-hospital-service` owns it; it revalidates through this library).
- Legacy file parsing (`sentinel-converter`).

---

## 2. Interfaces with other repos

No counterpart LLD exists on this machine (only `docs/` of the project is present), so every row below is an assumption. Rows that reference an artifact in another repo become integration gates in the plan (IG-1 to IG-3).

| Counterpart | What this repo provides | What this repo needs from them | Status |
|---|---|---|---|
| `sentinel-feed-service` | Maven artifact `com.meridian.sentinel:sentinel-contract:1.0.0` in the local repository. `EnvelopeParser.parse(byte[])` (checks 1 to 3), `RecordSchemaValidator.validate(modelCode, record)` (check 5), typed model, `KafkaConventions` | Calls these in order 1, 2, 3, then 4 (its own), then 5. Supplies checks 4 and 6 to 12. Maps `ParseOutcome.Rejected` to the Hospital case (messageId `UNPARSEABLE` for ENV_NOT_JSON, as in `expected_outcomes.csv`) | **to confirm** (HLD C3 placement; catalog says "library inside this repo or in contract") |
| `sentinel-hospital-service` | `RecordSchemaValidator` and `EnvelopeParser` to revalidate an edited record or message before replay; `EnvelopeBuilder` to build the replay message (new `messageId`, HLD section 9.3) | Does the edit by dotted path (`fieldToFix`, for example `mandatory.ownerUid`) and parses `correctedValue` as a JSON literal | **to confirm** |
| `sentinel-converter` | `EnvelopeBuilder`, `EnvelopeSerializer`, `KafkaConventions.kafkaKey(envelope)` | Builds envelopes only through the builder; its output must pass `EnvelopeParser` and `RecordSchemaValidator` with no violation (IG-2) | **to confirm** |
| `sentinel-store` | Nothing in code. `field_dictionary.csv` lengths (eventKey 64, status 50, bookOrGroup 50 and others) are the shared fact | Column lengths at least as large as the dictionary | **to confirm** |
| `sentinel-platform` | Nothing at run time. Test fixtures are copies of the pack files (SHA-256 checked) | Pack layout unchanged; `README` of the pack for the source of truth | Known (pack read) |
| `sentinel-console` | Nothing (it talks to the Hospital REST API only) | None | Known (HLD section 10) |

Where the order of checks is concerned, the consumer's order is the HLD section 7 order. This library must not run a later check before an earlier one inside its own methods (section 4.2).

---

## 3. Repo structure

```text
sentinel-contract/
  pom.xml                           Maven, Java 17, UTF-8, JaCoCo; versions as properties
  .gitattributes                    first file: LF for text, data -text
  .editorconfig  .gitignore
  scripts/
    doctor.ps1                      read-only environment check (Java, Maven, pack, ports not needed)
    mvn.ps1                         resolves Maven (PATH, then SENTINEL_MVN) and runs it
  docs/                             LLD, implementation plan, runbook
  src/main/java/com/meridian/sentinel/contract/
    ContractOptions.java            configuration (section 6)
    SchemaLoader.java               loads and compiles the schema once; thread-safe
    EnvelopeParser.java             checks 1 to 3, returns ParseOutcome
    ParseOutcome.java               Parsed or Rejected (reason code, detail, raw SHA-256)
    RecordSchemaValidator.java      check 5, returns the first violation and all violations
    SchemaViolation.java            keyword, path, reason code
    ReasonCode.java  FailureClass.java   constants from validation_rules.csv
    KafkaConventions.java           topic names, header names, Kafka key rule
    model/                          Envelope, Header, EnvelopeRecord, Common, Mandatory (sealed),
                                    SignMandatory, AlertMandatory, BreachMandatory, enums
    io/                             EnvelopeBinder (JsonNode to model), EnvelopeBuilder, EnvelopeSerializer
  src/main/resources/contract/
    sentinel-envelope-v1.0.schema.json   byte copy of the pack file
    sentinel-contract.properties         defaults for ContractOptions
  src/test/java/...                 unit tests and PackContractTest
  src/test/resources/pack/          copies: contract/*, kafka/*.jsonl, expected/expected_outcomes.csv (data -text)
```

---

## 4. Design

### 4.1 Schema resource and loader

- The schema file is copied unchanged into `src/main/resources/contract/`. It is the contract; the library never edits it. A test compares its SHA-256 with the pack file when `sentinel.pack.dir` is set (drift check).
- `SchemaLoader` reads the resource named by `ContractOptions.schemaResource`, compiles `$defs/common` and the three model blocks (`x-model-mandatory`: `M-SIGN` to `$defs/sign`, `M-ALERT` to `$defs/alert`, `M-BREACH` to `$defs/breach`) once, and is immutable afterwards. The dispatch table is read from `x-model-mandatory` in the file, not hard-coded, so a schema change needs no code change.
- Validator library: `com.networknt:json-schema-validator` 1.5.1 with Jackson (draft 2020-12 support; both are already in the local Maven cache on this machine, `.m2`). Whether `format` (`date`, `date-time`) is asserted is a configuration flag; JSON Schema 2020-12 treats `format` as an annotation by default, but the BRD says fields are "validated strictly", so the default is to assert (OI-4).
- The compiled schema objects are thread-safe; two consumer instances and the volume run (AT-7) share one instance.

### 4.2 Whole-message checks (`EnvelopeParser`, checks 1 to 3)

Input is `byte[]` (the Kafka value). The method never throws for bad input; it returns `ParseOutcome`.

| Step | Condition | Result | Source |
|---|---|---|---|
| 1a | Bytes are not one complete JSON value (empty, truncated, trailing tokens) | `Rejected(ENV_NOT_JSON)` | `validation_rules.csv` V1; pack: alert feed line 18 |
| 1b | Root is not an object, `header` or `records` missing or of the wrong type, any of the eight header fields absent or null, wrong JSON type, `messageId` over 100 characters, `recordCount` below 1, unexpected extra key in the root or the header, or `recordCount` differs from the number of `records` | `Rejected(ENV_INVALID)` with a detail naming the field | V1; pack: `LIMITGUARD-20261104-900001` (declares 99, has 3) |
| 2 | `header.contractVersion` is not the supported version (default `1.0`) | `Rejected(CONTRACT_UNSUPPORTED)` | V2; pack: `WATCHTOWER-20261104-900002` (version 2.0) |
| 3 | The pair (`modelCode`, `workflowCode`) is not one of M-SIGN/PNL_SIGNOFF, M-SIGN/TRADE_AMEND, M-ALERT/COMMS_ALERT, M-BREACH/MANDATE_BREACH (includes values outside the enums) | `Rejected(MODEL_WORKFLOW_MISMATCH)` | V3; pack: `LEDGERONE-20261104-900003` (M-SIGN with COMMS_ALERT) |
| ok | none of the above | `Parsed(header, records as JsonNode list, original tree)` | |

Rules of evaluation: steps run in the listed order and stop at the first failure (BRD Spec B). A message with an unsupported version and a record count mismatch reports `ENV_INVALID`; one with version 2.0 and an unknown pair reports `CONTRACT_UNSUPPORTED`.

`Rejected` also carries `rawSha256`, the SHA-256 of the received bytes, as an optional value. It is absent for a null input, which has no received bytes; an empty payload is hashed normally. It exists so the feed service can build a stable identity for an unparseable message if decision P3 (record every messageId on first sight, hash the raw bytes of the unparseable line) is taken. The library does not store anything.

Header values outside their enum (`sourceSystem`) and malformed `generatedAt` / `businessDate` are treated as `ENV_INVALID`; the consistency of `sourceSystem` with `modelCode` is not checked because no source defines it (**to confirm**, OI-3).

### 4.3 Record schema check (`RecordSchemaValidator`, check 5)

`validate(modelCode, record)` takes the `JsonNode` of one record and returns a list of `SchemaViolation` in a fixed order: block `common` first, then `mandatory`; fields in the schema's `required` order followed by other properties in schema order; and keywords for each path in schema order. Paths and keywords break any remaining ties deterministically. The first violation is the reason code the consumer records (stop at first failure, BRD Spec B). The record `extra` block is stored, not validated (BRD Spec A).

Mapping of schema keywords to reason codes and paths (path is relative to the record, dotted, array index in brackets):

| Schema keyword or value | Reason code | Example from the pack |
|---|---|---|
| `required`: the property is absent | `SCHEMA_MISSING:<path>` | `SCHEMA_MISSING:mandatory.ownerUid` (2 rows) |
| `enum` | `SCHEMA_ENUM:<path>` | `SCHEMA_ENUM:mandatory.region` (3), `SCHEMA_ENUM:mandatory.deskFamily` (2) |
| `minItems` or `minLength` violated, or an invalid value is null, blank or empty | `SCHEMA_EMPTY:<path>` | `SCHEMA_EMPTY:mandatory.subjectIds` (2) |
| `maxLength` or `maxItems` | `SCHEMA_LENGTH:<path>` | `SCHEMA_LENGTH:common.eventKey` (1) |
| `pattern`, `type`, `format`, `const` or any other keyword | `ContractOptions.otherKeywordCode`, default `SCHEMA_ENUM` | none in the pack; **to confirm** (OI-1) |

A non-object `mandatory` or `common` block yields the configured fallback code (default `SCHEMA_ENUM`), or `SCHEMA_EMPTY` for null or blank, at that block path (**to confirm**, OI-1). The model block is chosen by `header.modelCode` (BRD Spec A, `x-note` in the schema), never by guessing from the record's fields.

Empty values that the schema permits are accepted: in particular, the BRD example has empty `common.comments`. OI-1 maps a value to `SCHEMA_EMPTY` when it violates the schema; it does not add a blanket non-empty constraint. Missing blocks produce `SCHEMA_MISSING`; null blocks produce `SCHEMA_EMPTY`. A non-object record produces a violation at `record`, and an unknown model code is rejected with `IllegalArgumentException`.

Additional properties inside `common` and `mandatory` are accepted because the pack schema does not forbid them; the BRD says "one closed schema per model". No pack record has an extra key (checked: 0 of 1,250 records in valid envelopes), so tests cannot decide this. Default follows the pack schema; raised as OI-5.

### 4.4 Model, binder, builder

- `Envelope(Header, List<EnvelopeRecord>)`; `Header` has the eight fields as typed values (`OffsetDateTime generatedAt`, `LocalDate businessDate`, enums). `EnvelopeRecord(Common common, Mandatory mandatory, Map<String,Object> extra)`, where `Mandatory` is a sealed interface with `SignMandatory`, `AlertMandatory`, `BreachMandatory` mirroring `field_dictionary.csv` (37 data rows: 8 header, 7 common, 8 M-SIGN, 5 M-ALERT, 8 M-BREACH, 1 for `extra`; the file has 38 lines including its header line, verified by line count).
- `EnvelopeBinder.bind(Parsed, validatedRecords)` is called only for records that passed check 5 and rechecks them; a failed check, inconsistent header count, or `extra` that cannot be represented as an object causes an `IllegalStateException`. Extra is still not checked by `RecordSchemaValidator`. The binder retains schema-permitted additional properties on records and blocks. Parsing and binding preserve exact decimal values (`notionalEur`, `breachValue`, `limitValue` as `BigDecimal`, never double).
- `EnvelopeBuilder` creates envelopes with `recordCount` equal to the number of records and `contractVersion` from `ContractOptions.supportedVersion()` (default `1.0`); it refuses an empty list, a mismatched supplied count or version, a wrong-model record, or an envelope failing the parser or record validator. `EnvelopeSerializer.toBytes(envelope)` writes compact UTF-8 JSON with the key order header, records; `common`, `mandatory`, `extra`. It omits absent optional fields (`priority`, `comments`, `notionalEur`, `currency`) instead of writing null.
- `KafkaConventions`: topic names `sentinel.feed.sign`, `.alert`, `.breach`, `.retry`, `.dlq`; the model to topic map; header names `sourceSystem`, `contractVersion`, `replayed-from`; `kafkaKey(envelope)` is the first record's `eventKey` (BRD Spec A transport rules). These are Spec A identifiers, not tunables, so they are constants.

### 4.5 Reason codes

`ReasonCode` holds the string constants and the `SCHEMA_*` prefixes; `FailureClass` has `VALIDATION`, `BUSINESS_RULE`, `REFERENTIAL`, `TRANSIENT` and a method `of(String reasonCode)` for the codes this library produces. A test reads `validation_rules.csv` (19 data rows: V1 to V6, six RULE_*, A1 to A4, R1, P1, T1 as listed by the file) and asserts that every code the file names for checks 1 to 5 exists as a constant and that the failure class column agrees. Codes of other checks are constants too so the other repos share one spelling.

---

## 5. Test strategy

| Layer | Where it lives | Tooling | What it covers | Runs |
|---|---|---|---|---|
| Unit | `src/test/java` | JUnit 5, AssertJ | Each step of the parser (one positive and one negative case per step), each keyword mapping, binder, builder refusals, serializer round trip, options | every commit |
| Contract (pack) | `PackContractTest` | JUnit 5, fixtures in `src/test/resources/pack/` | All 60 feed lines and 1,257 records of the pack against `expected_outcomes.csv` (below) | every commit |
| Concurrency and speed | `ThroughputTest` | JUnit 5 | One shared validator used by several threads gives the same result as one thread; 50,000 generated records validate within `perf.max-seconds` | every commit; speed test tagged `perf` |
| Coverage | JaCoCo | Maven plugin | Line coverage of new code at or above 80% (BRD NFR) | every build |

**Pack contract test (what "matches" means).** For each line of the three `kafka/*.jsonl` files: parse with `EnvelopeParser`. Expected: 1 unparseable line (alert, line 18) gives `ENV_NOT_JSON`; `LIMITGUARD-20261104-900001` gives `ENV_INVALID`; `WATCHTOWER-20261104-900002` gives `CONTRACT_UNSUPPORTED`; `LEDGERONE-20261104-900003` gives `MODEL_WORKFLOW_MISMATCH`; the other 56 messages are `Parsed`. For every record of those 56 messages: `RecordSchemaValidator` returns a first violation exactly for the 10 (messageId, recordIndex) keys whose `expected_outcomes.csv` reason starts with `SCHEMA_`, with the identical reason string, and none for any other record. The test-scoped Jackson CSV module handles quoted fields and CRLF. Numbers come from the pack: 60 messages (29 sign, 18 alert, 13 breach), 1,257 records (852, 140, 265), 1,205 expected rows, 4 `REJECT_ENVELOPE` rows.

**Acceptance traceability** (BRD section 12 and HLD section 14):

| AT or requirement | Covered by | Fixture from the pack | Needs other repos |
|---|---|---|---|
| AT-1 (contribution: checks 1, 2, 3, 5 reason codes) | `PackContractTest` | `kafka/*.jsonl` (60 lines, 1,257 records), `expected_outcomes.csv` (1,205 rows; 4 envelope rows, 10 `SCHEMA_` rows) | none for this library; end-to-end in `sentinel-feed-service` (IG-1) |
| AT-3 (contribution: envelope-level and schema reasons of the 37 cases) | `PackContractTest` (same keys) | the 4 envelope messages and 10 schema rows above | Hospital case match needs `sentinel-feed-service` and `sentinel-hospital-service` (IG-1, IG-3) |
| AT-4 (contribution: an edited record revalidates) | `RecordSchemaValidatorTest.editedRecordPasses` using a pack record with `region` and `ownerUid` fixed | `TRADEFIX-20261103-000008#9`, `LEDGERONE-20261102-000001#0` | Hospital edit flow (IG-3) |
| AT-5 (contribution: converter output is a valid envelope) | `EnvelopeBuilderTest.builtEnvelopePassesParserAndValidator` | builder output compared with the shape of pack messages | Converter output (IG-2) |
| AT-6 (contribution: deterministic parse and fingerprint) | `EnvelopeParserTest.sameBytesSameOutcomeAndHash` | the redelivered message `TRADEFIX-20261102-000003` appears twice in the feed and parses identically | Idempotency itself is in `sentinel-feed-service` |
| AT-7 (contribution: not the bottleneck) | `ThroughputTest` | 50,000 records generated in the test with the builder (the pack's `gen_volume.py` is not required) | Full volume run in `sentinel-feed-service` |
| BRD Spec A (envelope, header fields, transport rules) | `EnvelopeParserTest`, `KafkaConventionsTest`, `EnvelopeSerializerTest` | `contract/field_dictionary.csv` (38 lines) | none |
| BRD NFR: configuration, coverage 80% | `ContractOptionsTest`, JaCoCo check | none | none |
| AT-2, AT-8, AT-9, AT-10 | not owned or contributed by this repo | none | none |

---

## 6. Configuration

Runtime options are read from `sentinel-contract.properties` (defaults on the classpath), overridable by system properties of the same name and by `ContractOptions.builder()`. Spec-defined identifiers and the selected keyword-to-reason mappings are fixed in the library; the unspecified keyword fallback remains configurable (OI-1).

| Key | Default | Notes |
|---|---|---|
| `sentinel.contract.schema-resource` | `/contract/sentinel-envelope-v1.0.schema.json` | classpath location of the schema |
| `sentinel.contract.supported-version` | `1.0` | check 2 compares `header.contractVersion` with this |
| `sentinel.contract.validate-formats` | `true` | assert `date` and `date-time` formats (OI-4) |
| `sentinel.contract.other-keyword-code` | `SCHEMA_ENUM` | code for pattern, type, format and other keywords (OI-1) |
| `sentinel.contract.strict-duplicate-json-keys` | `false` | reject a JSON object that repeats a key; off because no source rule asks for it |
| Build: `java.release` | `17` | BRD stack |
| Build: `jackson.version` | `2.17.2` | matches Spring Boot 3.3 line; cached locally |
| Build: `json-schema-validator.version` | `1.5.1` | cached locally |
| Build: `junit.version`, `jacoco.version` | `5.10.3`, `0.8.12` | cached locally |
| Build: `coverage.min` | `0.80` | JaCoCo rule |
| Test: `sentinel.pack.dir` | unset | pack root for the drift check; absent means the check is skipped and reported |
| Test: `sentinel.test.fixture.dir` | unset | optional fixture-copy root for negative tests; the drift test always hashes bundled fixtures |
| Test: `perf.records`, `perf.max-seconds` | `50000`, `30` | speed test; 30 s is far inside the 10 minute volume budget (HLD section 12.4); to confirm on first run |
| Script: `SENTINEL_MVN` | unset | full path to `mvn.cmd` when Maven is not on PATH |

---

## 7. Task breakdown and estimate

| # | Task | Hours | When |
|---|---|---|---|
| 1 | Bootstrap: `.gitattributes`, `pom.xml`, `doctor.ps1`, `mvn.ps1`, pack fixtures with hash proof | 1.5 | Day 1 (HLD section 15, step 1) |
| 2 | Schema resource, `SchemaLoader`, `ContractOptions`, `ReasonCode`, `FailureClass`, catalogue test | 1.5 | Day 1 |
| 3 | `EnvelopeParser` and `ParseOutcome` (checks 1 to 3) | 2 | Day 1 to 2 |
| 4 | `RecordSchemaValidator` and keyword mapping (check 5) | 2.5 | Day 2 |
| 5 | Model, `EnvelopeBinder`, `EnvelopeBuilder`, `EnvelopeSerializer`, `KafkaConventions` | 2.5 | Day 2 |
| 6 | `PackContractTest`, `ThroughputTest`, coverage rule | 2 | Day 2 to 3 |
| 7 | Install to the local Maven repository, runbook, definition-of-done evidence | 1.5 | Day 3 |
| | **Total** | **13.5** | |

Pick task 2 and 3 first: the consumer repo needs the parser and the reason codes before it needs anything else. Day numbers are suggestions; HLD section 15 only fixes the order (**to confirm** with the practice lead).

---

## 8. Risks and open questions

| ID | Item | Mitigation or decision needed |
|---|---|---|
| OI-1 | The spec has four schema codes (MISSING, ENUM, EMPTY, LENGTH). Pattern, type and format failures (for example `ownerUid` = `x123`) have no code | Default: `SCHEMA_ENUM` (configurable). No pack row exercises it. Raise as a spec question; `SCHEMA_EMPTY` for null, blank and empty values is also an assumption |
| OI-2 | Where checks 6 and 7 live (HLD C3 "library inside feed-service or contract") | Default: feed-service owns 4 and 6 to 12; this repo only 1, 2, 3, 5. Move later costs one class |
| OI-3 | `ENV_INVALID` for header enum, format and extra-key problems; no `sourceSystem` to `modelCode` consistency check | Default as section 4.2. Raise with the practice lead; the pack has no such case |
| OI-4 | Assert `format` of `date` and `date-time` (BRD "validated strictly") or treat it as annotation (JSON Schema 2020-12 default) | Default: assert (configurable). A source that sends `2026-11-02 07:12:40` without `T` would become `SCHEMA_ENUM` (OI-1). All 1,250 pack records are expected to pass; the pack test proves it |
| OI-5 | BRD says "one closed schema per model", the pack schema does not forbid extra keys in `common` and `mandatory` | Precedence BRD, then pack: the BRD sentence is not a testable rule and the pack schema is the machine-readable contract; default follows the schema file. Log a spec question |
| OI-6 | P3: HLD 12.1 says not to record messageId for failures of checks 1 to 3, but AT-6 then breaks; leaning is to hash raw bytes for unparseable lines | The library only supplies `rawSha256`; the decision and HLD update belong to the architect |
| OI-7 | Artifact coordinates `com.meridian.sentinel:sentinel-contract:1.0.0` and package `com.meridian.sentinel.contract` are not defined by any source | Defaults used; consumer repos must use the same. **to confirm** |
| R-1 | The networknt validator reports violations in its own order and wording; the "first violation" rule needs a stable order | The library sorts violations by block, schema order and keyword; the pack test fixes the 10 expected strings |
| R-2 | Maven, Git, Docker, Node and a working Python are not on PATH on this machine (Maven exists inside IntelliJ; `python` is a Store stub) | Plan baseline records it; scripts do not need Docker or Bash; `check_plan.py` cannot run here (plan risk X2) |
| R-3 | LLD not independently reviewed; no counterpart LLD available to compare interfaces | Run the independent review prompt (`references/review-prompts.md` section 2) with a different model family before IG-1 |

---

## 9. Definition of done

- Every one of the 60 pack feed lines gives the expected parse outcome, and the 10 `SCHEMA_` rows of `expected_outcomes.csv` are reproduced exactly while no other record is flagged (`PackContractTest`; AT-1 and AT-3 contribution).
- Each step of the parser and each keyword mapping has a test with a positive and a negative case (BRD Spec A and B).
- An envelope made by `EnvelopeBuilder` passes the parser and the validator; a record built with the wrong model, an empty list or a mismatched count is refused (AT-5 contribution).
- The schema resource is byte-identical to the pack file (SHA-256) and every reason code in `validation_rules.csv` for checks 1 to 5 exists in `ReasonCode` with the same failure class.
- A shared validator gives identical results across threads and validates 50,000 generated records within the configured time (AT-7 contribution; NFR ordering with two instances).
- Supported version, unspecified keyword fallback, format assertion and test limits use configuration in section 6. Spec-defined identifiers and selected keyword mappings are fixed; OI-1 remains open (BRD NFR configuration).
- Line coverage of new code is at least 80% (BRD NFR), measured by JaCoCo.
- `mvn install` puts the artifact in the local repository and a throw-away consumer project compiles against it (hand-over).
