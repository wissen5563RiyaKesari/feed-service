# Implementation Plan: `sentinel-converter`

Executable, phase-by-phase plan for building `sentinel-converter` (HLD component C11). Every task has a verification step and every phase has an exit gate, so progress can be checked and resumed at any point in a session.

| Item | Value |
|---|---|
| Component | `sentinel-converter` (repo root `C:\Users\Aditi\Documents\sentinal-workspace\sentinal-convertor`) |
| Design inputs | [LLD_sentinel-converter.md](./LLD_sentinel-converter.md), [Project_Sentinel_HLD.md](./Project_Sentinel_HLD.md), [SENTINEL_CONTEXT.md](./SENTINEL_CONTEXT%20(1).md), BRD extract [brd_extracted.md](./brd_extracted.md) |
| Contract dependency | `com.meridian.sentinel:sentinel-contract:1.0.0`, built from `C:\Users\Aditi\Downloads\sentinel-contract\sentinel-contract` (its `docs\LLD_sentinel-contract.md`, `docs\IMPLEMENTATION_PLAN_sentinel-contract.md`, `docs\runbook.md`). The converter builds, serializes and validates envelopes through it (decision D-P11) |
| Mock data pack (source) | `C:\Users\Aditi\Documents\sentinal-workspace\sentinel-pack` |
| Plan status | In progress |
| Effort | 19.5 h (LLD tasks 1 to 9; all plan phases map one to one to LLD tasks) plus 0 h not in the LLD = 19.5 h |
| Precedence on conflict | BRD, then pack files, then HLD, then LLD, then this plan's decisions (section 3) |

---

## 0. How to use and track this plan

1. **Resume procedure** (do this at the start of every session):
   1. Read section 6 (phase tracker) and find the first phase in the execution order that is not `DONE`.
   2. Run the environment check: `powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\doctor.ps1` from the repo root (created in Phase 0; before that, use the probes in section 2) and fix anything it flags. The `Bypass` is process-only and needs the user's approval once per session.
   3. Open that phase, find the first unchecked task, work it, run its verification step.
2. **Status markers** on tasks: `[ ]` not started, `[~]` in progress, `[x]` done and verified, `[!]` blocked (say why on the line). Phases use `TODO`, `DOING`, `DONE`, `BLOCKED`.
3. **Done means verified.** A task is marked `[x]` only after its verification step passes and an entry is appended to the evidence log (section 11) with the date, the command and the result. No evidence entry means the task is not done.
4. **Phase gate.** A phase becomes `DONE` only when every task is `[x]`, the exit gate passes, and an evidence row named `Phase N gate` exists. Update the tracker (section 6) and the current position in the same edit.
5. **Deviations.** If something has to differ from this plan, record it in the deviation log (section 12) first, then proceed. Never silently change a decision from section 3.
6. **Destructive actions.** Deleting data (Kafka topics, database schemas, files outside the repo, the `target` folder) needs the user's explicit approval for that action. Record the approval in the deviation log. Approval for one phase does not carry to the next. Installing software is also an action that needs approval (open item OI-1).
7. **Session todos** mirror the phases for in-session tracking, but this file is the source of truth.
8. **Running scripts on this machine.** Windows PowerShell 5.1 is the shell. Scripts are `.ps1` and are run with `powershell.exe -NoProfile -ExecutionPolicy Bypass -File <script>`. Bash wrappers (`*.sh`) run only through Git Bash by full path (`C:\Program Files\Git\bin\bash.exe`), never bare `bash`; Git Bash is not installed yet, so their execution is skipped and recorded until it is. Python is `py -3` when it exists; `python` on this machine is a Microsoft Store stub.
9. **Linting this plan.** `py -3 <skill>\scripts\check_plan.py plan <this file>` must report 0 errors before a phase is marked `DONE`. `py` is not installed on this machine (section 2), so until a Python 3 runtime is approved (OI-1) the structure is checked by hand against the rules in that script; record which one was used in the evidence row.

---

## 1. Scope

**In scope** (LLD section 1): parsing the four legacy formats; envelope v1.0 construction with deterministic ids through the contract library; CREATE, UPDATE and CLOSE derivation; two-phase publishing with barriers and the `.dual` suffix; dual-run comparison with a real exit code; validation of every message with the contract library; tests, runbook and configuration.

**Out of scope**: normal feed processing (`sentinel-feed-service`), database storage and export views (`sentinel-store`), envelope classes, schema and validator logic (`sentinel-contract`, used here as a library and never copied or re-implemented), Kafka and database provisioning (`sentinel-platform`), checks 4 to 12 and source rules (`sentinel-feed-service`), Hospital processing (`sentinel-hospital-service`).

**Self-sufficiency rule.** The converter builds, tests and runs its conversion without Kafka, a database, Docker or the other running repos: parsing, derivation, envelope output, contract validation and offline comparison use only the byte-identical copy of the pack in `data/` and the installed `sentinel-contract` artifact (a Maven dependency, installed once in Phase 0, task 0.6). It touches the other repos only at run time (Kafka, the feed service's consumer groups, `V_STATE_EXPORT` in two schemas).

**Because the other repos may not exist yet**, each phase is verifiable on its own using the pack's `legacy/` and `expected/` files as golden data, an embedded Kafka broker and an in-memory H2 database. Checks that need the real services are listed as integration gates (section 8) and stay `BLOCKED` until they exist.

---

## 2. Verified environment baseline (checked 2026-12-03)

Produced by running probes on this machine in PowerShell, not by copying another plan. The skill's `probe_pack.py` could not run (no Python), so the pack facts in 2.3 were measured with PowerShell scripts that were kept outside the pack. The Java, Maven, Git, Docker, Python, Node, contract-artifact and repo-folder rows were probed again on 2026-12-03 after the user installed Java and Maven, and replace the first probe (no JDK, no Maven).

### 2.1 Toolchain

| Item | Found | Implication |
|---|---|---|
| OS and shell | Windows 11 Pro, `10.0.26300`; Windows PowerShell `5.1.26100.10068` | `.ps1` scripts are primary; no `&&`, no `?:` in scripts |
| Java | JDK `17.0.11` (Oracle, LTS) at `C:\Program Files\Java\jdk-17`; the VS Code user setting `terminal.integrated.env.windows` puts its `bin` first on PATH and sets `JAVA_HOME` for VS Code terminals | Matches the Java 17 requirement and the contract's `java.release` 17. Outside VS Code terminals `java` may not be on PATH, so `doctor.ps1` reports where it found Java |
| Maven | Apache Maven `3.9.9` at `C:\Users\Aditi\apache-maven-3.9.9-bin\apache-maven-3.9.9`; runs by full path (`mvn --version` shows Java 17.0.11, platform encoding Cp1252). The saved Windows User Path does not yet contain its `bin` folder, so a new terminal does not find `mvn` unless the folder is added to Path or the session sets it | `scripts\mvn.ps1` resolves PATH, then `SENTINEL_MVN`; until the folder is on the User Path, set `SENTINEL_MVN` to `C:\Users\Aditi\apache-maven-3.9.9-bin\apache-maven-3.9.9\bin\mvn.cmd` (no machine path is hard-coded in the script). Set UTF-8 in `pom.xml` and every file read (platform encoding is Cp1252) |
| Git | `git` not found; `C:\Program Files\Git\bin\bash.exe` absent | No repo can be initialised and `*.sh` cannot run until Git for Windows is installed (OI-1) |
| Python | `py` not found; `python` and `python3` resolve to `...\WindowsApps\python.exe` and `python3.exe` (Store stubs; not run) | `check_plan.py` cannot run; use a pinned approved runtime if needed |
| Docker | `docker` not found; no Docker services | Testcontainers tests and real-broker gates cannot run here; embedded Kafka is used for local tests |
| Node | `node` not found | Not needed by this component |
| winget | present at `...\WindowsApps\winget.exe` (first probe) | A possible install route, only with user approval |
| Contract artifact | `C:\Users\Aditi\.m2\repository\com\meridian\sentinel\sentinel-contract\1.0.0\sentinel-contract-1.0.0.jar` does not exist; the contract repo already holds a built `target\sentinel-contract-1.0.0.jar` | The dependency does not resolve until `install` is run in the contract repo (task 0.6, needs approval because it writes outside this repo) |
| Repo folder | `...\sentinal-workspace\sentinal-convertor` holds `.gitattributes` (83 bytes), `.editorconfig` (325), `.gitignore` (13) and `docs\README.md` (419), all written 2026-12-03 15:41; no `pom.xml`, no `data\`, no `scripts\`, no `.git` | Part of task 0.2 exists but has no evidence row; Phase 0 re-checks the files against task 0.2 before ticking it |

### 2.2 Other software on this machine (must be left alone)

| Item | Detail | Handling |
|---|---|---|
| PostgreSQL | Windows service `postgresql-x64-19`, running, process `postgres` (id 3760) listening on port 5432 | Not owned by this project. Never connect, create schemas or change it without the user's approval; tests use in-memory H2 |
| Listening ports | 135, 139, 445, 5040, 5432, 49665 to 49670, 49673, 49674, 49687, 60241, 65393 | The compose ports 9092, 8085, 1521, 8025, 1025 are free at planning time; `doctor.ps1` re-checks |
| Containers | none (Docker not installed) | none |

### 2.3 Pack facts checked against the data (2026-12-03)

Measured with PowerShell on `sentinel-pack\legacy` and `sentinel-pack\expected`.

| Fact | Value |
|---|---|
| Legacy files | 21: LedgerOne 3, LimitGuard 12 (rates, equity, credit, context, each 3 days), TradeFix 3, WatchTower 3 |
| Encodings | TradeFix: UTF-16 LE with BOM, CRLF on all 128 lines of the first file; LimitGuard CSV: no BOM, CRLF; LedgerOne JSON, WatchTower and context XML: no BOM, LF |
| Rows per day (2026-11-02, 03, 04) | LedgerOne 19, 36, 54; TradeFix 127, 254, 380; WatchTower 25, 50, 75; LimitGuard 47, 93, 137 (rates 11, 27, 42; equity 16, 28, 42; credit 20, 38, 53) |
| Legacy events at the end | 646 (TradeFix 380, LedgerOne 54, WatchTower 75, LimitGuard 137); no duplicate keys in any file; no row disappears between days |
| TradeFix | 40 columns on every file; `RESERVED_*` empty in all rows; no empty CCY, notional, owner or region on 2026-11-04; notional pattern digits, comma, two digits for every row; EVENT_TYPE AMEND 194, CANCEL 186; max key length 11 |
| New rows in a non-initial status | TradeFix 167 (42, 37, 88), LedgerOne 22, WatchTower 29, LimitGuard 62 |
| Derived action counts | Phase 1 records 646; phase 2 records 475; messages at batch size 50: 35 (LedgerOne 6, TradeFix 16, WatchTower 6, LimitGuard 7); per topic sign 22, alert 6, breach 7; total records 1,121 |
| Closing rule | For the 619 events of `expected_final_state_initial.csv`, `closed = True` equals "status in SIGNED, JUSTIFIED, CLOSED, RESOLVED" with 0 exceptions (281 closed, 338 open) |
| Legacy against Kafka final state | All 619 events exist in legacy with equal status and `lastModified` (0 differences, credit `Modified` plus `Z`); 27 legacy-only events equal the 27 manifest keys |
| After Hospital | 645 events; the only legacy-only event is `TF-45991804` |
| Directory | `directory_users.csv` 400 rows, `directory_users_late.csv` 8 rows; 6 legacy events reference users only in the late file (all among the 27 differences) |
| LimitGuard | Context XML covers all 137 breaches (1 to 3 limits each), no orphan; `breachValue` greater than `limitValue` for all 137; `isTechnical` changes for 2 rows between 2026-11-02 and 2026-11-03, none after |
| Expected CSVs | CRLF line endings |

---

## 3. Decisions locked for this plan

| ID | Decision | Why |
|---|---|---|
| D-P1 | Java 17, Spring Boot 3.3.x as a non-web CLI (`CommandLineRunner`), Maven, packages under `com.meridian.sentinel.converter` | The draft and HLD name Java and `application.yml`; the Spring stack matches the other repos (BRD section 5) |
| D-P2 | `jackson-dataformat-csv` at the Jackson version that Spring Boot manages (expected 2.17.2, the version the contract was built with), JDK StAX for XML. `jackson-databind`, `jackson-datatype-jsr310` and `json-schema-validator` (1.5.1) come transitively from the contract artifact and are not pinned by the converter | Fewest new dependencies and one set of library versions across repos; Boot 3.3.2 or later is expected to manage Jackson 2.17.2 and is checked in task 0.3 |
| D-P3 | PowerShell scripts are primary (`doctor.ps1`, `mvn.ps1`, `run-conversion.ps1`, `run-dual.ps1`); the draft's `run-conversion.sh` and `run-dual.sh` are thin wrappers | The machine has no Git Bash; the contract runbook uses the same PowerShell approach |
| D-P4 | State is carried forward per event key across days rather than diffing only two files | Same result for cumulative files; tolerates a missing day (LLD 5) |
| D-P5 | Synthesised CREATE is one second before the later state when the times would be equal | HLD 11.3 says "add one second", which orders the CREATE after the later state (amendment A2) |
| D-P6 | Local tests use `EmbeddedKafka` (no Docker) and H2 in PostgreSQL mode; Testcontainers tests are written but run only where Docker exists | Docker is absent; BRD requires Testcontainers in CI |
| D-P7 | Exit codes: 0 success, 1 validation or reconciliation findings, 2 usage or input error, 3 barrier timeout, 4 publish failure | A scorer that exits 0 on mismatch is a known trap |
| D-P8 | The LLD and this plan stay canonical in `C:\Users\Aditi\Documents\sentinal-workspace\doc\`; the repo's `docs/` holds `runbook.md` and a pointer file | The user asked for the documents in that folder; two editable copies would diverge |
| D-P9 | The dual-run directory must contain the late users before the run (LLD risk P3) | Without them the comparison shows 21 rows instead of 27 |
| D-P10 | Plan phases map one to one to the nine LLD tasks (phase N is LLD task N+1) | Keeps the hours identical to the LLD total |
| D-P11 | The converter depends on `com.meridian.sentinel:sentinel-contract:1.0.0` at compile scope and builds envelopes only with its types (`Header`, `Common`, `SignMandatory`, `AlertMandatory`, `BreachMandatory`, `EnvelopeRecord`), `EnvelopeBuilder` and `EnvelopeSerializer`; it validates with `EnvelopeParser` and `RecordSchemaValidator`; topics, header names and the Kafka key come from `KafkaConventions`. No own schema copy, schema loader, validator, canonical writer or Spec A literal | Instruction of the user on 2026-12-03 to align with `sentinel-contract`; one contract means producer and consumer cannot disagree (contract LLD section 1) |
| D-P12 | The message id hash is the first 8 hex of SHA-256 over `EnvelopeSerializer.toBytes` of the envelope built with the id prefix as provisional `messageId`; the final envelope is rebuilt with the full id (LLD 6.1) | The hash and the written bytes come from the same serializer, so they cannot drift, and no converter canonical writer is needed |
| D-P13 | `ContractOptions` is built from `converter.contract-version` and `converter.contract.validate-formats`; `validateFormats` stays `true`; the contract's other options keep their defaults | Date and date-time assertion is required by the contract and the BRD ("validated strictly"); other defaults are contract decisions (contract OI-1, OI-5) |

### Open items (defaults are used until the owner decides)

| ID | Question | Default used in this plan | Affects |
|---|---|---|---|
| OI-1 | May Git for Windows be installed (and Python 3, Docker later)? JDK 17 and Maven 3.9.9 are already present | Phase 0 continues without Git: no `git init`, no commit and no `git check-attr` checks until Git is approved and installed; nothing is installed by this plan on its own | 0, all |
| OI-2 | Is the 19.5 h estimate accepted, or is the draft's 12 h binding? | 19.5 h | all |
| OI-3 | May the converter use the `sentinel-contract` artifact? | Decided 2026-12-03 by the user's instruction: yes, compile scope (D-P11). Owner confirmation as a consumer remains gate IG-1 | 0, 4, IG-1 |
| OI-4 | Feed-service dual-run profile, consumer group ids, directory load of late users | Keys exist in `application.yml`; no value is assumed | 5, IG-3 |
| OI-5 | Is `isTechnical` passed through unchanged when it differs between days? | Yes, pass through | 2, IG-4 |
| OI-6 | Credit `Modified` timezone (HLD Q5) | UTC | 2 |
| OI-7 | Which database for the dual-run comparison (Oracle 23 Free or PostgreSQL 16)? | None at plan time; the JDBC URL is configuration | 6, IG-4 |
| OI-8 | Should the HLD be amended for A1 to A4 (section 10)? | Amendments are listed, not applied to the HLD by this plan | 3, 6 |

---

## 4. Target repository layout

```text
sentinel-converter/                 (C:\Users\Aditi\Documents\sentinal-workspace\sentinal-convertor)
  .gitattributes                    first committed file; data/** -text, *.sh text eol=lf
  .gitignore, .editorconfig
  pom.xml                           Boot 3.3.x, Java 17, JaCoCo 80% rule, pinned dependencies, sentinel-contract.version property (1.0.0)
  config/                           application.yml, application-dual-run.yml
  data/                             byte-identical pack copy: legacy/ expected/ reference/ (no contract/: the schema is embedded in the contract artifact)
  scripts/                          doctor.ps1, mvn.ps1, run-conversion.ps1, run-dual.ps1, *.sh wrappers
  src/main/java/com/meridian/sentinel/converter/
                                    cli, config, legacy, model, mapping, action, envelope (factory, ids, JSONL), validation (contract gate), publish, dualrun
  src/test/java/...                 unit, golden, publish (EmbeddedKafka), dualrun (H2), it (Testcontainers)
  src/test/resources/               tiny fixtures including negative cases
  out/                              generated JSONL and reports (git-ignored)
  docs/                             runbook.md, pointer to the canonical LLD and plan
```

---

## 5. Cross-cutting rules (apply in every phase)

1. **Line endings.** Scripts, YAML and Java are LF, except `*.ps1` which may be CRLF; `.gitattributes` first. Sample data is never reformatted (`data/** -text`); the TradeFix file is UTF-16 and must stay byte-identical.
2. **Executable bit.** After creating a `*.sh` script run `git update-index --chmod=+x <file>` (once Git exists).
3. **Shell options.** Every Bash wrapper: `#!/usr/bin/env bash`, `set -euo pipefail`, quote all variables. Every PowerShell script: `$ErrorActionPreference = 'Stop'` and an explicit non-zero exit on failure.
4. **Preflight before side effects.** Check tools, ports and resource ownership before creating topics or touching a database.
5. **Resources.** Everything the converter creates carries the `.dual` suffix or lives in `out/`; operate only on those; never prune globally.
6. **No secrets in git.** Only the pack's fictional local credentials, supplied through environment variables.
7. **Cleanup.** Throw-away resources created during verification (temporary folders, embedded brokers, listeners) are removed in the same task.
8. **Tests ship with code.** Every class gets automated tests with tiny inputs, including one negative case.
9. **Configuration in one place.** No hard-coded ports, timeouts, batch sizes or versions in code; verified by a test.
10. **Real numbers.** Money fields are `BigDecimal` from the source string; never `double`.

---

## 6. Phase tracker

Update this table whenever a phase changes state. Hours are the plan estimate; LLD task numbers refer to the LLD task breakdown (section 11 of the LLD).

| Phase | Name | LLD task | Hours | Depends on | Status | Gate evidence |
|---|---|---|---|---|---|---|
| 0 | Repo bootstrap and conventions | 1 | 1.5 | none | DONE | V0.1 to V0.6; 2026-12-04; root commit `0b8c8ae` |
| 1 | Configuration, core model, LedgerOne and WatchTower | 2 | 3.5 | 0 | DONE | V1.1 to V1.5; 2026-12-04 |
| 2 | TradeFix and LimitGuard | 3 | 3.5 | 0, 1 | TODO | |
| 3 | Action derivation | 4 | 2 | 1, 2 | TODO | |
| 4 | Envelope factory over the contract library, validation gate, JSONL output | 5 | 2 | 3 | TODO | |
| 5 | Publisher, barriers, CLI and scripts | 6 | 2.5 | 4 | TODO | |
| 6 | Dual-run comparator | 7 | 2 | 3 | TODO | |
| 7 | Offline golden run, coverage, integration test | 8 | 1.5 | 0 to 6 | TODO | |
| 8 | Runbook, definition of done, hand-over | 9 | 1 | 0 to 7 | TODO | |

Hours check: 1.5 + 3.5 + 3.5 + 2 + 2 + 2.5 + 2 + 1.5 + 1 = **19.5**.

**Execution order:** 0, 1, 2, 3, 4, 5, 6, 7, 8. Phase 6 needs only phase 3 (it reads derived state) but runs after phase 5 so the CLI commands it extends already exist.

**Current position:** Phase 2, not started. Phase 1 completed on 2026-12-04.

---

## 7. Phases

### Phase 0: Repo bootstrap and conventions (1.5 h)

**Goal:** a repository with conventions, an environment check, a building empty project and the sample data in place, so every later phase starts from a known state.

**Tasks**
- [x] **0.1** Confirm the toolchain (open item OI-1): `java -version` reports 17 or later (17.0.11 at `C:\Program Files\Java\jdk-17` was found), `mvn -v` reports 3.9.x (3.9.9 found), and note that `git --version` still fails until Git is approved. Nothing is installed without the user's approval; if a required tool is missing, stop and ask.
- [x] **0.2** In `sentinal-convertor`, check the four files that already exist (`.gitattributes`, `.editorconfig`, `.gitignore`, `docs/README.md`) against this task and fix any gap: `.gitattributes` first (`* text=auto`, `*.sh text eol=lf`, `*.ps1 text eol=crlf`, `data/** -text`, `*.csv -text` under `data/`), `.editorconfig`, `.gitignore` (`target/`, `out/`) and a `docs/README.md` pointer to the canonical LLD and plan. Run `git init` and commit `.gitattributes` first only once Git exists (OI-1); until then record "Git not installed" in the evidence row.
- [x] **0.3** Create `pom.xml` (Boot 3.3.x parent, Java 17, dependencies from LLD section 10 including `com.meridian.sentinel:sentinel-contract` at compile scope with its version as the property `sentinel-contract.version`, JaCoCo with a 0.80 line-coverage rule on `verify`), `scripts/mvn.ps1` (finds `mvn.cmd` on PATH, then `SENTINEL_MVN`; sets `JAVA_HOME` for the child process only) and `scripts/doctor.ps1` (reports Java, Maven, Git versions, whether the contract artifact is in the local Maven repository, and whether ports 9092, 8085, 1521, 8025, 1025 are listening; changes nothing). Run `dependency:tree` and record the resolved Jackson, `json-schema-validator` and `sentinel-contract` versions.
- [x] **0.4** Copy the pack parts the converter needs into `data/`: `legacy/` (21 files), `expected/expected_final_state_initial.csv`, `expected_final_state_after_hospital.csv`, `expected_dual_run_differences.csv` and `reference/*.csv`. Do not copy the schema: it is embedded in the contract artifact. Prove byte identity.
- [x] **0.5** Add `ConverterApplication` with a smoke test so `verify` has something to run; commit once Git exists.
- [x] **0.6** Install the contract artifact (needs the user's approval, because it writes to the local Maven repository outside this repo): in `C:\Users\Aditi\Downloads\sentinel-contract\sentinel-contract` run `<mvn.cmd> -o install` (retry without `-o` once if a plugin artifact is missing, and record it). Then rebuild this repo so the dependency resolves.

**Verification**
- **V0.1** If Git exists: `git check-attr text eol -- scripts/doctor.ps1 data/legacy/tradefix/TRADEFIX_EVENTS_20261102.csv`, then the script shows its configured eol and the data file shows `text: unset`. If Git is absent: read `.gitattributes` and confirm it contains the `data/** -text` rule (negative: a temporary copy without the line is reported by the same check; delete the copy), and record that the `git check-attr` check was skipped.
- **V0.2** Compare SHA-256 of every file in `data/` with its source in `sentinel-pack`, then zero missing and zero different (count 21 + 5 = 26 files: 21 legacy, 3 expected CSVs, 2 reference CSVs). Negative: append one byte to a temporary copy of one file, then the comparison reports a mismatch; delete the copy.
- **V0.3** Negative: run `doctor.ps1` in a child process with PATH reduced so that `java` cannot be found, then it exits non-zero and names `java`. Also start a temporary listener on port 9092, run the script, then it reports 9092 as in use and exits 0 or the documented code; stop the listener.
- **V0.4** `scripts\mvn.ps1 -o verify` ends with `BUILD SUCCESS` and the surefire report shows 1 test run, 0 failures. Then add a temporary failing assertion, run again, then it ends non-zero; remove the assertion.
- **V0.5** If Git exists: `git log --stat -1 -- .gitattributes` shows `.gitattributes` in the first commit; otherwise record the skip.
- **V0.6** The jar `C:\Users\Aditi\.m2\repository\com\meridian\sentinel\sentinel-contract\1.0.0\sentinel-contract-1.0.0.jar` exists and its SHA-256 equals that of the contract repo's `target\sentinel-contract-1.0.0.jar` (`install` copies the built jar). `dependency:tree` shows `sentinel-contract:1.0.0` and `json-schema-validator:1.5.1`. Negative: build this repo with `-Dsentinel-contract.version=9.9.9`, then dependency resolution fails (offline) and names the coordinate; no file is left behind.

**Exit gate:** V0.1 to V0.6 pass (the two Git checks may be recorded as skipped while Git is absent); evidence rows written; tracker updated.

---

### Phase 1: Configuration, core model, LedgerOne and WatchTower (3.5 h)

**Goal:** all configuration keys bind from `application.yml`, and two of the four sources parse and map to normalised events.

**Tasks**
- [x] **1.1** `ConverterProperties` (`@ConfigurationProperties("converter")`, validated) and `config/application.yml` with every key of LLD section 10; `application-dual-run.yml` with suffixes and schema names.
- [x] **1.2** `LegacyEvent`, `DayState`, `StatusRules` (initial and closing statuses from configuration, case normalisation) and `Timestamps` (strict ISO-8601 UTC; zone-less input only for configured layouts).
- [x] **1.3** `LedgerOneParser` and `LedgerOneMapper` (returns contract `EnvelopeRecord` with `Common` and `SignMandatory`): check `reportDate` against the file-name date; fixed `controlType SIGN_OFF`; no `extra`; unknown or missing field fails with file and key; region and business line converted to the contract enums.
- [x] **1.4** `WatchTowerParser` (StAX with DTD and external entities disabled) and `WatchTowerMapper` (`AlertMandatory`): `subjectIds` in document order, `extra.channel`, creation time from `raisedOn`.
- [x] **1.5** `LegacyFileLocator`: find files per source by pattern and date, ascending; report a missing day.

**Verification**
- **V1.1** Properties test: start with the default file, then every key of LLD section 10 has a value; remove `converter.batch-size`'s required numeric value (set to `0`), then startup fails with a message naming the key.
- **V1.2** LedgerOne on the three files, then 19, 36 and 54 events; 2026-11-04 status counts PENDING 21, ESCALATED 13, SIGNED 20; mapped sample `LO-G1895-20261102` has `ownerUid u21949`, `status ESCALATED`. Negative: a fixture with `state` missing, then rejected with an error naming the row; a file whose `reportDate` differs from its name, then rejected; a `region` value that is not a contract `Region`, then rejected naming file and row.
- **V1.3** WatchTower on the three files, then 25, 50 and 75 alerts; `WT-300102` has 3 subjects in order `u13724, u96667, u54097`. Negative: an XML fixture with a `DOCTYPE` and an external entity, then rejected and no file is read.
- **V1.4** `Timestamps` negative: `2026-11-02 08:40:38` for a non-configured source is rejected; `2026-13-40T00:00:00Z` is rejected.
- **V1.5** Locator: remove one day from a temporary copy of the folder, then the converter reports the gap; delete the temporary copy.

**Exit gate:** V1.1 to V1.5 pass; `verify` is green; temporary fixtures removed.

---

### Phase 2: TradeFix and LimitGuard (3.5 h)

**Goal:** the two harder sources parse and map: UTF-16 decimal-comma CSV and three CSV layouts joined to the context XML.

**Tasks**
- [ ] **2.1** `TradeFixParser`: detect the BOM `FF FE`, decode UTF-16 LE, parse with `jackson-dataformat-csv` (`;`, header row), require exactly the 40 expected header names in order, accept CRLF and LF, ignore `RESERVED_01` to `RESERVED_25`.
- [ ] **2.2** `TradeFixMapper` (`SignMandatory`): `NOTIONAL_EUR` through `BigDecimal` (comma to point, digits-comma-two-digits only, scale kept), `EVENT_TYPE` to the contract `ControlType`, `TRADE_REF` and `HOD_NAME` to `extra`, `CREATED_DT` to creation time.
- [ ] **2.3** `LimitGuardParser`: layout by file name (rates, equity, credit), exact header check per layout, `Y/N` and `True/False` to boolean, status upper-casing, credit `Modified` with the configured UTC assumption, date-only creation times to `T00:00:00Z`; context XML joined by id into `extra.context.limits[]`.
- [ ] **2.4** `LimitGuardMapper` (`BreachMandatory`): `deskFamily` from layout, `currency` for rates only, `breachType` upper-cased and converted to the contract `BreachType`, no `priority` and no `comments`.

**Verification**
- **V2.1** TradeFix on the three files, then 127, 254 and 380 rows; `TF-45990004` has `notionalEur 3896701.78`, `controlType AMEND`, status `JUSTIFIED`. Negative: a file without the BOM, then rejected; a header with 39 columns, then rejected; a notional `1.234,5` or `12,5`, then rejected.
- **V2.2** LimitGuard on the three days, then 47, 93 and 137 rows (rates 11, 27, 42; equity 16, 28, 42; credit 20, 38, 53); `LG-CR-700112` has `breachType VAR`, status `OPEN`, `lastModified 2026-11-02T08:40:38Z`, 3 context limits. Negative: a flag value `X`, then rejected; a breach id absent from the context file, then rejected with the id; a `breachType` that is not a contract `BreachType`, then rejected.
- **V2.3** Pass-through check: for `isTechnical`, the 2 rows that change between 2026-11-02 and 2026-11-03 carry the source value on both days (OI-5).
- **V2.4** Byte-identity check: the TradeFix fixture used by the tests is the file in `data/` (SHA-256 equals the pack file).

**Exit gate:** V2.1 to V2.4 pass; `verify` is green; line coverage so far is reported.

---

### Phase 3: Action derivation (2 h)

**Goal:** a day-by-day diff that produces phase-1 and phase-2 records with correct actions, timestamps and a derived final state that matches the Kafka-path state.

**Tasks**
- [ ] **3.1** `ActionDerivationService`: carried state per `eventKey`; new key in an initial status gives a phase-1 CREATE; new key in another status gives a phase-1 CREATE with the initial status and creation time and a phase-2 UPDATE or CLOSE; changed key gives a phase-2 UPDATE or CLOSE; unchanged gives nothing.
- [ ] **3.2** Timestamp rules: source `lastModified` unchanged; synthesised CREATE one second before the later state when equal (D-P5); `eventDate` equals the business date; `lastModified` older than carried state fails or skips per `converter.on-regression`.
- [ ] **3.3** Derived final state writer (`eventKey, workflowCode, status, closed, versions, lastModified`) in the pack's column format.

**Verification**
- **V3.1** Counts against LLD section 5: phase 1 records 646 and phase 2 records 475, per source and day exactly as in the table (LedgerOne 19/17/18 and 6/8/23; TradeFix 127/127/126 and 42/81/159; WatchTower 25/25/25 and 8/16/29; LimitGuard 47/46/44 and 18/32/53).
- **V3.2** Compare the derived final state with `data/expected/expected_final_state_initial.csv`, then 619 events equal on `workflowCode`, `status`, `closed`, `lastModified`, and the 27 remaining legacy events equal the 27 keys of `expected_dual_run_differences.csv`.
- **V3.3** Negative mutation: change the status of one event in a copy of the legacy input, then the comparison in V3.2 reports exactly 1 mismatch; remove the copy.
- **V3.4** Unit cases: a CREATE and its UPDATE for one key never share a phase; an event first seen as `JUSTIFIED` gives CREATE `OPEN` then CLOSE; a CREATE time equal to the later state gives a CREATE one second earlier; a regression in `lastModified` fails with exit code 1 when `FAIL` and is skipped when `SKIP`.
- **V3.5** For `TF-45991804` the derived state is present with status `OPEN` (clean short key).

**Exit gate:** V3.1 to V3.5 pass; `verify` is green.

---

### Phase 4: Envelope factory over the contract library, validation gate and JSONL output (2 h)

**Goal:** deterministic envelope messages built and serialized by `sentinel-contract`, proven valid by its parser and record validator, and written in the pack's JSONL format.

**Tasks**
- [ ] **4.1** `EnvelopeFactory` and `MessageIdFactory`: build each chunk with `EnvelopeBuilder.build(header, records)`; header from LLD 6.1 (`contractVersion` from `ContractOptions.supportedVersion()`); records sorted by (`lastModified`, `eventKey`); id prefix `<SOURCE>-<yyyyMMdd>-CNV<phase>-<batch>` as provisional `messageId`, first 8 hex of SHA-256 over `EnvelopeSerializer.toBytes` of that envelope, then rebuild with the full id (D-P12). No own JSON writer or canonical form.
- [ ] **4.2** `ContractValidationGate`: `ContractOptions` built from `converter.contract-version` and `converter.contract.validate-formats` (`true`); for every output line `EnvelopeParser.parse(bytes)` must return `Parsed` and `RecordSchemaValidator.validate(modelCode, record)` must return no violation; any failure aborts with exit code 1 naming messageId, record index and the contract's reason code, path and keyword; assert no repeated `eventKey` inside a message.
- [ ] **4.3** `JsonlWriter`: `out/<topic>.jsonl` (the exact bytes of `EnvelopeSerializer.toBytes` plus one LF per line, UTF-8, no BOM) and `out/manifest.csv` in publish order; topic from `KafkaConventions.topicFor(ModelCode)` plus the configured suffix.
- [ ] **4.4** Kafka metadata helper: key from `KafkaConventions.kafkaKey(envelope)`, header names from `KafkaConventions.SOURCE_SYSTEM_HEADER` and `KafkaConventions.CONTRACT_VERSION_HEADER`; the manifest records the key.

**Verification**
- **V4.1** Convert the pack: 35 messages and 1,121 records; per topic sign 22, alert 6, breach 7; each line parses as JSON; `recordCount` equals the record array length in every message; every `messageId` is at most 100 characters and matches `^[A-Z]+-\d{8}-CNV[12]-\d{3}-[0-9a-f]{8}$`.
- **V4.2** Pass every one of the 35 lines through the gate (`EnvelopeParser` then `RecordSchemaValidator` for all 1,121 records), then 0 rejections and 0 violations.
- **V4.3** Determinism: run the conversion twice into two folders, then SHA-256 of each output file is equal; delete the second folder. Change one input field in a temporary copy, then only the message containing it has a different `messageId` hash; delete the copy.
- **V4.4** Gate negatives on hand-damaged copies of one output line: `ownerUid` `x1`, `eventDate` `2026-02-30`, `generatedAt` not a date-time, an extra header key, a missing `mandatory` block, `modelCode` and `workflowCode` mismatch, `contractVersion` `2.0`, then each is rejected with the contract's reason code (`SCHEMA_*`, `ENV_INVALID`, `MODEL_WORKFLOW_MISMATCH`, `CONTRACT_UNSUPPORTED`). If the date or date-time case passes, `validate-formats` is not effective; fix before continuing. Also: with `converter.contract.validate-formats=false` the options test fails (the value must stay `true`).
- **V4.5** Kafka metadata: the manifest key of each message equals the first record's `eventKey` in the JSONL line; topic names equal `KafkaConventions` constants plus the suffix; a grep of `src/main` finds no literal `sentinel.feed.` and no literal `sourceSystem` or `contractVersion` header name.
- **V4.6** Serializer fidelity: for one TradeFix and one LimitGuard record the written number text equals the legacy text with the comma replaced (`3896701.78`, no exponent, scale kept), and every written `lastModified` equals the source value as `...Z` with seconds present (check at least `LG-CR-700112`, `2026-11-02T08:40:38Z`). If a value differs, record a deviation (risk P14) rather than reformatting the output outside the contract serializer.

**Exit gate:** V4.1 to V4.6 pass; `verify` is green; output folders created for verification removed.

---

### Phase 5: Publisher, barriers, CLI and scripts (2.5 h)

**Goal:** the converter publishes messages in phases to suffixed topics, proves delivery, waits for consumption and exposes commands and exit codes.

**Tasks**
- [ ] **5.1** `PhasedPublisher`: producer `acks=all`, idempotence, key and headers from the Phase 4 metadata helper (`KafkaConventions`), every send awaited with `converter.kafka.send-timeout-ms`; bootstrap from configuration (default `127.0.0.1:9092`).
- [ ] **5.2** Delivery proof: read end offsets per topic before and after; fail with exit code 4 if the delta differs from the number of messages sent.
- [ ] **5.3** `BarrierWaiter`: committed offsets of the configured group against end offsets on every partition, missing commit counts as lag, poll interval and timeout from configuration, exit code 3 on timeout and no further publishing.
- [ ] **5.4** `TopicProvisioner`: create `<topic><suffix>` with 3 partitions only when `create-topics` is true and the suffix is non-empty.
- [ ] **5.5** `ConverterCommand` with `convert`, `publish`, `compare`, `dual`; exit codes of D-P7; `scripts/run-conversion.ps1`, `scripts/run-dual.ps1` and the two `.sh` wrappers (syntax check only until Git Bash exists).

**Verification**
- **V5.1** On `EmbeddedKafka`: publish the 35 messages in manifest order with the barrier disabled, then end offsets sum to 35 (sign 22, alert 6, breach 7) and every record has the key and both headers.
- **V5.2** Negative: point the publisher at a closed port, then it exits with code 4 within the send timeout and reports 0 delivered; nothing is reported as published.
- **V5.3** Barrier: with a test consumer committing offsets after a delay, then phase 2 messages appear only after the commit; with no consumer and a 5 second timeout, then the run exits with code 3 and the phase 2 end offsets remain 0.
- **V5.4** Suffix safety: with an unsuffixed topic name and `create-topics=true`, then the provisioner refuses to create it and exits with code 2.
- **V5.5** CLI: `convert` with a missing `legacy-dir` exits with code 2 and names the setting; `convert` on the pack exits 0. PowerShell scripts return the application's exit code (checked with `$LASTEXITCODE` on a failing run).
- **V5.6** `*.sh` wrappers: if Git Bash is absent, record "skipped, Git Bash not installed" in the evidence row; otherwise run them with `bash -n` through the full path.

**Exit gate:** V5.1 to V5.6 pass or are explicitly recorded as skipped for V5.6 only; embedded broker processes ended; `verify` is green.

---

### Phase 6: Dual-run comparator (2 h)

**Goal:** a reconciliation that outputs the manifest's rows, compares them with the manifest and returns an honest exit code.

**Tasks**
- [ ] **6.1** `StateReader`: JDBC reader of `V_STATE_EXPORT` for two schemas (schema names from configuration) and a CSV reader for offline runs (`converter.compare.kafka-state` `initial` or `after-hospital`).
- [ ] **6.2** `DualRunComparator`: compare on `workflowCode`, `status`, `closed`, `lastModified` per `eventKey`; reasons `rejected or waiting in the Hospital`, `STATUS_MISMATCH`, `LAST_MODIFIED_MISMATCH`, `CLOSED_MISMATCH`, `WORKFLOW_MISMATCH`, `KAFKA_ONLY`; output `out/dual_run_differences.csv` with the manifest's columns and `(missing)`.
- [ ] **6.3** `ManifestDiff`: set comparison with the manifest (order ignored, CRLF tolerated), result line `<n> expected, <m> actual, <x> missing, <y> unexpected`, exit code 1 on any difference.
- [ ] **6.4** Offline `compare` command: derived state against the CSV of the Kafka-path state; a run summary file with counts.

**Verification**
- **V6.1** Offline, Kafka state `initial`: output has 27 rows equal to the manifest, result line `27 expected, 27 actual, 0 missing, 0 unexpected`, exit code 0.
- **V6.2** Offline, Kafka state `after-hospital`: output is exactly 1 row for `TF-45991804`; exit code 1 against the 27-row manifest with `26 missing, 0 unexpected`.
- **V6.3** Negative: remove one event from a temporary copy of the Kafka-state CSV, then 28 rows, 1 unexpected, exit code 1; change one status, then a `STATUS_MISMATCH` row, exit code 1; add an event only in Kafka state, then a `KAFKA_ONLY` row. Delete the temporary copies.
- **V6.4** JDBC path on H2 (PostgreSQL mode) with two schemas and a view `V_STATE_EXPORT` in each: same results as V6.1, and a missing view or schema ends with exit code 2 naming it.
- **V6.5** The reader accepts the pack's CRLF CSVs and the view's `closed` values `True` and `False` (string) and rejects any other value.

**Exit gate:** V6.1 to V6.5 pass; `verify` is green.

---

### Phase 7: Offline golden run, coverage, integration test (1.5 h)

**Goal:** the whole conversion and comparison is proven offline on the pack, coverage is enforced, and the real-broker test exists.

**Tasks**
- [ ] **7.1** `ConverterEndToEndTest`: convert, validate through the contract gate, derive state and compare in one test on `data/`; assert the counts of sections 2.3 and 5 of this plan and LLD.
- [ ] **7.2** Enforce the JaCoCo rule at 0.80 line coverage on `verify`; add missing negative tests where coverage is below target.
- [ ] **7.3** Testcontainers Kafka test repeating V5.1 to V5.3 on a real broker, enabled only when Docker is present.
- [ ] **7.4** Configuration-literal test: scan `src/main` for hard-coded ports, hosts, timeouts and the batch size, with an allow-list for configuration defaults.

**Verification**
- **V7.1** `scripts\mvn.ps1 -o verify` passes with the end-to-end test green; JaCoCo report at `target\site\jacoco` shows at least 80% line coverage of `com.meridian.sentinel.converter`.
- **V7.2** Negative: temporarily set the JaCoCo minimum to 0.99, then `verify` fails with a coverage message; restore 0.80.
- **V7.3** Introduce a literal `9092` in a main class on a temporary branch (or a temporary copy while Git is absent), then the configuration test fails; revert.
- **V7.4** Testcontainers test: where Docker is absent, then it is reported as skipped (not passed) and an evidence row says so; gate IG-6 stays `BLOCKED`.

**Exit gate:** V7.1 to V7.4 pass; coverage at or above 80%; temporary changes reverted.

---

### Phase 8: Runbook, definition of done, hand-over (1 h)

**Goal:** a new team member can build, test, convert, publish and compare from one page.

**Tasks**
- [ ] **8.1** Write `docs/runbook.md` (prerequisites, check, build and test, convert, publish with barriers, compare, reset, troubleshoot), in the style of the `sentinel-contract` runbook; the reset step removes only this component's `target` and `out` folders, after approval.
- [ ] **8.2** Map every definition-of-done line (section 13) to an evidence row; list the integration gates still `BLOCKED`.
- [ ] **8.3** Hand-over note: where the canonical LLD and plan live, open items OI-1 to OI-8, how to start the dual run once the other repos exist.

**Verification**
- **V8.1** Fresh-copy test: copy the repo (without `target` and `out`) into a temporary folder, follow only the runbook, then `doctor.ps1`, `verify` and `convert` pass; remove the temporary folder.
- **V8.2** Every definition-of-done line has an evidence row; a missing row is a failure.
- **V8.3** Negative: follow the runbook's troubleshooting step for a missing Maven (unset `SENTINEL_MVN` in a child process), then `doctor.ps1` exits non-zero with the documented message.

**Exit gate:** V8.1 to V8.3 pass; tracker shows phases 0 to 8 `DONE` except gates marked `BLOCKED` in section 8.

---

## 8. Integration gates (need other repos, so `BLOCKED` until they exist)

These cannot be verified by this component alone. A gate is never marked `DONE` because the golden-data version passed.

| Gate | Needs | Run | Pass when | Status |
|---|---|---|---|---|
| IG-1 | Owner of `sentinel-contract` confirms the converter as an approved consumer (contract LLD section 2 lists it as **to confirm**) and no contract change is pending (version bump, contract OI-1 or OI-5 outcome) | Compare the coordinates in `dependency:tree` with the owner's released artifact, then rerun the converter's contract gate (V4.2) against the artifact built from the owner's final commit; optionally run the contract repo's `verify` with `-Dsentinel.pack.dir=<pack>` for its drift test | Written owner confirmation; coordinates `com.meridian.sentinel:sentinel-contract:1.0.0` unchanged; 0 rejected messages and 0 record violations for the 35 messages. The local V4.2 run on the installed artifact does not close this gate | BLOCKED |
| IG-2 | Docker, `sentinel-platform` compose (Kafka on `127.0.0.1:9092`) | `run-dual.ps1 publish` against the real broker with `create-topics=true` | Three `.dual` topics exist with 3 partitions; end offsets sum to 35 (sign 22, alert 6, breach 7) | BLOCKED |
| IG-3 | `sentinel-feed-service` with the dual-run profile and the late users loaded in the dual schema (OI-4) | Publish with the barrier enabled | Each phase is consumed before the next is published; no barrier timeout; group ids match configuration | BLOCKED |
| IG-4 | `sentinel-store` with `V_STATE_EXPORT` in schemas `sentinel` and `sentinel_dual`; database chosen (OI-7) | `run-dual.ps1 compare` before any Hospital work | Result line `27 expected, 27 actual, 0 missing, 0 unexpected`, exit code 0 (AT-5) | BLOCKED |
| IG-5 | IG-3 and IG-4 complete | Run the converter a second time without clearing the dual schema | Outcome log of the dual schema shows only `DUPLICATE_DELIVERY_IGNORED` for the new messages; no new fact rows or cases (AT-6, converter part) | BLOCKED |
| IG-6 | Docker | `verify` with the Testcontainers test enabled (CI or local) | Test executed and passed, not skipped | BLOCKED |

---

## 9. Configuration reference

No value is hard-coded in scripts or code; all come from `config/application.yml`, a profile file, environment variables or flags. The full key list with defaults is LLD section 10. Script-level variables:

| Variable | Default | Notes |
|---|---|---|
| `SENTINEL_MVN` | unset | Full path to `mvn.cmd` when Maven is not on PATH |
| `SENTINEL_PACK` | `..\sentinel-pack` | Pack folder for drift comparison; tests use the copy in `data/` |
| `SPRING_PROFILES_ACTIVE` | empty | `dual-run` for the isolated run |
| `CONVERTER_COMPARE_JDBC_URL`, `CONVERTER_COMPARE_USER`, `CONVERTER_COMPARE_PASSWORD` | unset | Database for the comparison; fictional local credentials only, never committed |
| `CONVERTER_KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Use the IPv4 address, not `localhost` |
| `CONVERTER_OUTPUT_DIR` | `out` | |

---

## 10. Amendments to apply to the HLD and the source draft

Corrections found while planning. They are recorded here and applied only when the owner agrees (OI-8); the LLD already follows them.

| # | Section | Amendment |
|---|---|---|
| A1 | LLD estimate | The draft's 12 h provisional estimate becomes 19.5 h (LLD risk P1) |
| A2 | HLD 11.3 | "add one second to the CREATE" becomes "subtract one second from the CREATE"; otherwise the CREATE is later than the state it precedes |
| A3 | HLD 11.3 and `SENTINEL_CONTEXT.md` 8 | Add: the dual-run schema's directory must include `directory_users_late.csv`, otherwise 6 events park and AT-5 shows 21 rows, not 27 |
| A4 | Source draft, repository structure | `run-conversion.sh` and `run-dual.sh` become thin wrappers over PowerShell scripts; added `model/`, `publish/`, `cli/`, `config/` packages |
| A5 | Source draft, dependencies and packages | Add `jackson-dataformat-csv` (same version as `jackson-databind`); the draft's `validation/` package (`SchemaLoader`, `EnvelopeValidator`), `EnvelopeBuilder` and `CanonicalJson` are replaced by the `sentinel-contract` library (D-P11), leaving `EnvelopeFactory`, `MessageIdFactory`, `JsonlWriter` and `ContractValidationGate`; the draft's `converter.schema-path` and `converter.kafka.topics.*` keys are removed (the schema and topic names come from the contract) |
| A6 | `SENTINEL_CONTEXT.md` 11 | Log the isTechnical pass-through question (OI-5) and the `.dual` topic creation question |

---

## 11. Evidence log (append-only)

One row per completed task or gate. A task cannot be marked `[x]` without a row naming its id. A `DONE` phase needs a row named `Phase N gate`. Escape a literal pipe inside a cell as `\|`.

| Date | Task or gate | Command run | Result |
|---|---|---|---|
| 2026-12-03 | Pre-plan baseline | `$PSVersionTable`, `[Environment]::OSVersion`, `java -version`, `mvn -v`, `git --version`, `docker version`, `node -v`, `py -3 --version`, `Get-Command python, python3, bash -All`, `Get-NetTCPConnection -State Listen`, `Get-Service` for postgres and docker; PowerShell analysis scripts over `sentinel-pack\legacy` and `sentinel-pack\expected` | Section 2: Java, Maven, Git, Docker, Node and `py` not found; `python` is a Store stub; PostgreSQL service on 5432; pack facts in 2.3; `check_plan.py` and `probe_pack.py` could not run |
| 2026-12-03 | Contract alignment baseline | `java.exe -version` and `mvn.cmd -version` by full path; `Get-Command git, docker, py, node`; `Test-Path` on `C:\Program Files\Git\bin\bash.exe` and on the `.m2` contract jar; saved User Path searched for `apache-maven`; `Get-Service postgresql*`; listing of the converter repo folder; read of the contract repo's `docs`, `pom.xml` and `src\main\java\com\meridian\sentinel\contract` classes | Java 17.0.11 and Maven 3.9.9 present; Git, Docker, `py`, Node absent; Maven `bin` not in the saved User Path; contract jar not in `.m2`, built jar present in the contract repo `target`; PostgreSQL service running; repo folder holds 4 bootstrap files; contract API as used in LLD 6 confirmed by reading the classes (not yet compiled or run by this repo) |
| 2026-12-04 | 0.1 | Java, Maven, Git and Docker probes | Java 17.0.11, Maven 3.9.9, Git 2.56.1.windows.1 and Docker 29.10.1 present; `py` remains absent; no software installed by the converter session |
| 2026-12-04 | 0.2 and V0.1/V0.5 | `git check-attr text eol -- scripts/doctor.ps1 data/legacy/tradefix/TRADEFIX_EVENTS_20261102.csv`; `git log --reverse` | PowerShell script is `text: set`, `eol: crlf`; TradeFix data is `text: unset`; root commit `0b8c8ae` contains `.gitattributes` before any other file; negative Git attribute check is represented by the `text: unset` result required for data |
| 2026-12-04 | 0.3 and V0.3 | `doctor.ps1` with reduced PATH and with a temporary TCP listener on 9092 | Reduced PATH exited 2 and named Java and Maven; occupied 9092 was reported while the script exited 0; normal run exited 0 and reported the missing local contract jar before task 0.6 |
| 2026-12-04 | 0.3 dependency tree | `scripts\mvn.ps1 dependency:tree -Dincludes=...` | Resolved `sentinel-contract:1.0.0`, `json-schema-validator:1.5.1`, and Jackson databind/datatype/jsr310/dataformat-csv `2.17.2` |
| 2026-12-04 | 0.4 and V0.2 | SHA-256 comparison of every selected source and copied data file; one-byte temporary mutation | 26 target files, 0 missing, 0 different (21 legacy, 3 expected, 2 reference); mutated copy produced a mismatch; temporary file removed |
| 2026-12-04 | 0.5 and V0.4 | `scripts\mvn.ps1 -o verify`; temporary intentional assertion; repeat `-o verify` after removal | Clean offline verify exited 0 with 1 test, 0 failures; negative assertion exited 1 with the named failure; final verify again exited 0; JaCoCo line coverage passed at 100% |
| 2026-12-04 | 0.6 and V0.6 | Approved contract install: `<mvn.cmd> -o install`, one online retry; jar SHA-256 comparison; offline `dependency:resolve -Dsentinel-contract.version=9.9.9` | Offline install stopped on uncached `maven-resources-plugin:3.4.0`; approved online retry exited 0. Local and target contract jars both hash to `1AE72C9C49574714D28EDFA4AAC3956E463578783DF53FD023EA6913A1F5723E`; invalid 9.9.9 dependency resolution exited 1 and named `com.meridian.sentinel:sentinel-contract:jar:9.9.9`; no 9.9.9 artifact remained |
| 2026-12-04 | Phase 0 gate | V0.1 to V0.6, final `scripts\mvn.ps1 -o verify`, `git log --reverse -- .gitattributes` | All mandatory checks pass: data hashes match, positive and negative doctor probes pass, clean offline verify passes with 1 test, dependency gates pass, and `.gitattributes` is in the root commit |
| 2026-12-04 | 1.1 and V1.1 | `ConverterPropertiesTest`: default YAML binding and `converter.batch-size=0` startup | Every LLD section 10 key bound; invalid batch size failed startup and named `batchSize` with the minimum-1 constraint |
| 2026-12-04 | 1.2 and V1.4 | `MappingRulesTest`: initial and closing status rules, strict UTC timestamps, configured zone-less timestamp, invalid date and timestamp negatives | Status case normalisation and configuration defaults passed; zone-less `2026-11-02 08:40:38` is rejected by the strict method and accepted only by the configured-zone method; invalid date rejected |
| 2026-12-04 | 1.3 and V1.2 | `LedgerOneParserTest` over the three `data/legacy/ledgerone` files and three negative fixtures | Counts 19, 36 and 54; final-day status counts 21 PENDING, 13 ESCALATED, 20 SIGNED; sample `LO-G1895-20261102` mapped to owner `u21949`, status `ESCALATED`, RATES and EMEA; missing state, report-date mismatch and invalid region rejected with context |
| 2026-12-04 | 1.4 and V1.3 | `WatchTowerParserTest` over the three `data/legacy/watchtower` files, DTD fixture and invalid-model fixtures | Counts 25, 50 and 75; `WT-300102` subjects preserved as `u13724, u96667, u54097`; channel mapped; DTD/external entity fixture and missing subjects rejected |
| 2026-12-04 | 1.5 and V1.5 | `LegacyFileLocatorTest` with all four source folders, a requested-day filter and a temporary missing-day copy | Source files returned in ascending date order for 2026-11-02, 03 and 04; requested missing 2026-11-03 was reported; temporary directory auto-removed |
| 2026-12-04 | Phase 1 gate | `scripts\mvn.ps1 -o verify` | BUILD SUCCESS; 17 tests, 0 failures/errors/skips; JaCoCo 93.96% lines (420/447) and 91.97% instructions (1695/1843); V1.1 to V1.5 pass and temporary fixtures removed |

---

## 12. Deviation log

Record any departure from this plan before acting on it.

| Date | Section or task | Deviation | Reason | Approved by |
|---|---|---|---|---|
| 2026-12-03 | Skill step 7 (lint with `check_plan.py`) | Plan and LLD structure checked by hand against the script's rules | `py` is not installed on this machine | not yet linted; re-run when Python 3 is approved |
| 2026-12-03 | Sections 2.1, 3 (D-P2, D-P11 to D-P13, OI-1, OI-3), Phase 0 (0.1 to 0.6, V0.1 to V0.6), Phase 4, IG-1, A5 | Re-based the plan on the `sentinel-contract` library: no own schema copy, schema loader, validator or canonical writer; contract installed in Phase 0; IG-1 now means owner confirmation; Git checks may be skipped while Git is absent; hours unchanged | User instruction on 2026-12-03 to align the converter LLD and plan with `sentinel-contract`; the machine now has Java 17 and Maven 3.9.9 | User (instruction in chat); the installation in 0.6 still needs its own approval |
| 2026-12-04 | Phase 0, V0.6 | Used `dependency:resolve -Dsentinel-contract.version=9.9.9 -DincludeGroupIds=com.meridian.sentinel` for the negative dependency-resolution check instead of the planned converter build command | `dependency:tree` is non-fatal for a missing optional tree result and `validate` did not resolve compile dependencies; `dependency:resolve` is the direct command and failed as required | Copilot execution correction; no design change |
| 2026-12-04 | Section 2 baseline, Phase 0 task 0.2 | Used the live 2026-12-04 environment instead of the recorded 2026-12-03 baseline: Git and Docker are installed | Live probes supersede the older machine state and allowed the Git root-commit check to run | Live environment evidence |

---

## 13. Definition of done (LLD definition of done) mapped to this plan

| LLD line | Verified by |
|---|---|
| Four sources convert to identical envelopes that the contract parser and record validator accept: 35 messages, 1,121 records, 646 CREATE | V2.1, V2.2, V3.1, V4.1 to V4.6, V7.1 |
| Derived final state matches `expected_final_state_initial.csv` (619) and the other 27 equal the manifest (AT-5 logic, offline) | V3.2, V3.3, V6.1 |
| Comparator exit code 0 on the manifest case and 1 on any difference | V6.1 to V6.3 |
| Publishing verified by end offsets; phase 2 never before phase 1 is consumed | V5.1 to V5.3, IG-2, IG-3 |
| Dual run differs from the Kafka path in exactly the 27 rows; second run only duplicates (AT-5, AT-6) | IG-4, IG-5 |
| Every configuration value read from `application.yml`; no literals in main code | V1.1, V5.4, V7.3 |
| Every class has tests with a negative case; coverage at or above 80% | V7.1, V7.2, per-phase negative checks |
| Runbook lets a new member build, test, convert, publish and compare | V8.1 to V8.3 |

---

## 14. Risks specific to execution

| ID | Risk | Mitigation |
|---|---|---|
| X1 | Git for Windows, Docker and Python are not installed, and there is no approval to install them yet (Java 17 and Maven 3.9.9 are present) | OI-1; Phase 0 records Git checks as skipped; Docker-dependent gates stay `BLOCKED` |
| X2 | Library behaviour assumed from documentation: the contract's `format` assertion, and whether Spring Boot manages Jackson 2.17.2, the version the contract was built with | V4.4 negative tests and the `dependency:tree` record in task 0.3 decide; adjust configuration, not the tests |
| X3 | The barrier depends on the feed service's consumer group ids and commit-after-database behaviour | Group ids are configuration; IG-3 proves it; the barrier times out loudly with code 3 |
| X4 | The 19.5 h estimate exceeds the draft's 12 h | OI-2; if the budget is fixed, cut Phase 7 (integration test) and the `.sh` wrappers first |
| X5 | Local PostgreSQL on 5432 belongs to someone else | Not used without approval; tests use H2; the dual-run JDBC target is OI-7 |
| X6 | The LLD and the plan have not been independently reviewed | Run the review prompt in the skill's `references/review-prompts.md` section 2 with a different model family before Phase 0 if the owner wants a review gate |
| X7 | Windows path and encoding traps: UTF-16 data corrupted by text conversion, `localhost` resolving to IPv6 | `data/** -text`, SHA-256 check in V0.2, IPv4 bootstrap address by default |
| X8 | `isTechnical` and directory questions (OI-4, OI-5) change expected reason codes or the 27-row result | Defaults documented; IG-4 is the proof point |
| X9 | `install` of the contract needs plugin artifacts that are not in `C:\Users\Aditi\.m2` (the contract's own plan hit a missing JaCoCo plugin dependency offline) or its tests fail on this machine | Task 0.6 retries once online, records the downloaded artifacts and any test failure; do not copy the jar into `.m2` by hand |
| X10 | Contract serializer output (number scale, timestamp format, key order) differs from the legacy text or changes between artifact versions, which would break V4.6 and every message id | V4.6 checks it on real records; pin `sentinel-contract.version`; a version bump is a deviation (LLD risk P14) |
| X11 | The contract's mapping of non-enum failures (`SCHEMA_ENUM` fallback, contract OI-1) hides the real cause in a gate failure | The gate also prints the contract's path and keyword for the first violation; IG-1 asks the owner to confirm the defaults |
