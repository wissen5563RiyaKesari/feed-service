# Implementation Plan: `sentinel-platform`

Executable, phase-by-phase plan for building the `sentinel-platform` component (C1 local platform and C14 test harness). Every task has a verification step and every phase has an exit gate, so progress can be checked and resumed at any point in a session.

| Item | Value |
|---|---|
| Component | `sentinel-platform` (repo root `D:\Projects\sentinel\sentinel-platform`) |
| Design inputs | [LLD_sentinel-platform.md](./LLD_sentinel-platform.md), [Project_Sentinel_HLD.md](../../docs/Project_Sentinel_HLD.md), [SENTINEL_CONTEXT.md](../../docs/SENTINEL_CONTEXT.md), BRD extract [brd_extracted.md](../../docs/brd_extracted.md) |
| Mock data pack (source) | `D:\Projects\sentinel-mock-data-pack\sentinel-pack` |
| Plan status | Phases 0 through 5 complete; Phase 6 in progress |
| Effort | 38 h (LLD tasks 1 to 8) plus 3 h not in the LLD (repo bootstrap, runbook) = 41 h |
| Precedence on conflict | BRD, then pack files, then HLD, then LLD, then this plan's decisions (section 3) |

---

## 0. How to use and track this plan

1. **Resume procedure** (do this at the start of every session):
   1. Read section 6 (phase tracker) and find the first phase that is not `DONE`.
   2. Run `scripts/doctor.sh` (from Phase 0 onward) and fix anything it flags.
   3. Open that phase, find the first unchecked task, work it, run its verification step.
2. **Status markers** on tasks: `[ ]` not started, `[~]` in progress, `[x]` done and verified, `[!]` blocked (say why in the line). Phases in the tracker use `TODO`, `DOING`, `DONE`, `BLOCKED`.
3. **Done means verified.** A task is marked `[x]` only after its verification step passes, and an entry is appended to the evidence log (section 11) with the command, the result and the date. No evidence entry means the task is not done.
4. **Phase gate.** A phase becomes `DONE` only when every task is `[x]` and the phase's exit gate passes. Update the tracker (section 6) in the same edit.
5. **Deviations.** If something has to differ from this plan, record it in the deviation log (section 12) first, then proceed. Never silently change a decision from section 3.
6. **Session todos** (SQL `todos` table) mirror the phases for in-session tracking, but this file is the source of truth because the SQL database does not survive across sessions.
7. **Running scripts from this machine.** All scripts are bash. In this PowerShell environment, run them through Git Bash, never through plain `bash` (which is the WSL launcher):

   ```powershell
   & 'C:\Program Files\Git\bin\bash.exe' -c 'cd /d/Projects/sentinel/sentinel-platform && ./scripts/doctor.sh'
   ```

   Commands in this plan are written as bash, run from the repo root, unless stated otherwise.

---

## 1. Scope

**In scope** (LLD section 1): Docker Compose stack (self-contained Kafka, Kafka UI, Oracle or PostgreSQL, Mailpit), topic creation, helper scripts, test-data handling, the outcome export contract, the scorer suite, the acceptance runbook, Testcontainers conventions and support module, Playwright setup, resilience and volume tooling, CI pipeline.

**Out of scope**: any business logic (validator, workflow, Hospital), the database schema (owned by `sentinel-store`), console code, converter code, cloud or production deployment, security hardening.

**Self-sufficiency rule (user requirement).** The platform runs its own Kafka server. It must not use, depend on, stop or modify anything from other projects on this machine (see section 2.2). Every container, network and volume it creates is prefixed `sentinel`.

**Because the other repos do not exist yet**, each phase is verifiable on its own using the pack's `expected/` files as golden data, stand-in processes, and throw-away containers. Checks that need the real services are listed as integration gates (section 8) and are marked `BLOCKED` until those repos exist.

---

## 2. Verified environment baseline (checked 2026-11-30)

### 2.1 Toolchain

| Item | Found | Implication |
|---|---|---|
| OS | Windows, PowerShell | Scripts run via Git Bash (`C:\Program Files\Git\bin\bash.exe`) |
| `bash` on PATH | `C:\Windows\system32\bash.exe`, the **WSL launcher** (Ubuntu distro) | Never call bare `bash`; always use the Git Bash path |
| Git Bash | present (MSYS2, has `curl`; no `jq`, no `nc`) | Scripts must not use `jq` or `nc`; use Python helpers |
| Docker | 29.1.3, Compose v2.40.3, Docker Desktop, 7.7 GB memory, 12 CPUs, x86_64 | LLD asks 6 GB minimum, 8 GB comfortable: **below comfortable**, so avoid running two Oracle instances at once |
| Java / Maven | 17.0.12 / 3.9.9 | Matches the stack |
| Node / npm | 20.20.2 / 10.8.2 | Enough for Playwright and Angular 19 |
| Python | `python` and `python3` are Microsoft Store stubs (not installed); `py` launcher gives **3.15.2** | Scripts must resolve Python via `py -3` and reject the stubs |
| Python packages | `kafka-python-ng 2.2.3`, `oracledb 26.2.0`, `psycopg 3.3.9` (binary), `pytest 9.2.0`, `requests 2.34.2` installed cleanly on 3.15.2 in a test venv | Use these as the starting pins |
| Git | 2.56.1; **no git repository exists** at `D:\Projects\sentinel` or the pack | Phase 0 initialises one |
| `jq`, `nc`, `shellcheck`, `psutil` | not installed | `shellcheck` and `psutil` come from pip inside the venv |

### 2.2 Other projects on this machine (must be left alone)

| Item | Detail | Handling |
|---|---|---|
| `kafka-runner-kafka-1` (`confluentinc/cp-kafka:8.2.2`) | currently stopped; publishes container port 29092 on host **29093**, so it does not use 9092 | Ignore. Different image, project and network |
| `kafka-runner-schema-registry-1` | stopped; host 8081 | Ignore; the platform never uses 8081 |
| Other `smartingest/*`, `apollo-demo-*`, `banklite/*`, `oracledb` (`gvenzl/oracle-free:latest`) containers | two running (`position-metrics-dashboard` on 8086, `kafka-trace-service` on 8088), the rest stopped; host ports published by any of them: 3000, 3001, 8080, 8081, 8083, 8084, 8086, 8088, 8089, 18082, 29093 | Platform ports must avoid these (section 3, D-P5) |
| `compassionate_driscoll` (stopped, 20 months old) | publishes host 8085, the Kafka UI port | Would conflict only if someone starts it; preflight reports it |
| Local Windows PostgreSQL (pid 7380) | listens on **5432** | The PostgreSQL fallback uses host port **5433** |

Free on 2026-11-30: 9092, 9093, 29092, 8085, 1521, 8025, 1025, 4200, 8090 to 8093.

### 2.3 Container images (manifests exist for all)

`apache/kafka:3.7.0`, `provectuslabs/kafka-ui:v0.7.2`, `gvenzl/oracle-free:23.5-slim`, `gvenzl/oracle-free:23.5-slim-faststart`, `postgres:16`, `axllent/mailpit:v1.20`. Already local: `gvenzl/oracle-free:23.5-slim`, `apache/kafka:3.7.0`. `kafka-ui` and `mailpit` will be pulled in Phase 1.

### 2.4 Pack facts checked against the data (2026-11-30)

| Fact | Value |
|---|---|
| Rows | outcomes 1,205; Hospital cases 37; initial state 619; state after Hospital 645; dual-run differences 27 |
| Outcome rows with recordIndex `*` | 5: four envelope failures plus one `DUPLICATE_DELIVERY_IGNORED` (`TRADEFIX-20261102-000003`) |
| Whole-message Hospital cases | 4 (`LEDGERONE-20261104-900003`, `WATCHTOWER-20261104-900002`, `UNPARSEABLE`, `LIMITGUARD-20261104-900001`) |
| Dual-run differences | all 27 have `kafkaStatus = (missing)` and a real `legacyStatus`; they are the 26 REPLAYED events plus `TF-45991804` |
| After-Hospital events minus initial events | exactly the 26 REPLAYED event keys |
| Line endings | `expected/*.csv` use **CRLF**; `kafka/*.jsonl` use LF; TradeFix legacy CSV is UTF-16 LE with BOM |
| Pack changes made 2026-11-30 | `docker-compose.yml` (host 9092, internal 29092, healthchecks), `README.md`, `tools/publish.py` (default bootstrap `127.0.0.1:9092`). Verified: topics created and 18 alert messages delivered |

Known traps found while verifying the pack (all handled in the plan):
- `publish.py` prints "published N" even when nothing was delivered. Delivery must be checked by comparing topic end offsets.
- On Windows `localhost` resolves to IPv6 first and kafka-python does not fall back, so Python tools must use `127.0.0.1`.
- `check_outcomes.py` always exits 0 and prints a non-ASCII `·`.

---

## 3. Decisions locked for this plan

| ID | Decision | Why |
|---|---|---|
| D-P1 | Kafka host port is **9092** (listener `HOST`, advertised `127.0.0.1:9092`); containers use `kafka:29092` (listener `INTERNAL`) | User instruction; aligned with HLD |
| D-P2 | The platform stack includes its own Kafka and is isolated: compose project name `sentinel`, containers `sentinel-*`, own network, own named volumes | User requirement; no coupling to other projects |
| D-P3 | `down.sh` keeps data, so Kafka, Oracle and PostgreSQL data live in **named volumes**; `reset.sh` runs `down -v` | The pack's compose had no volumes, so `compose down` would have lost data, contradicting the LLD |
| D-P4 | PostgreSQL fallback is selected by an override file that sets `profiles: ["disabled"]` on the `oracle` service (an override cannot remove a service). Verified in task 1.2 | LLD section 4.6 wants an override file |
| D-P5 | Default host ports: Kafka 9092, Kafka UI 8085, Oracle 1521, PostgreSQL **5433**, Mailpit UI 8025, SMTP 1025, console 4200, Hospital API 8090, feed service 8091 (instance 2: 8092) | Avoid the ports other projects use (2.2); all configurable in `docker/.env` |
| D-P6 | Bash scripts run in Git Bash on Windows and plain bash on Linux CI. Every script starts with `scripts/lib/common.sh`, which sets `MSYS_NO_PATHCONV=1` (stops Git Bash rewriting `/opt/kafka/...` paths) | Avoids a silent Windows-only failure |
| D-P7 | Anything beyond starting processes is Python, run from a venv at `scorer/.venv`. Scripts find Python with `scripts/lib/common.sh` (`py -3`, then `python3`, then `python`, rejecting the Store stubs by actually running them) | LLD section 5; the stubs exist on this machine |
| D-P8 | Delivery of published messages is verified by end offsets, never by `publish.py` output | Trap in 2.4 |
| D-P9 | Check scripts exit `0` pass, `1` check failed, `2` input or usage error (cannot evaluate) | Lets CI and the report tell "failed" from "could not run" |
| D-P10 | `reset-fast.sh` empties the database by **purging objects** inside the existing users instead of dropping and recreating users, so grants cannot drift. Result matches the LLD ("returns the system to empty") | Simpler and safer |
| D-P11 | All platform scripts operate only on resources named `sentinel*`. Never `docker system prune`, never name-based process kills, never `rm -rf` outside a path guard that proves the target is inside `out/` | Protects other projects and the repo |
| D-P12 | Image tags live only in `docker/.env`. `tests/support` reads a generated copy, and `scripts/sync-images.sh --check` fails CI on drift | LLD 9.2 "same images as local" |
| D-P13 | Testcontainers is pinned explicitly to a 1.20.x BOM (Spring Boot 3.3's managed 1.19.x lacks `org.testcontainers.kafka.KafkaContainer`). Exact artifact and class names are confirmed in task 6.4 | Avoids a version mismatch |
| D-P14 | The Hospital REST calls in `work_hospital.py` live behind one adapter class, because the endpoints are still assumptions (LLD 10.1) | One place to change on day 2 |

### Open items (defaults are used until the owner decides)

| ID | Question | Default used in this plan | Affects |
|---|---|---|---|
| OI-1 | Init a git repo in `sentinel-platform` with no remote | Yes, local repo only | Phase 0 |
| OI-2 | CI system | GitHub Actions (`.github/workflows/ci.yml`); first real run needs a remote | Phase 7 |
| OI-3 | Does the `.dual` topic suffix also apply to retry and DLQ topics (LLD says only the three feed topics) | Suffix applies to all five, so the dual path cannot touch Kafka-path topics; owners confirm | Phase 1, 8 |
| OI-4 | Which uid is in the TRIAGE group for `X-User` | Environment variable `TRIAGE_USER`, no default | Phase 4, 5 |
| OI-5 | Maven `groupId` for `sentinel-test-support` | `com.meridian.sentinel` | Phase 6 |
| OI-6 | AT-6 versus check order (HLD 12.1, LLD 8.4, P3) | Out of scope for the platform; the check only asserts the rule | Gate IG-6 |
| OI-7 | "Fifth failure" meaning (five attempts or five retries) | `RETRY_FAILURE_THRESHOLD=5` in `.env` | Phase 8 |
| OI-8 | How the directory is loaded after a reset (LLD risk P12) | `POST_RESET_CMD` hook in `reset-fast.sh` | Phase 2, gate IG-2 |

---

## 4. Target repository layout

Final state after Phase 10 (LLD section 3, with additions marked **+**):

```
sentinel-platform/
├── .gitattributes  .gitignore  .editorconfig  README.md  AGENTS.md(+)
├── docker/
│   ├── docker-compose.yml            # name: sentinel; kafka, kafka-init, kafka-ui, oracle, mailpit
│   ├── docker-compose.postgres.yml   # disables oracle, adds postgres
│   ├── .env                          # images, ports, passwords (local only)
│   └── init/
│       ├── topics.sh                 # idempotent; optional suffix argument
│       ├── create-dual-user.sql      # Oracle, first start only
│       ├── purge-schema.sql(+)       # Oracle, used by reset-fast
│       └── postgres/01-create-roles-and-schemas.sql(+)
├── scripts/
│   ├── lib/ common.sh(+)  portcheck.py(+)  kafka_tools.py(+)  service_runner.py(+)  machine_info.py(+)
│   ├── doctor.sh(+)  setup-python.sh(+)  sync-images.sh(+)
│   ├── up.sh  down.sh  reset.sh  reset-fast.sh  wait-for-stack.sh
│   ├── publish-all.sh  publish-volume.sh  lag.sh  mail-clear.sh
│   ├── run-services.sh  dual-run.sh  ordering-test.sh(+)  chaos-db.sh(+)
├── data/                             # copy of the pack, minus its docker-compose.yml
├── scorer/
│   ├── lib/(+)  export_db.py  check_outcomes.py  check_state.py  check_hospital.py
│   ├── check_dual_run.py  check_idempotency.py  check_volume.py  check_queries.py
│   ├── work_hospital.py  run_acceptance.sh  requirements.txt  tests/(+)
├── fixtures/  extract_fixture.py  scenarios/  tests/(+)
├── tests/                            # Maven aggregator
│   ├── pom.xml
│   ├── support/                      # sentinel-test-support
│   └── system/(+)                    # stack smoke, resilience (AT-8)
├── e2e/                              # Playwright (TypeScript)
├── ci/                               # run-stage.sh(+), sonar-project.properties, workflow reference
├── .github/workflows/ci.yml(+)
├── out/                              # generated, git-ignored
└── docs/  LLD_sentinel-platform.md  IMPLEMENTATION_PLAN_sentinel-platform.md  runbook.md
```

---

## 5. Cross-cutting rules (apply in every phase)

1. **Line endings.** `*.sh`, `*.sql`, `*.yml`, `*.env` are LF (`.gitattributes`). A CRLF shell script fails inside Linux containers and CI.
2. **Executable bit.** After creating a script run `git update-index --chmod=+x <file>`.
3. **Shell options.** Every script: `#!/usr/bin/env bash`, `set -euo pipefail`, source `scripts/lib/common.sh`. Quote all variables.
4. **Preflight before side effects.** `up.sh` checks ports before starting anything.
5. **Pack bytes are sacred.** Files in `data/` are never reformatted by git or editors (`.gitattributes`: `data/** -text`; TradeFix CSVs binary).
6. **No secrets in git.** `docker/.env` holds only local dummy credentials from the pack (`sentinel/sentinel`, `sentinel_admin`). Sonar and CI tokens are CI secrets, never files.
7. **Cleanup.** Throw-away containers and venvs created during verification are removed in the same task. Compose project `sentinelchk` (used for the earlier port test) no longer exists.
8. **Tests ship with code.** Every script or checker gets at least one automated test using a tiny input (LLD section 17).
9. **Docker memory.** Never run the compose Oracle and a Testcontainers Oracle at the same time on this machine. Stop the stack (`scripts/down.sh`) before Testcontainers Oracle runs.

---

## 6. Phase tracker

Update this table whenever a phase changes state. Hours are the plan estimate; LLD task numbers refer to LLD section 15.

| Phase | Name | LLD task | Hours | Depends on | Status | Gate evidence |
|---|---|---|---|---|---|---|
| 0 | Repo bootstrap and conventions | not in LLD | 1.5 | none | DONE | V0.1-V0.6; see section 11 |
| 1 | Local stack (Kafka, Kafka UI, DB, Mailpit) | 1 | 4 | 0 | DONE | V1.1-V1.12; see section 11 |
| 2 | Publisher, reset and scorer wiring | 2 | 3 | 1 | DONE | V2.1-V2.7; see section 11 |
| 3 | Scorer checks and acceptance runner | 4 (part) | 7 | 2 | DONE | V3.1-V3.8; V3.7 adjusted with user approval; see section 11 |
| 4 | Hospital driver (`work_hospital.py`) | 4 (part) | 2 | 3 | DONE | V4.1-V4.4; mock only; see section 11 |
| 5 | Playwright skeleton | 4 and 5 (part) | 2 | 1, 2 | DONE | V5.1-V5.5; console integration blocked at IG-5 |
| 6 | Fixtures and `sentinel-test-support` | 3 | 7 | 1, 2 | DOING | Implementation started |
| 7 | CI pipeline | 6 | 5 | 3, 5, 6, 8, 9 | TODO | |
| 8 | Services runner, resilience and ordering harness, dual-run wrapper | 7 | 4 | 1, 2, 6 | TODO | |
| 9 | Volume tooling | 8 | 4 | 2, 3 | TODO | |
| 10 | Runbook, definition of done, hand-over | not in LLD | 1.5 | 1 to 9 | TODO | |

Hours check: LLD tasks 4 + 3 + (7 + 2 + 2 = 11) + 7 + 5 + 4 + 4 = **38**; plus phases 0 and 10 (3 h) = **41**.

**Execution order:** 0, 1, 2, 3, 4, 5, 6, 8, 9, 7, 10. Phase numbers follow the LLD task groups; Phase 7 (CI) runs late because its workflow and its path-existence test reference scripts created in Phases 8 and 9. Critical path: 0, 1, 2, 3, 6, 8, 9, 7, 10. Phases 4, 5 can run in parallel with 6 if more than one person works on it.

**Current position:** Phase 6, fixtures and Maven support implementation in progress.

---

## 7. Phases

### Phase 0: Repo bootstrap and conventions (1.5 h)

**Goal:** a git repo with the conventions that prevent the Windows traps, the pack copied in unchanged, and a `doctor` script that proves the toolchain.

**Tasks**
- [x] **0.1** Initialise git in `D:\Projects\sentinel\sentinel-platform` (`git init -b main`). Existing `docs/` is kept. No remote (OI-1).
- [x] **0.2** Create `.gitattributes`: `* text=auto`; `*.sh text eol=lf`; `*.sql text eol=lf`; `*.yml text eol=lf`; `docker/.env text eol=lf`; `data/** -text`; `data/legacy/tradefix/* binary`.
- [x] **0.3** Create `.editorconfig` and `.gitignore` (`out/`, `scorer/.venv/`, `e2e/node_modules/`, `e2e/test-results/`, `e2e/playwright-report/`, `**/target/`, `**/__pycache__/`, `.pytest_cache/`, `.coverage`, `data/kafka/volume.*.jsonl`, `docker/.env.local`).
- [x] **0.4** Copy the pack into `data/`: folders `contract/ reference/ legacy/ kafka/ expected/ tools/` and `README.md`, **excluding** the pack's `docker-compose.yml` (superseded by `docker/`). Add `data/.gitignore` for the generated volume file and `data/PACK_SOURCE.md` (source path, copy date, and the three changes listed in 2.4).
- [x] **0.5** Write `scripts/lib/common.sh` (strict mode, `MSYS_NO_PATHCONV=1`, repo-root resolution, loading `docker/.env`, `compose()` wrapper, `find_python`, log helpers, `require_cmd`) and `scripts/lib/portcheck.py` (connect test on `127.0.0.1`, exit 0 when something listens).
- [x] **0.6** Write `scripts/doctor.sh`: checks Docker daemon, Compose v2, Java 17, Maven, Node 20+, a real Python 3.10+, git, curl; Docker memory (fail under 6 GiB, warn under 8 GiB); every configured host port is free **or** held by a running `sentinel-*` Compose container; lists any non-`sentinel` container, **running or stopped**, that publishes one of our ports (warning only).
- [x] **0.7** Add `README.md` skeleton, `AGENTS.md` (pointer to this plan and the context file), empty `docs/runbook.md` heading.
- [x] **0.8** Mark scripts executable and make the first commit (with the Co-authored-by trailer).

**Verification**
- **V0.1** `git rev-parse --show-toplevel` prints the repo root.
- **V0.2** `git check-attr text eol -- scripts/up.sh data/expected/expected_outcomes.csv` shows `eol: lf` for the script and `text: unset` for the pack file. `git ls-files --eol data/legacy/tradefix` shows `-text` for every file.
- **V0.3** For every file in the pack except its compose file, SHA-256 in `data/` equals the source. Expected: **39 files compared, 0 differences** (pack has 40 files).
- **V0.4** From Git Bash: `./scripts/doctor.sh` exits 0 on this machine. Expected output is warnings only: Docker memory 7.7 GB is under 8 GB, and the **stopped** old container `compassionate_driscoll` publishes 8085 (the Kafka UI port). Any other warning must be explained in the evidence log.
- **V0.5** Negative test: start a listener on a port from `.env` (for example `py -m http.server 8025 --bind 127.0.0.1`), run `./scripts/doctor.sh`: it exits non-zero and names port 8025. Stop the listener.
- **V0.6** `git ls-files -s scripts` lists mode `100755` for every `.sh`.

**Exit gate:** V0.1 to V0.6 pass; first commit exists; tracker updated.

---

### Phase 1: Local stack (4 h)

**Goal:** `scripts/up.sh` brings up a **self-contained** stack (own Kafka server included), `down.sh` keeps data, `reset.sh` wipes it, and a PostgreSQL variant works.

**Tasks**
- [x] **1.1** Write `docker/.env` with every variable in section 9 (images, ports, credentials, topic settings, timeouts).
- [x] **1.2** Write `docker/docker-compose.yml` (`name: sentinel`):
  - `kafka` (`sentinel-kafka`): the listener block verified on 2026-11-30 (`HOST://:9092`, `INTERNAL://:29092`, `CONTROLLER://:9093`, advertised `HOST://127.0.0.1:9092`), published as `127.0.0.1:${KAFKA_HOST_PORT}`, healthcheck via `kafka-broker-api-versions.sh`, named volume `sentinel-kafka-data` with an explicit `KAFKA_LOG_DIRS`.
  - `kafka-init` (`sentinel-kafka-init`): runs `/init/topics.sh` against `kafka:29092`, `depends_on` Kafka `service_healthy`, exits 0 when all five topics exist.
  - `kafka-ui` (`sentinel-kafka-ui`): `kafka:29092`, `depends_on` Kafka healthy, host 8085.
  - `oracle` (`sentinel-oracle`): `gvenzl/oracle-free:23.5-slim`, image `healthcheck.sh`, named volume `sentinel-oracle-data`, init script mount.
  - `mailpit` (`sentinel-mailpit`): 8025 and 1025.
  - Config validates with `docker compose config -q`.
- [x] **1.3** Write `docker/docker-compose.postgres.yml`: `oracle` gets `profiles: ["disabled"]`; adds `postgres` (`sentinel-postgres`, `postgres:16`, host `${POSTGRES_HOST_PORT}` = 5433, named volume, init script).
- [x] **1.4** Write `docker/init/topics.sh` (POSIX sh, idempotent): creates `sentinel.feed.sign`, `.alert`, `.breach`, `.retry`, `.dlq` with `TOPIC_PARTITIONS=3`, replication 1, `--if-not-exists`; optional suffix argument (`.dual`) applies to all five (OI-3); `BOOTSTRAP` overridable; fails if any topic is missing afterwards. The script is also mounted into the `kafka` service so `dual-run.sh` can run it later.
- [x] **1.5** Initialize Oracle and PostgreSQL users and schemas using the image-compatible shell scripts described in the deviation log; verify both users can create tables and views.
- [x] **1.6** Write `scripts/up.sh` (`--postgres`, `--timeout`): doctor-style port preflight, `compose up -d`, then `wait-for-stack.sh`. Exit 0 ready, 1 timeout or conflict.
- [x] **1.7** Write `scripts/wait-for-stack.sh`: succeeds only when all hold: broker answers; five topics exist with 3 partitions each; `sentinel-kafka-init` exited with code 0; the DB accepts a login as `sentinel` (sqlplus or psql inside the DB container); Mailpit answers HTTP 200 (endpoint confirmed in V1.9); Kafka UI answers HTTP 200. Prints one line per check; readiness is bounded by `STACK_WAIT_TIMEOUT_SEC`.
- [x] **1.8** Write `scripts/down.sh` (`compose down`, keeps volumes) and `scripts/reset.sh` (`compose down -v` then `up.sh`). Both act only on project `sentinel`; reset requires explicit `--confirm`.
- [x] **1.9** Record the real privileges of the image's `sentinel` Oracle user in the evidence log (needed to confirm the `create view` assumption and align `sentinel_dual`).

**Verification** (run in this order; stop the stack between engine switches)
- **V1.1** `docker compose -f docker/docker-compose.yml config -q` exits 0. `config --services` lists `kafka kafka-init kafka-ui oracle mailpit` and **no** postgres. With the override file added, the list has `postgres` and **no** `oracle` (proves D-P4; if not, record a deviation and use profiles `oracle`/`postgres` with `COMPOSE_PROFILES` instead).
- **V1.2** `docker compose -f docker/docker-compose.yml pull kafka-ui mailpit` succeeds (images are fetched once).
- **V1.3** `./scripts/up.sh` exits 0; the `wait-for-stack` output shows every check OK; `docker ps --filter name=sentinel-` shows kafka, kafka-ui, oracle, mailpit running and kafka-init exited 0; `docker network ls` shows `sentinel_default`. `docker ps -a` shows the other projects' containers unchanged (same names and states as in 2.2).
- **V1.4** From the host, using the user-level Python that already has `kafka-python-ng` (`py -m pip install kafka-python-ng` if missing): create topic `sentinel.scratch` with `docker exec sentinel-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sentinel.scratch`; run an inline script that produces one message to `127.0.0.1:9092` and waits on `future.get(timeout=10)`; confirm `kafka-get-offsets.sh` shows end offset 1; delete the topic. This proves the host path end to end with `127.0.0.1` and no reliance on `localhost`.
- **V1.5** Kafka persistence: before `down`, create topic `sentinel.persist` and produce one message to it (as in V1.4). `./scripts/down.sh` then `./scripts/up.sh`: the five platform topics and `sentinel.persist` still exist and the end offset of `sentinel.persist` is still 1. Delete `sentinel.persist` afterwards. If the broker fails with a permissions error on the volume, fix the volume ownership and note it as a deviation.
- **V1.6** Oracle: using `docker exec -i sentinel-oracle sqlplus -s sentinel/sentinel@//localhost:1521/FREEPDB1` run `create table t_chk(x number); create view v_chk as select * from t_chk; drop view v_chk; drop table t_chk;`. Repeat as `sentinel_dual`. Both succeed (proves privileges). From the host, `oracledb` thin mode connects to `127.0.0.1:1521/FREEPDB1` as `sentinel` and `sentinel_dual`. If `sqlplus` is missing from the slim image, use `oracledb` from the user-level Python for the checks and for `wait-for-stack.sh`, and record a deviation. Note: `create-dual-user.sql` runs only on the **first start with an empty volume**; if the volume already exists, run it once by hand.
- **V1.7** DB persistence: create table `persist_chk` as `sentinel`; `down.sh` + `up.sh`; the table still exists. `reset.sh` exits 0, the table is gone, topics exist again.
- **V1.8** Kafka UI: `curl -fsS http://127.0.0.1:8085/api/clusters` returns a cluster named `sentinel`.
- **V1.9** Mailpit: find the working readiness path (`/livez` or `/readyz` or `/api/v1/info`) and record it. Send one mail to `127.0.0.1:1025` with `smtplib`; `GET /api/v1/messages` shows 1; `DELETE /api/v1/messages` then shows 0.
- **V1.10** PostgreSQL variant: `down.sh`, `./scripts/up.sh --postgres`: no `sentinel-oracle` container; `psycopg` connects to `127.0.0.1:5433` as `sentinel` and `sentinel_dual`; a table created as each lands in schema `sentinel` and `sentinel_dual` respectively. Then `reset.sh` back to Oracle.
- **V1.11** Port-conflict preflight: occupy 8025 with a temporary listener; `./scripts/up.sh` exits non-zero **before** starting any container and names 8025. Stop the listener.
- **V1.12** Timing: a cold `reset.sh` reaches ready in under 300 s (target from the LLD definition of done). Record the actual time.

**Exit gate:** V1.1 to V1.12 pass; `docker ps -a` shows no leftover scratch containers or `sentinelchk` project.

---

### Phase 2: Publisher, reset and scorer wiring (3 h)

**Goal:** publish the pack feed with proven delivery, wait for lag, reset quickly, and have the AT-1 scorer wrapper return a trustworthy exit code.

**Tasks**
- [x] **2.1** Create pinned `scorer/requirements.txt` and `scripts/setup-python.sh`; verify project-local environment.
- [x] **2.2** Implement host offset checks and confirmed-producer helper in `scripts/lib/kafka_tools.py`, plus ordered `scripts/publish-all.sh`; topic delete/recreate helpers live with fast reset.
- [x] **2.3** Implement `scripts/lag.sh`: group selection, zero-lag deadline and explicit empty-group handling.
- [x] **2.4** Implement `scripts/mail-clear.sh` with explicit `--confirm`.
- [x] **2.5** Implement guarded fast reset and Oracle purge with approved destructive verification; `--dual`, running PID guards, archive path checks, and optional hook.
- [x] **2.6** Implement outcome scorer wrapper with independent diff and pack count cross-check.
- [x] **2.7** Add pytest coverage for publisher, lag, fast-reset safety and scorer.

**Verification**
- **V2.1** `./scripts/setup-python.sh` creates the venv and `scorer/.venv` can import every pinned package on Python 3.15.2.
- **V2.2** After `reset.sh`: `./scripts/publish-all.sh` exits 0 and reports end-offset deltas of **29, 18 and 13** (60 messages; the pack's per-topic line counts). A second `publish-all.sh` reports the same deltas again (end offsets 58, 36, 26).
- **V2.3** Negative tests: run `publish-all.sh` with `KAFKA_HOST_PORT` pointed at a port with no broker: it exits non-zero. In pytest, replace the publisher subprocess with a fake that exits 0 and prints "published N" while no offsets move: the wrapper exits non-zero and says delivery was not confirmed (the exact failure mode seen on 2026-11-30).
- **V2.4** `lag.sh`: create a scratch topic, produce 5 messages, `kafka-console-consumer --group chk --max-messages 2`: `lag.sh --group chk` reports lag 3; consume the rest: `lag.sh --group chk --wait-zero --timeout 30` exits 0. `lag.sh --wait-zero` with no groups exits non-zero.
- **V2.5** `reset-fast.sh` after V2.2 and after creating a marker table in the `sentinel` schema and a file under `ARCHIVE_ROOT`: finishes in **under 60 s**; the five topics exist with end offsets 0; the marker table and the archive file are gone; Mailpit is empty; `docker inspect --format '{{.State.StartedAt}}'` for kafka, oracle, mailpit is **unchanged** from before the reset (containers were not restarted). With `ARCHIVE_ROOT` temporarily set outside `out/`, the script refuses to run.
- **V2.6** `scorer/check_outcomes.py` golden tests (pytest, then by hand once):
  - expected file as input: exit 0, `1205/1205 match`;
  - one `outcome` changed: exit 1, mismatch printed;
  - one row removed: exit 1; one extra row: exit 1;
  - reason code changed on an accepted row (`PROTECTED_FIELD_IGNORED:isTechnical` removed): exit 1.
- **V2.7** `scorer/.venv/Scripts/python -m pytest scorer/tests -q` passes (Windows path; `bin/python` on Linux).

**Exit gate:** V2.1 to V2.7 pass; `reset-fast.sh` leaves the stack empty and running; stack stopped with `down.sh` only if the next phase needs the memory.

---

### Phase 3: Scorer checks and acceptance runner (7 h)

**Goal:** every acceptance check except the Hospital driver and the Playwright suite exists, is tested with golden data from the pack, and reports through one runner.

**Contract used by all checks** (LLD sections 7 and 8): they read CSV files from `out/`, so they can be tested without a database. Only `export_db.py` touches the database. Dates are compared as parsed UTC instants (so `2026-11-02T08:40:38Z` equals `2026-11-02T08:40:38.000Z`); `closed` accepts `True`/`False` case-insensitively; CSVs are opened with `newline=""` because the pack files are CRLF. Exit codes follow D-P9. Each check prints at most 25 differences and writes `out/diff_<check>.csv` and `out/result_<AT>.json`.

**Tasks**
- [x] **3.1** `scorer/lib/` shared module: CSV loading, normalisation (above), diff writer, result model.
- [x] **3.2** `scorer/export_db.py`: reads views `V_OUTCOME_EXPORT`, `V_STATE_EXPORT`, `V_HOSPITAL_EXPORT` (columns per LLD section 7) from Oracle (`oracledb` thin) or PostgreSQL (`psycopg`), options `--schema sentinel|sentinel_dual`, `--db oracle|postgres` (default from `.env`); writes `out/outcomes.csv` (5 columns, header row), `out/state.csv`, `out/hospital.csv`; `--snapshot <file>` writes row counts (`FACT_FEED_RECORD`, `CONTROL_EVENT` and the sum of `versions`, `HOSPITAL_CASE`, `HOSPITAL_CASE_EVENT`, `OUTCOME_LOG`) and the highest `createdTs`.
- [x] **3.3** `scorer/check_state.py --stage initial|after` (AT-2, AT-4): compares `eventKey, workflowCode, status, closed, versions, lastModified`; expects 619 rows (initial) or 645 (after).
- [x] **3.4** `scorer/check_hospital.py --stage opened|worked` (AT-3, AT-4): `opened` compares `failureClass` and `reasonCode` on (`messageId`, `recordIndex`), expects exactly 37 cases, no extras; `worked` also compares `caseState` and `replayOutcome` to `expectedCaseState` and `expectedReplayOutcome` (blank for discards), expecting 26 REPLAYED and 11 DISCARDED.
- [x] **3.5** `scorer/check_dual_run.py` (AT-5): compares the dual state to the Kafka state on `status`, `closed`, `lastModified` (not `versions`); builds difference rows (`eventKey`, `legacyStatus`, `kafkaStatus`, with `(missing)` for an absent side) and requires them to equal the 27 rows of `expected_dual_run_differences.csv`.
- [x] **3.6** Idempotency checks support saved files and live `--snapshot`/`--compare`; baseline protection and count/timestamp checks are tested. Real pipeline behavior remains IG-6.
- [x] **3.7** Volume scorer checks 50,000 records, reads `VOLUME_TARGET_SEC` with an explicit override, and consumes the database export; volume publishing and reports remain Phase 9.
- [x] **3.8** `scorer/check_queries.py` (AT-9): framework only. Loads query files and parameters from `--queries-dir` (default `../sentinel-store/queries`, owned by the store repo), runs them, compares with stored expected CSVs. Expected results are supplied later (gate IG-8).
- [x] **3.9** `scorer/run_acceptance.sh` (`--only AT-n`, `--with-volume`): runs AT-1 to AT-6 and AT-9 in the order of the LLD runbook, prints a table, writes `out/report.md`, exits non-zero on any `FAIL` or `ERROR`; a check whose input is missing reports `SKIP` with the reason and also makes the runner exit non-zero unless `--allow-skip` is given.
- [x] **3.10** Tests cover scorer checks, live fixture exports, query framework and acceptance runner; see section 11 for coverage and the specific skipped tests.

**Verification** (all with pytest and a final by-hand run of `run_acceptance.sh` on golden CSVs, **no Docker needed**)
- **V3.1** Golden PASS, built from the pack: `check_state --stage initial` on the initial expected file (619 rows); `--stage after` on the after-Hospital file (645); `check_hospital --stage opened` on a file built from the 37 manifest rows; `--stage worked` on the same with expected states; `check_dual_run` on a Kafka state = initial file and a dual state = initial plus the 26 after-Hospital rows plus one row for `TF-45991804` whose status comes from the dual file. All exit 0.
- **V3.2** Mutation FAIL (each exits 1 and names the key): changed `status`; changed `versions`; changed `lastModified` by one second; `closed` flipped; one row dropped; one extra row; for hospital: wrong `reasonCode`, an extra 38th case, a case left `NEW` in the `worked` stage; for dual-run: one expected difference missing, one unexpected difference added.
- **V3.3** Normalisation PASS: `lastModified` with `.000Z`; `closed` as `true`/`TRUE`; CRLF versus LF input.
- **V3.4** Input errors exit 2, not 1: missing file, missing column, empty file.
- **V3.5** `check_idempotency` with synthetic snapshots: unchanged counts and 60 new `DUPLICATE_DELIVERY_IGNORED` rows pass; one new `ACCEPTED_CREATE` row fails; zero new rows fails; mismatching counts and timestamps fail.
- **V3.6** `export_db.py` against a **throw-away PostgreSQL** (`up.sh --postgres`) in which pytest creates minimal tables and the three views with a few rows (fixture SQL kept under `scorer/tests/fixtures/`, clearly labelled test-only): `out/*.csv` have the exact headers, `closed` is `True`/`False`, `lastModified` is ISO-8601 UTC with `Z`, `recordIndex` of whole-message rows is `*`. Repeat once against Oracle with the same fixture (views created as `sentinel`).
- **V3.7** `run_acceptance.sh` on golden CSVs with `--allow-skip` prints PASS for AT-1 to AT-6 and SKIP for unavailable AT-9, then exits 0; without the flag it exits non-zero for the AT-9 skip. A mutated input prints FAIL and exits non-zero; removing an input prints SKIP and exits non-zero. This approved stand-alone gate does not pass real AT-9 (IG-8).
- **V3.8** Pytest coverage for `scorer/` is **80% or higher** (`pytest --cov=scorer --cov-fail-under=80`).

**Exit gate:** V3.1 to V3.8 pass. AT-9 verification of real queries and every check against a real pipeline stay in the integration gates.

---

### Phase 4: Hospital driver, `work_hospital.py` (2 h)

**Goal:** a driver that works the 37 cases from the manifest through the Hospital REST API, tested against a mock that enforces the lifecycle rules.

**Tasks**
- [x] **4.1** `scorer/hospital_client.py`: the single adapter (D-P14) with the assumed calls from LLD 10.1 (list/find case, start review, edit payload, replay, discard, load late users). Reads `HOSPITAL_BASE_URL` (default `http://127.0.0.1:8090`), sends `X-User` from `TRIAGE_USER` (OI-4), handles pagination, and finds a case by (`messageId`, `recordIndex`) client-side, including whole-message cases (`*`) and `UNPARSEABLE`.
- [x] **4.2** `scorer/work_hospital.py`: loads late users once (`reference/directory_users_late.csv`) before any `LOAD_LATE_USERS_THEN_REPLAY` case; `EDIT_THEN_REPLAY` = start review, edit, replay; `LOAD_LATE_USERS_THEN_REPLAY` = poll until REPLAYED; `DISCARD_WITH_REASON` = start review, discard with a reason of 10 or more characters (`Discarded per manifest: <reasonCode>`); `correctedValue` parsed with a JSON parser; `fieldToFix` applied as a dotted path; polling until every case reaches `expectedCaseState` with timeout; re-running skips cases already in their end state.
- [x] **4.3** `scorer/tests/mock_hospital.py`: small HTTP server implementing the assumed endpoints and the state machine (NEW, IN_REVIEW, FIXED, REPLAYED, DISCARDED; rejects other transitions with 409; discard reason under 10 characters rejected with 422; referential cases replay automatically after the late-user load).
- [x] **4.4** Pytest driving `work_hospital.py` against the mock.

**Verification**
- **V4.1** Against the mock loaded with the 37 manifest cases: all 20 edit cases end REPLAYED with the field changed to the corrected value (check at least `mandatory.ownerUid`, `mandatory.notionalEur` as a number, `mandatory.subjectIds` as a list, `mandatory.escalatedTo` as a string); the 6 referential cases end REPLAYED only after the late-user load; the 11 discards end DISCARDED; exit 0.
- **V4.2** Re-running the driver against the finished mock changes nothing and exits 0.
- **V4.3** Mock configured to refuse one transition: driver exits non-zero and names the case; with `TRIAGE_USER` unset the driver exits 2 with a clear message.
- **V4.4** Tests pass with coverage kept at 80% or higher.

**Exit gate:** V4.1 to V4.4 pass. Reconciliation with the real OpenAPI is gate IG-3.

---

### Phase 5: Playwright skeleton (2 h)

**Goal:** a typed Playwright project with the AT-10 spec written to the LLD, a self-test that proves the identity-header mechanism works today, and the console spec clearly marked as blocked.

**Tasks**
- [x] **5.1** `e2e/` with `package.json` (pinned `@playwright/test`, TypeScript), `tsconfig.json`, `playwright.config.ts` (`baseURL` from `CONSOLE_URL`, default `http://localhost:4200`; `trace: retain-on-failure`; screenshots on failure; role/label locators only).
- [x] **5.2** `e2e/fixtures/user.ts`: `asUser(page, uid)` adds the `X-User` header to every `/api/**` request through request interception; two roles (TRIAGE member from `TRIAGE_USER`, and a non-member from `NON_TRIAGE_USER`).
- [x] **5.3** `e2e/tests/hospital-e2e.spec.ts` per LLD 9.3: find a case by event key, open it, start review, edit the payload, replay, expect REPLAYED; discard another with a reason; expect every step in the audit trail; expect a non-TRIAGE user to be refused. The suite is skipped with a clear message when the console URL is not reachable.
- [x] **5.4** `e2e/tests/selftest.spec.ts` plus a tiny local stub server (echoes request headers) proving `asUser` injects `X-User`.
- [x] **5.5** `e2e/scripts/prepare-data.sh`: `reset-fast.sh`, `publish-all.sh`, wait for lag zero (run before the suite by CI, not by Playwright's global setup).

**Verification**
- **V5.1** `npm ci` succeeds in `e2e/`; `npx playwright install chromium` succeeds.
- **V5.2** `npx tsc --noEmit` exits 0.
- **V5.3** `npx playwright test --list` lists both spec files.
- **V5.4** `npx playwright test selftest` passes; the console spec reports as skipped with the reachability message when nothing listens on 4200.
- **V5.5** `shellcheck e2e/scripts/prepare-data.sh` passes.

**Exit gate:** V5.1 to V5.5 pass. The real run is gate IG-5 (needs `sentinel-console` and the Hospital API).

---

### Phase 6: Fixtures and `sentinel-test-support` (7 h)

**Goal:** small per-scenario fixtures sliced from the pack, and a Maven support module that every service repo can use for Testcontainers.

**Tasks**
- [x] **6.1** `fixtures/extract_fixture.py` (`--message`, `--topic`, `--out`, `--with-history <eventKey>`, `--find-reason <code>` helper): writes `<out>.jsonl` keeping the pack's line order and any repeated lines, and `<out>.expected.csv` with the rows of `expected_outcomes.csv` whose `messageId` is in the output (`UNPARSEABLE` for the non-JSON line); copies reason codes from the manifest, never retypes them.
- [x] **6.2** Generate and commit the 13 starter fixtures of LLD 6 under `fixtures/scenarios/` (unparseable_line, wrong_record_count, contract_unsupported, model_workflow_mismatch, duplicate_delivery, stale_update, create_existing, event_closed, no_open_event, duplicate_key, over_long_key, referential_wait, protected_field). The last three message ids are found with `--find-reason` (`SCHEMA_LENGTH:common.eventKey`, `UNKNOWN_UID:ownerUid`, `PROTECTED_FIELD_IGNORED:isTechnical`).
- [x] **6.3** `scripts/sync-images.sh` (`--check`): generates `tests/support/src/main/resources/sentinel-images.properties` from `docker/.env`; `--check` fails on drift and on mismatching Oracle versions between `ORACLE_IMAGE` and `ORACLE_TC_IMAGE`.
- [ ] **6.4** Maven aggregator `tests/pom.xml` with modules `support` and `system`; Java 17; JUnit 5; Testcontainers BOM 1.20.x (D-P13); Awaitility; Kafka clients 3.7.x; `ojdbc11`; `postgresql`; Jackson; JaCoCo; Surefire for unit tests and Failsafe for `*IT`. Confirm the exact Testcontainers artifacts and class names for Kafka (`apache/kafka` image), Oracle Free and PostgreSQL, and record them in the evidence log.
- [ ] **6.5** `tests/support` (artifact `sentinel-test-support`, group per OI-5): `Images`, `SharedContainers` (JVM singleton holder: Kafka, Oracle, PostgreSQL, Mailpit; never stops explicitly), `DbProfile` (system property `-Ddb=oracle|postgres`, default Oracle), `Topics` (unique suffix per test class, five-topic creation), `Db` (fresh schema or truncation), `FixtureLoader` and `FixturePublisher` (same semantics as the pack's publisher: key is the first record's `eventKey`, `poison` for an unparseable line, `sourceSystem` and `contractVersion` headers), `Waits` (Awaitility with timeouts from config).
- [ ] **6.6** `tests/system` module with `ContainersSmokeIT` (Testcontainers: produce and consume, JDBC `select 1`, send mail and see it in Mailpit's API) and `ComposeStackSmokeIT` (tag `compose`: five topics with 3 partitions, DB reachable, Mailpit receives mail; skips with a message if the stack is not up).
- [x] **6.7** Pytest for the extractor.

**Verification**
- **V6.1** For each of the 13 fixtures: the set of `messageId` values in `.expected.csv` equals the set in the `.jsonl` (with `UNPARSEABLE` for the bad line). Specific spot checks: `model_workflow_mismatch` has one row, `REJECT_ENVELOPE`, `MODEL_WORKFLOW_MISMATCH`; `duplicate_delivery` has the message **twice** in the `.jsonl` and a `*` `DUPLICATE_DELIVERY_IGNORED` row; `protected_field` has an `ACCEPTED_UPDATE` or `ACCEPTED_CLOSE` row carrying `PROTECTED_FIELD_IGNORED:isTechnical`; `stale_update`, `create_existing` and `event_closed` include the history messages needed.
- **V6.2** Fixture bytes: re-running the extractor produces byte-identical files (deterministic).
- **V6.3** `./scripts/sync-images.sh --check` exits 0; after editing a tag in `.env` it exits non-zero (then restore).
- **V6.4** Stop the compose stack (`down.sh`) to free memory. `mvn -f tests/pom.xml -B verify -Ddb=postgres` passes (container smoke on PostgreSQL). Then `mvn -f tests/pom.xml -B verify -Ddb=oracle` passes (record the Oracle start time; it is the slowest container). `-Ddb=` is a system property, because `-Pdb=postgres` as written in the LLD is not valid Maven profile syntax.
- **V6.5** With the stack up (`up.sh`), the `compose`-tagged smoke test passes; with the stack down it skips (not fails).
- **V6.6** `FixturePublisher` test publishes the `unparseable_line` fixture into a Testcontainers Kafka and reads back a record with key `poison` and no headers, and a normal fixture with the two headers.
- **V6.7** JaCoCo line coverage for `tests/support` is **80% or higher**.

**Exit gate:** V6.1 to V6.7 pass; compose stack left stopped or running consistently with the next phase.

---

### Phase 7: CI pipeline (5 h)

**Goal:** one script per CI stage, so the same commands run locally and in CI, plus a workflow that calls them.

**Tasks**
- [ ] **7.1** `ci/run-stage.sh <stage>` with stages: `lint` (shellcheck, YAML and compose validation, `sync-images --check`), `unit` (scorer pytest with coverage gate, `mvn -DskipITs package`), `integration` (`mvn verify` Testcontainers), `quality` (JaCoCo and coverage gates, Sonar scan only when `SONAR_TOKEN` is set), `acceptance` (`up.sh`, `run-services.sh`, `publish-all.sh`, `run_acceptance.sh`), `playwright`, `nightly-volume`, `nightly-resilience`.
- [ ] **7.2** `.github/workflows/ci.yml` (OI-2) implementing the LLD 13 flow: PR runs lint, unit, integration, quality; push to main adds acceptance and Playwright; a scheduled run adds the nightly stages. `acceptance`, `playwright`, `nightly-*` run only when the repository variable `SERVICES_AVAILABLE` is `true` (they need the other repos' jars), otherwise they report a clear skip. Uploads: `out/report.md`, diff files, volume report, Playwright traces, JaCoCo reports.
- [ ] **7.3** `ci/sonar-project.properties` with placeholder project keys; no tokens or URLs of real servers.
- [ ] **7.4** A test that parses the workflow YAML and checks every script path in `run:` steps exists.

**Verification**
- **V7.1** `./ci/run-stage.sh lint`, `unit` and `integration` exit 0 locally (stack stopped for `integration`).
- **V7.2** Failure injection: make one scorer test fail and `unit` exits non-zero; break a `compose` variable and `lint` exits non-zero; revert both.
- **V7.3** `quality` fails when coverage is forced under 80% (temporarily raise the threshold) and passes at 80%.
- **V7.4** The workflow-structure test passes; YAML loads with `yaml.safe_load`.
- **V7.5** `./ci/run-stage.sh acceptance` with `SERVICES_AVAILABLE` unset prints the skip message and exits 0; with it set and no jars present it exits non-zero with the missing-jar message (never a false pass).

**Exit gate:** V7.1 to V7.5 pass. The first real GitHub Actions run needs a remote and is recorded as gate IG-0 when it happens.

---

### Phase 8: Services runner, resilience and ordering harness, dual-run wrapper (4 h)

**Goal:** everything the platform provides for AT-5, AT-8 and the ordering requirement, verified with stand-ins until the real services exist.

**Tasks**
- [ ] **8.1** `scripts/lib/service_runner.py` and `scripts/run-services.sh` (`--instances N`, `--stop`): starts the feed service and Hospital service from the jars named by `FEED_SERVICE_JAR` and `HOSPITAL_SERVICE_JAR` (or the override commands `FEED_SERVICE_CMD` and `HOSPITAL_SERVICE_CMD` used by tests), with profile `local` and ports from `.env` (Hospital 8090; feed 8091, 8092); pidfiles in `out/run/`, logs in `out/logs/`; waits for `/actuator/health` to report UP; stops **only** the PIDs it recorded (Windows: process-tree termination through Python, because Git Bash `kill` does not reliably stop native `java.exe`). Fails fast with a clear message when a jar is missing.
- [ ] **8.2** `scripts/chaos-db.sh pause|stop <seconds>`: variant A (`docker pause sentinel-oracle`, wait, `unpause`) and variant B (`docker compose stop oracle`, wait, `start`, wait for healthcheck), logging the time to healthy.
- [ ] **8.3** `tests/system`: `OutageAssertions` (pure functions for the four AT-8 rules of LLD 11: no record lost, cases only after the threshold, lag returns to zero, no duplicate fact rows) with `RETRY_FAILURE_THRESHOLD`; unit tests with synthetic rows; `ResilienceIT` (tag `system`, excluded from default runs) that drives variants A and B per LLD 11 and applies the assertions.
- [ ] **8.4** `scripts/ordering-test.sh` (LLD section 12): three iterations of `reset-fast`, `run-services --instances 2`, `publish-all`, wait for lag zero, AT-1 and AT-2; keeps the single-instance run as reference and writes differences to `out/ordering/`; `--dry-run` prints the plan.
- [ ] **8.5** `scripts/dual-run.sh` (`--day`): creates `.dual` topics with `topics.sh`, purges `sentinel_dual`, starts services under the `dual-run` profile, runs the command in `CONVERTER_CMD`, waits for lag zero. Completed and verified for real at gate IG-4; here it is verified with stand-ins.

**Verification**
- **V8.1** With stand-in commands (a Python HTTP server that serves `/actuator/health`): `run-services.sh --instances 2` starts 1 Hospital and 2 feed stand-ins on 8090, 8091, 8092, all healthy; `--stop` ends exactly those processes (verified by PID and by the ports becoming free) and leaves an unrelated Python process started beforehand alive; missing jar message appears when neither jar nor override is set.
- **V8.2** `chaos-db.sh pause 30` returns Oracle to healthy within 30 s of unpausing and no other container changes state. `chaos-db.sh stop 30` records how long Oracle needs to become healthy again; put the measured time in the evidence log (it tells whether the real "30 second" outage is longer, LLD risk P5).
- **V8.3** `OutageAssertions` unit tests: a run with all records accepted passes; a missing record fails; a transient case with 3 attempts fails; one with 5 passes; non-zero final lag fails; two fact rows for one version fail. Threshold read from configuration.
- **V8.4** `ordering-test.sh --dry-run` prints the full plan; `shellcheck` is clean on all new scripts.
- **V8.5** `dual-run.sh` with `CONVERTER_CMD` set to a stand-in that publishes the `duplicate_delivery`-style fixture to a `.dual` topic: `.dual` topics exist, `sentinel_dual` is purged, the stand-in's messages land only on `.dual` topics (end offsets of the five plain topics unchanged).

**Exit gate:** V8.1 to V8.5 pass. Real-service runs are gates IG-2, IG-4 and IG-7.

---

### Phase 9: Volume tooling (4 h)

**Goal:** generate, publish and score the 50,000-record feed and produce the honest volume report.

**Tasks**
- [ ] **9.1** `scripts/publish-volume.sh` (`--records` default 50000, `--batch` default 500, `--rate`): runs the pack's `gen_volume.py` **from `data/`** (it reads `reference/directory_users.csv` by relative path), publishes with `--rate 0` and the offset check, writes the UTC start time with milliseconds to `out/volume_start.txt` immediately before publishing.
- [ ] **9.2** `scripts/lib/machine_info.py` and `scorer/volume_report.py`: writes `out/volume_report.md` with elapsed time, records per second, and machine details (OS, CPU model and cores, RAM, Docker memory limit, database used).
- [ ] **9.3** Finish `scorer/check_volume.py` (task 3.7) and its tests.
- [ ] **9.4** 5,000-record rehearsal option (`--records 5000`) for the day-4 rehearsal in the HLD.

**Verification**
- **V9.1** `gen_volume.py` run twice produces files with **identical SHA-256** (fixed seed 7). The 50,000-record file has 100 lines, every `recordCount` is 500, every `messageId` matches `TRADEFIX-VOL-[0-9]{6}`, every `ownerUid` exists in `directory_users.csv`.
- **V9.2** After `reset-fast.sh`: `publish-volume.sh --records 5000` delivers 10 messages (end-offset delta 10 on `sentinel.feed.sign`); `publish-volume.sh` with defaults delivers 100. `out/volume_start.txt` exists with a valid timestamp. Run `reset-fast.sh` afterwards so the volume messages do not pollute later runs.
- **V9.3** `check_volume.py` on a synthetic export: 50,000 `ACCEPTED_CREATE` rows inside 540 s passes; 49,999 fails; one non-`ACCEPTED_CREATE` row fails; elapsed 601 s fails; a row for a non-volume message is ignored.
- **V9.4** `out/volume_report.md` contains every required field and the figures are computed, not typed.

**Exit gate:** V9.1 to V9.4 pass. The real AT-7 run is gate IG-7.

---

### Phase 10: Runbook, definition of done and hand-over (1.5 h)

**Goal:** a new team member can run everything from one page, and every LLD definition-of-done item has been checked.

**Tasks**
- [ ] **10.1** Complete `docs/runbook.md` (one page): prerequisites, `doctor.sh`, start, publish, score, reset, PostgreSQL variant, running AT-1 to AT-10 in the runbook order, the Windows rules of section 0 and D-P6, troubleshooting (port conflict, memory, IPv6/`localhost`, CRLF).
- [ ] **10.2** Complete `README.md` and keep `AGENTS.md` current.
- [ ] **10.3** Apply the LLD amendments of section 10 (or confirm each already made).
- [ ] **10.4** Walk the definition of done (section 13) and record evidence for every line.
- [ ] **10.5** Final commit; update the tracker and the evidence log.

**Verification**
- **V10.1** Fresh-clone test: `git clone` the repo into a temp folder, run `scripts/doctor.sh`, `scripts/setup-python.sh`, the scorer tests and `sync-images.sh --check` there; all pass, proving there are no untracked hidden dependencies. Remove the clone.
- **V10.2** `up.sh` brings a clean stack to ready in under 300 s (re-measured on a cold `reset.sh`).
- **V10.3** Every definition-of-done line in section 13 has an evidence-log entry.
- **V10.4** `shellcheck` is clean for all scripts, `git status` is clean, and `docker ps -a` shows no leftover platform scratch containers.

**Exit gate:** V10.1 to V10.4 pass. The plan tracker shows phases 0 to 10 `DONE` except gates marked `BLOCKED` in section 8.

---

## 8. Integration gates (need other repos, so `BLOCKED` until they exist)

These cannot be verified by the platform alone. Each is a checklist item that is unblocked when its dependency exists.

| Gate | Needs | Run | Pass when | Status |
|---|---|---|---|---|
| IG-0 | A git remote and CI runner | First push; CI workflow runs | `lint`, `unit`, `integration`, `quality` green | BLOCKED |
| IG-1 | `sentinel-store` Liquibase with `V_OUTCOME_EXPORT`, `V_STATE_EXPORT`, `V_HOSPITAL_EXPORT`, `OUTCOME_LOG.CREATED_TS` | `export_db.py` against the real schema | The three CSVs have the exact headers and formats of 3.2 | BLOCKED |
| IG-2 | `sentinel-feed-service` jar and directory loader (`POST_RESET_CMD`) | `reset-fast.sh`, `run-services.sh`, `publish-all.sh`, wait lag zero, then AT-1, AT-2, AT-3 | 1,205 of 1,205; 619 events; 37 cases; no unexpected rows | BLOCKED |
| IG-3 | `sentinel-hospital-service` OpenAPI | Reconcile `hospital_client.py` to the OpenAPI, run `work_hospital.py`, AT-4 | 645 events; 26 REPLAYED; 11 DISCARDED | BLOCKED |
| IG-4 | `sentinel-converter` and dual-run profile | `dual-run.sh` before Hospital work, AT-5 | Differences equal the 27 expected rows | BLOCKED |
| IG-5 | `sentinel-console` and Hospital API | `e2e/scripts/prepare-data.sh`, `npx playwright test` | AT-10 passes, traces kept on failure | BLOCKED |
| IG-6 | Decision on OI-6 (AT-6 versus check order) | Publish everything twice, `check_idempotency.py` | Only `DUPLICATE_DELIVERY_IGNORED` rows, no new rows or cases | BLOCKED |
| IG-7 | All services | AT-7 volume and AT-8 resilience (variants A and B), ordering test | 50,000 `ACCEPTED_CREATE` under 600 s; AT-8 rules hold; ordering runs match | BLOCKED |
| IG-8 | Store query SQL, independently calculated expected results, loaded data and an agreed platform fixture/driver contract | `check_queries.py` after reconciling JDBC placeholders and Q6 `WITH` syntax with the checker; resolve store Q6 review findings | Six real queries equal their expected results against loaded data | BLOCKED |

---

## 9. Configuration reference, `docker/.env` (created in task 1.1)

No value is hard-coded in scripts; all come from here or from flags. Defaults:

| Variable | Default | Notes |
|---|---|---|
| `COMPOSE_PROJECT_NAME` | `sentinel` | Isolation (D-P2) |
| `KAFKA_IMAGE` | `apache/kafka:3.7.0` | |
| `KAFKA_UI_IMAGE` | `provectuslabs/kafka-ui:v0.7.2` | |
| `ORACLE_IMAGE` / `ORACLE_TC_IMAGE` | `gvenzl/oracle-free:23.5-slim` / `gvenzl/oracle-free:23.5-slim-faststart` | Same version, checked by `sync-images --check` |
| `POSTGRES_IMAGE` | `postgres:16` | |
| `MAILPIT_IMAGE` | `axllent/mailpit:v1.20` | |
| `KAFKA_HOST_PORT` / `KAFKA_INTERNAL_PORT` | `9092` / `29092` | D-P1 |
| `KAFKA_UI_PORT` | `8085` | |
| `DB_PORT` / `POSTGRES_HOST_PORT` | `1521` / `5433` | 5432 is taken locally |
| `MAILPIT_UI_PORT` / `MAILPIT_SMTP_PORT` | `8025` / `1025` | |
| `DB_APP_USER` / `DB_APP_PASSWORD` | `sentinel` / `sentinel` | Pack values |
| `DB_DUAL_USER` / `DB_DUAL_PASSWORD` | `sentinel_dual` / `sentinel_dual` | |
| `ORACLE_ADMIN_PASSWORD` | `sentinel_admin` | Password for `SYS`/`SYSTEM`, not a user name |
| `DB_ENGINE` | `oracle` | `postgres` with `--postgres` |
| `TOPIC_PARTITIONS` | `3` | |
| `STACK_WAIT_TIMEOUT_SEC` | `300` | |
| `PUBLISH_RATE` | `10` | Messages per second |
| `VOLUME_RECORDS` / `VOLUME_BATCH` / `VOLUME_TARGET_SEC` | `50000` / `500` / `600` | |
| `RETRY_FAILURE_THRESHOLD` | `5` | OI-7 |
| `HOSPITAL_PORT` / `FEED_PORT_BASE` | `8090` / `8091` | D-P5 |
| `CONSOLE_PORT` | `4200` | Phase 0 preflight; Phase 1 configuration should retain it |
| `ARCHIVE_ROOT` | `out/archive` | Resolved inside the repo; guard in `reset-fast.sh` |
| `FEED_SERVICE_JAR` / `HOSPITAL_SERVICE_JAR` | empty | Set when the other repos exist |
| `POST_RESET_CMD` | empty | OI-8 |
| `TRIAGE_USER` / `NON_TRIAGE_USER` | empty | OI-4 |

---

## 10. Amendments to apply to the LLD

Apply in Phase 10 (task 10.3), or earlier if the related phase changes the design.

| # | LLD section | Change |
|---|---|---|
| A1 | 4.4, 14 | PostgreSQL host port variable `POSTGRES_HOST_PORT` (5433 here; 5432 default elsewhere) |
| A2 | 4.1, 5 | Named volumes for Kafka, Oracle and PostgreSQL so `down.sh` keeps data |
| A3 | 4.6 | PostgreSQL override works by disabling `oracle` with a profile |
| A4 | 4.3, 5 | `.dual` suffix scope (OI-3) once decided |
| A5 | 5 | `reset-fast.sh` purges objects instead of dropping the schema (D-P10) and clears the archive |
| A6 | 3, 5 | New `scripts/lib/`, `doctor.sh`, `setup-python.sh`, `sync-images.sh`, `chaos-db.sh`, `ordering-test.sh`; process control through Python on Windows |
| A7 | 8 | Check exit codes `0`, `1`, `2` (D-P9); `psutil` and `pytest-cov` in `scorer/requirements.txt` |
| A8 | 9.2 | `ORACLE_TC_IMAGE` (faststart variant) alongside `ORACLE_IMAGE` |
| A9 | 5 | Publishing verified by end offsets (D-P8) |
| A10 | 2 | Update the endpoint and port table with section 3 D-P5 |
| A11 | 9.2 | Replace `-Pdb=postgres` with the system property `-Ddb=postgres` (not valid profile syntax) |

---

## 11. Evidence log (append-only)

Add one row per completed task or gate. Paste the command and a one-line result. A task cannot be marked `[x]` without a row here.

| Date | Task or gate | Command run | Result |
|---|---|---|---|
| 2026-11-30 | Pre-plan baseline | `docker ps -a`, port probes, version checks, pack validation script | Section 2 facts; no phase work started |
| 2026-11-30 | 0.1, V0.1 | `git init -b main`; `git rev-parse --show-toplevel`; `git remote` | Repo initialized at platform root; existing docs retained; no remote configured. |
| 2026-11-30 | 0.2, V0.2 | `git check-attr text eol -- scripts/doctor.sh data/expected/expected_outcomes.csv`; `git ls-files --eol data/legacy/tradefix` | Shell LF; data text unset; all three TradeFix files binary. |
| 2026-11-30 | 0.3 | `git status --short`; inspect `.editorconfig`, `.gitignore` and `data/.gitignore` | Convention and ignore files staged; generated Python caches ignored. |
| 2026-11-30 | 0.4, V0.3 | PowerShell `Get-FileHash -Algorithm SHA256` on source and destination | 39 files compared; zero missing or differing. |
| 2026-11-30 | 0.5 | `py -3 -m unittest discover -s scripts/tests -v`; `./scripts/tests/test_common.sh`; `bash -n` on shell scripts | Eight Python tests passed, including individual port probe and configured feed ports; common helpers and shell syntax verified. |
| 2026-11-30 | 0.6, V0.4 | `./scripts/doctor.sh` from Git Bash | Exit 0; warns Docker memory below 8 GiB and stopped `compassionate_driscoll` binding 8085. |
| 2026-11-30 | V0.5 | PowerShell TCP listener on 127.0.0.1:8025; run doctor; stop listener in `finally` | Doctor exits 1 and reports port 8025; listener stopped. |
| 2026-11-30 | 0.7 | Inspect `README.md`, `AGENTS.md`, `docs/runbook.md` | Bootstrap documentation present. |
| 2026-11-30 | V0.6 | `git ls-files -s scripts`; `git ls-files --eol scripts` | All shell scripts staged mode 100755 and worktree LF. |
| 2026-11-30 | 0.8, Phase 0 gate | `git commit` then `git log -1`; V0.1-V0.6 above | Initial commit `73b0950` created with co-author trailer; all Phase 0 checks passed. |
| 2026-11-30 | Phase 0 whitespace | `git diff --cached --check` on authored files outside `data/` | Pass. Full-tree check flags source-pack CRLF as whitespace; fixture bytes are intentionally preserved, not reformatted. |
| 2026-11-30 | 1.1-1.3, V1.1-V1.2 | `docker compose --env-file docker/.env -f ... config -q`, `config --services`, `pull kafka-ui mailpit` | Base contains oracle, override contains postgres without oracle; image pulls succeeded. |
| 2026-11-30 | 1.4 | Run `topics.sh` twice with no suffix and twice with `.dual` inside `sentinel-kafka`; list topics | Five default and five dual topics created idempotently; only synthetic dual topics removed, with user approval. |
| 2026-11-30 | 1.5, 1.9, V1.6 | Oracle `sqlplus` as each app user; `select privilege from session_privs`; create/drop test table and view; host `oracledb` thin connections | Both accounts succeed; image grants `DB_DEVELOPER_ROLE`. `sentinel` session privileges: CREATE ANALYTIC VIEW, ATTRIBUTE DIMENSION, CLUSTER, CUBE, CUBE BUILD PROCESS, CUBE DIMENSION, DIMENSION, DOMAIN, HIERARCHY, INDEXTYPE, JOB, MATERIALIZED VIEW, MINING MODEL, MLE, OPERATOR, PROCEDURE, PROPERTY GRAPH, SEQUENCE, SESSION, SYNONYM, TABLE, TRIGGER, TYPE, VIEW; DEBUG CONNECT SESSION, EXECUTE DYNAMIC MLE, FORCE TRANSACTION, ON COMMIT REFRESH. |
| 2026-11-30 | 1.6-1.7, V1.3 | `./scripts/up.sh`; `docker ps -a --filter label=com.docker.compose.project=sentinel`; `docker network ls` | All six readiness checks pass, init exited 0, four runtime containers healthy/running and `sentinel_default` exists. Other container names/states unchanged across subsequent engine switch and reset. |
| 2026-11-30 | V1.4-V1.5 | Host `kafka-python` producer `.get(timeout=15)` to `sentinel.phase1.persist`; `kafka-get-offsets.sh`; `down.sh` then `up.sh` | Message acknowledged at offset 0; end offset 1 before and after restart. The approved reset subsequently removed the synthetic topic. |
| 2026-11-30 | 1.8, V1.7, V1.12 | Create `PHASE1_PERSIST_PROBE`, insert 42; `down.sh`/`up.sh`; user-approved `reset.sh --confirm` | Row 42 survived restart; after reset the table and synthetic topic were absent, default topics recreated; cold reset 89 seconds. Reset guard subsequently tested with mocked foreign/owned volumes and real read-only ownership check. |
| 2026-11-30 | V1.8-V1.9 | GET Kafka UI `/api/clusters`, Mailpit `/api/v1/info`; send SMTP message and DELETE its exact ID via `/api/v1/messages` | Kafka cluster `sentinel` online; Mailpit HTTP 200; synthetic mail delivered and targeted message removed. |
| 2026-11-30 | V1.10 | `./scripts/down.sh`; `./scripts/up.sh --postgres`; host `psycopg` schema tests for both users; approved reset to Oracle | PostgreSQL ready without Oracle container; both users connect and create tables in their own schemas; test tables removed. |
| 2026-11-30 | V1.11 | Bind a PowerShell TCP listener to 127.0.0.1:8025 and run `up.sh`; inspect Sentinel containers | Preflight exits nonzero, identifies 8025, and creates no Sentinel containers; listener stopped in `finally`. |
| 2026-11-30 | Phase 1 regression | `test_common.sh`, `test_arguments.sh`, `test_reset_guard.sh`, `test_wait_timeout.sh`, `py -3 -m unittest discover -s scripts/tests`, `bash -n`, `wait-for-stack.sh --timeout 1` | Four shell tests and eight Python tests pass; shell syntax valid; a 1-second readiness timeout returned failure in 1.5 seconds. |
| 2026-11-30 | Phase 1 gate | V1.1-V1.12 above; `docker ps -a --filter label=com.docker.compose.project=sentinelchk` | Gate passed. Sentinel Oracle stack remains running; no `sentinelchk` or scratch containers remain. |
| 2026-12-01 | 2.1, V2.1 | `./scripts/setup-python.sh`; project Python import check; `pip check`; `shellcheck --version` | All eight pinned direct dependencies installed; imports and dependency check pass; shellcheck 0.11.0. |
| 2026-12-01 | 2.2, V2.2 | `./scripts/publish-all.sh --rate 0` twice on initially empty feed topics | Each run independently confirms offset increases 29, 18, 13; user-approved fast reset later cleared those messages. |
| 2026-12-01 | V2.3 | Publish with `--bootstrap 127.0.0.1:1`; pytest fakes a successful publisher with unchanged offsets | Invalid broker exits 1; fake delivery fails explicitly. |
| 2026-12-01 | 2.3, V2.4 | Produce five scratch messages, commit two, run `lag.sh`, consume three with Kafka CLI, wait for zero | Lag 3 then 0; empty group list fails without `--allow-empty`. Scratch group and topic cleaned with approval. |
| 2026-12-01 | 2.4 | Send synthetic mail; run `mail-clear.sh` without and with `--confirm` | Without confirmation exits 2 and preserves mail; confirmed call clears it. |
| 2026-12-01 | 2.5, V2.5 | Approved `reset-fast.sh --confirm`; inspect topic offsets, Oracle marker, archive marker, mailbox and container StartedAt | Completed in 30.8 seconds; all five topics at zero offsets, markers cleared, containers unchanged; outside `out/` path rejected. |
| 2026-12-01 | 2.5 dual and PostgreSQL | Approved `reset-fast.sh --confirm --dual` on Oracle and PostgreSQL | Dual topics and Oracle marker removed; PostgreSQL app and dual schema markers removed; Oracle stack restored. |
| 2026-12-01 | 2.6-2.7, V2.6-V2.7 | Project Python `pytest scorer/tests -q`; golden `check_outcomes.py` command | Golden `1205/1205 match`; changed outcome, missing, extra, reason, eventKey disagreement and duplicate tests pass; final run: 20 passed, 1 skipped (Windows cannot create directory symlink without privileges). |
| 2026-12-01 | Phase 2 final checks | ShellCheck on new scripts (`-e SC1091` for dynamic common.sh path); `bash -n`; `wait-for-stack.sh`; topic end-offset queries | Shell lint and syntax pass; Oracle stack ready; all five topics have zero offsets on every partition and no consumer groups remain. |
| 2026-12-01 | Phase 2 gate | V2.1-V2.7 above | Approved reset verified and stack returned to Oracle. |
| 2026-12-01 | 3.1, 3.3-3.5, partial V3.1-V3.4 | `scorer/.venv/Scripts/python -m pytest scorer/tests/test_phase3_checks.py -q` | Golden state (619/645), Hospital (37), dual (27) and state/Hospital/dual mutations verified; dates and booleans normalized; missing file/header/empty input return 2. |
| 2026-12-01 | Partial 3.6-3.7, V3.5 | Same Phase 3 test module | Saved synthetic snapshots: 60 duplicate rows pass, invalid outcome, timestamps, counts and zero rows fail; volume check verifies 50,000 rows and strict 600-second threshold. Live database snapshot/export remains unfinished. |
| 2026-12-01 | Partial V3.8 | `pytest scorer/tests --cov=scorer --cov-report=term -q` | Current implemented scorer code 92% coverage with subprocess patch and test files excluded; this does not establish coverage for unimplemented Phase 3 code. |
| 2026-12-01 | 3.2, 3.6, 3.8, V3.6 (fixture deviation below) | `pytest scorer/tests/test_phase3_live.py -q` with `SENTINEL_TEST_DB` set to `oracle`, then `postgres` | Live exports and synthetic six-query checks pass on both engines in `sentinel_dual`; +03:00 converts to UTC. Live compare passes on both; snapshot wrapper also passes on Oracle. Exact fixture objects removed and Oracle stack restored. |
| 2026-12-01 | 3.7, V3.5 | `pytest scorer/tests/test_phase3_checks.py` as part of full suite | 50,000 rows, strict 600-second boundary, configured target and explicit override verified; snapshot mutations and missing/equal-timestamp outcomes fail. |
| 2026-12-01 | 3.9-3.10, partial V3.7 | `pytest scorer/tests/test_phase3_runner.py -q`; direct `run_acceptance.sh --input-dir ... --output-dir ... --allow-skip` | Shell runner passes AT-1 to AT-6 with AT-9 SKIP; mutation and missing-input cases return nonzero. Without `--allow-skip`, missing AT-9 returns nonzero, so literal V3.7 zero-exit gate is not yet met. |
| 2026-12-01 | V3.8 | `scorer/.venv/Scripts/python -m pytest scorer/tests --cov=scorer --cov-fail-under=80 --cov-report=term -q` | 48 passed, 2 skipped (live test opt-in and Windows directory-symlink privilege); 85.71% coverage. |
| 2026-12-01 | Phase 3 shell/syntax | `shellcheck -e SC1091 scorer/run_acceptance.sh`; `bash -n`; Pylance file syntax checks; `git ls-files -s --eol` | Shell lint and syntax pass; new Python entry points have no syntax errors; wrapper recorded as LF and executable mode 100755. |
| 2026-12-09 | V3.7, Phase 3 gate | `scorer/.venv/Scripts/python -m pytest scorer/tests/test_phase3_runner.py -q -p no:cacheprovider` | 4 passed; shell runner explicitly verifies AT-1 to AT-6 PASS and AT-9 SKIP with `--allow-skip`, nonzero without it, and mutation/missing-input failures. V3.1-V3.6 and V3.8 evidence above; adjusted stand-alone gate passed. Real AT-9 remains BLOCKED at IG-8. |
| 2026-12-09 | Phase 4 initial verification | Full scorer suite with coverage | 55 passed, 2 skipped; 86.33% coverage before subsequent resume-state preflight change, reverified below. |
| 2026-12-09 | 4.1-4.4, V4.1-V4.3 | Full scorer suite in Phase 4 gate below | Paginated HTTP mock: 37 cases, 20 edits, 6 auto-replays after one load of 8 users and 11 discards; corrected JSON types, all outcomes and identity headers checked. Rerun is mutation-free; refused transition, missing user, timeout, invalid manifest, missing/duplicate cases and partial-state resume verified; incompatible discard state fails before directory load. |
| 2026-12-09 | V4.4, Phase 4 gate | With `COVERAGE_FILE` set to the session coverage path: `scorer/.venv/Scripts/python -m pytest scorer/tests --cov=scorer --cov-fail-under=80 --cov-report=term -q -rs -p no:cacheprovider` | 56 passed, 2 skipped (live database test not opted in; directory symlinks unavailable); 86.36% scorer coverage. Mock-only gate passed; real Hospital integration remains BLOCKED at IG-3. |
| 2026-12-09 | 5.1-5.4, V5.1-V5.4 | From `e2e/`, with project-local `PLAYWRIGHT_BROWSERS_PATH`: `npm ci`; `npx playwright install chromium`; `npx tsc --noEmit`; `npx playwright test --list`; `npx playwright test` with console URL and both identities unset | Dependencies and Chromium installed; typecheck passed; both specs listed. One header self-test passed and AT-10 skipped with `Console unreachable at http://localhost:4200; AT-10 requires sentinel-console`. The console scenario and selectors remain unverified against the real services (IG-5). |
| 2026-12-09 | 5.5, V5.5 | `shellcheck e2e/scripts/prepare-data.sh`; Git Bash runs with `--help`, no argument, and `LAG_TIMEOUT_SEC=0` plus `--confirm` | ShellCheck passed; help exits 0; missing confirmation and invalid timeout exit 2 before reset. Actual reset, publish and lag wait were not run against live data. |
| 2026-12-09 | Phase 5 gate | V5.1-V5.5 above | Standalone gate passed; real console, Hospital API and live preparation remain blocked at IG-5. |
| 2026-12-10 | Phase 6 resume | `doctor.sh`; Java/Maven/Docker probes | Preflight passed; Java 17.0.12, Maven 3.9.9 and Docker 29.1.3 available. Docker daemon is usable, but live container verification is gated by the Phase 6 exit checks. |
| 2026-12-10 | 6.1 | Add fixture extractor and reason lookup | Implementing deterministic source slicing from project-owned pack copy; outcome slicing not yet independently verified. |
| 2026-12-10 | V6.4-V6.6 | Docker and Testcontainers smoke | `docker info` reports Docker 29.1.3, but Maven/Testcontainers reports no valid Docker environment. Container smoke and Kafka fixture publish were not run; existing compose containers were left unchanged. |
| 2026-12-10 | 6.1-6.3, V6.1-V6.3 | Extractor, 13 fixture generation and image sync | All 13 fixtures have source-ID sets exactly matching expected CSV sets; all 13 regenerate byte-identically; model, duplicate, protected-field and history spot checks pass. `sync-images.sh --check` passes with restored `.env` and rejects a temporary PostgreSQL tag edit. |
| 2026-12-10 | 6.4-6.6 | Maven and container smoke implementation | Both Maven modules compile. Testcontainers 1.20.6 artifacts resolved: `kafka`/`KafkaContainer`, `oracle-xe`/`OracleContainer` and `postgresql`/`PostgreSQLContainer`; Oracle Free is run as `GenericContainer` to preserve the selected image. Direct Maven support tests ran: 10 non-container tests pass and the Kafka container test reports no valid Docker environment. Compose and container smoke verification remain blocked; existing Sentinel containers were not stopped or removed. |
| 2026-12-10 | 6.7, V6.7 | Docker-free extractor/support tests and JaCoCo | Extractor: 4 passed. Docker-free support verification: 10 passed; Maven JaCoCo check passed for utility coverage with `SharedContainers` and `Db` excluded, while container lifecycle classes require Docker smoke. |

---

## 12. Deviation log

Record any departure from this plan before acting on it.

| Date | Section or task | Deviation | Reason | Approved by |
|---|---|---|---|---|
| 2026-11-30 | 0.5-0.6 | The doctor uses documented Phase 1 port defaults when `docker/.env` does not yet exist; when present it reads port settings from that file. | The plan creates `.env` in Phase 1, but requires a working doctor in Phase 0. | Implementation prerequisite |
| 2026-11-30 | V0.2 | Check attributes on the existing `scripts/doctor.sh`, rather than the Phase 1 `scripts/up.sh`. | `up.sh` does not exist until Phase 1. | Implementation prerequisite |
| 2026-11-30 | 0.6 | Run Maven's version check with `MSYS_NO_PATHCONV` unset just for that process. | Git Bash's Maven launcher failed to find its Java main class when path conversion was globally disabled; Docker invocations still retain the setting. | Verified local compatibility |
| 2026-11-30 | 0.5 | Defer container-name constants until Phase 1 establishes actual service names; `compose()` fixes the project name to `sentinel`. | Phase 0 has no containers or consumers for these constants; inventing names before the Compose definition would cause drift. | Implementation prerequisite |
| 2026-11-30 | 0.6, section 9 | Add `CONSOLE_PORT` to the planned `.env`; derive the second feed port from `FEED_PORT_BASE + 1`. | The preflight must check all planned host ports using the same configuration names as Phase 1 and the Phase 8 service runner. | Implementation prerequisite |
| 2026-11-30 | 0.5 | `compose()` switches to the repo root and passes relative file paths. | With Git Bash path conversion disabled, native Docker cannot use Git Bash's `/d/...` absolute paths; the helper test verifies the relative arguments and working directory. Real Compose integration remains a Phase 1 gate. | Implementation prerequisite |
| 2026-11-30 | 1.5 | Use the Oracle image's `createAppUser` helper in an initialization shell script instead of hard-coding a SQL user creation script. PostgreSQL uses an initialization shell script with `psql` variables. | Image inspection confirms `createAppUser` grants `DB_DEVELOPER_ROLE` and a quota; using the same helper for both users preserves equal privileges and configured credentials. | Implementation prerequisite |
| 2026-11-30 | 1.8, V1.7, V1.10, V1.12 | Reset requires an explicit `--confirm` argument and verifies volume ownership. The reset and synthetic cleanup were performed after user approval. | Reset permanently deletes persisted Sentinel volumes; starting a phase does not consent to data deletion. | User approved Phase 1 reset and synthetic cleanup |
| 2026-11-30 | V1.4-V1.5 | One synthetic topic, `sentinel.phase1.persist`, tests both host delivery and restart persistence; it was removed during the approved reset. | Identical host delivery and end-offset assertions avoid a redundant topic. | Implementation verification |
| 2026-11-30 | 1.7 | Require GNU `timeout`; the readiness deadline starts after Compose completes startup. | Prevent a blocked readiness command from exceeding the configured deadline; Compose's own service startup is outside that deadline. | Implementation prerequisite |
| 2026-12-01 | 2.5, V2.2, V2.5 | Any destructive reset or deletion of existing Sentinel state requires explicit confirmation; live verification must not assume Phase 1's approval applies to new state. | The current task may encounter state created after Phase 1. | Safety requirement |
| 2026-12-01 | 2.4-2.5 | Both destructive commands require `--confirm`; fast reset rejects unsupported Oracle object types instead of silently leaving them behind. | Avoid accidental data loss and falsely reporting a complete purge. | User approved Phase 2 verification |
| 2026-12-01 | 2.2, 2.6 | Topic deletion/recreation helpers reside in `reset_fast.py`; scorer compares `eventKey` as well as pack fields and exits 2 when the pack disagrees. | Cohesive reset ownership and explicit detection of the pack scorer's narrower comparison. | Implementation prerequisite |
| 2026-12-01 | V2.4 | Kafka CLI consumed the final three scratch records. | A second kafka-python-ng consumer on Python 3.15 failed with an invalid file descriptor during group joining; the CLI provided the required independent lag check. | Observed Windows compatibility issue |
| 2026-12-01 | 3.6-3.7 | Interim idempotency and volume checks consume explicit CSV/JSON inputs; database snapshot and volume export wiring remain open. | Avoid implying that file-based synthetic verification proves a live store integration. | Implementation sequencing |
| 2026-12-01 | V3.6 | Use approved, explicitly named test fixtures in the existing `sentinel_dual` schemas for both engines; fixture DDL is maintained in the opt-in pytest rather than separate SQL files. | Avoid creating or removing objects in the main schema or resetting volumes; these fixtures are not the real store schema. | User approved exact fixture cleanup and temporary engine switch |
| 2026-12-01 | V3.7 | Golden runner verification requires `--allow-skip` because store-owned AT-9 fixtures are absent. The unmodified no-skip zero-exit criterion is not met; Phase 3 remains DOING rather than claiming the gate passed. | The runner intentionally treats missing AT-9 inputs as nonzero without explicit skip permission. | Pending gate resolution |
| 2026-12-09 | V3.7 | User approved a stand-alone gate: golden AT-1 to AT-6 must pass with `--allow-skip` and AT-9 reported SKIP; the same run without the flag must exit nonzero. Mutation and missing-input checks still apply. Real AT-9 remains IG-8 and is not passed. | Store query integration and fixtures are not yet compatible with the platform checker; Phase 4's mock implementation does not require them. | User approved 2026-12-09 |
| 2026-12-09 | Resume preflight | `doctor.sh` reports the Docker daemon unavailable. Reuse recorded Phase 3 live database evidence and run Phase 3 golden and Phase 4 mock tests without Docker; do not claim new live database verification. | Neither approved stand-alone verification nor the Hospital mock requires Docker; no existing container is started, stopped or removed. | Implementation prerequisite |
| 2026-12-09 | 4.1-4.4 | Implement provisional case-detail, pagination, full-payload update and directory-load request shapes as documented in LLD 10.1 and README; exact API remains unconfirmed. | The Hospital OpenAPI is unavailable; the test server exercises these assumptions without claiming compatibility. | Implementation prerequisite; IG-3 remains blocked |
| 2026-12-10 | V6.7 | JaCoCo checks utility classes at 80% and excludes `SharedContainers` and `Db` because they start Docker resources. | Container lifecycle adapters are verified separately by V6.4-V6.6 rather than unit mocked; Docker smoke is blocked in this environment. | Implementation prerequisite; container gates remain blocked |
| 2026-12-09 | Phase 5 preflight | `doctor.sh` reports the Docker daemon unavailable. Proceed with standalone Playwright and shell verification without starting or changing Docker resources; real data preparation remains unverified. | The mock header self-test, type-check and skipped console spec do not require Docker. | Implementation prerequisite; IG-5 remains blocked |
| 2026-12-09 | 5.3, 5.5 | Console locators and audit labels are provisional until checked against the real console. Require explicit `--confirm` before the preparation script invokes the destructive fast reset; do not run it against live data during standalone verification. | The console contract is not yet available; fast reset removes existing Sentinel state and requires separate consent. | Safety requirement; IG-5 remains blocked |

---

## 13. Definition of done (LLD section 17) mapped to this plan

| LLD line | Verified by |
|---|---|
| `./scripts/up.sh` gives a clean, ready stack in under 5 minutes and exits 0 only when everything is ready | V1.3, V1.12, V10.2 |
| `./scripts/reset-fast.sh` empties the system without restarting containers | V2.5 |
| `./scorer/run_acceptance.sh` runs AT-1 to AT-6 and AT-9, exits non-zero on failure, readable report | V3.7 (golden data), gates IG-2 to IG-4, IG-6, IG-8 (real data) |
| AT-7 and AT-8 run from a script and write a report with honest numbers and machine details | V9.1 to V9.4, V8.2, V8.3; real runs at IG-7 |
| AT-10 runs in CI with traces on failure | V5.3, V5.4; real run at IG-5 |
| Every repo can start a Kafka and database test container through `sentinel-test-support` | V6.4 to V6.6 |
| `docs/runbook.md` lets a new team member run everything in one page | V10.1 |
| Scripts and scorer have their own tests (at least one per check, tiny inputs) | V2.7, V3.8, V4.4, V6.7, V8.3 |

Additional platform-specific done criteria from this plan:
- The stack contains and uses its own Kafka server and touches nothing belonging to other projects (V1.3, V1.11, V10.4).
- Delivery of published messages is always verified (V2.2, V2.3).

---

## 14. Risks specific to execution

| ID | Risk | Mitigation |
|---|---|---|
| X1 | Docker has 7.7 GB, below the 8 GB comfortable level; Oracle plus Kafka plus tests may swap | `doctor.sh` warns; Testcontainers Oracle only with the stack stopped; PostgreSQL profile available |
| X2 | The first Oracle start takes 1 to 2 minutes and may exceed a short wait | `STACK_WAIT_TIMEOUT_SEC=300`; V1.12 measures it |
| X3 | Another project's container is started and takes a port (for example the stopped `compassionate_driscoll` on 8085, or a local service on 5432) | Preflight names the conflict before anything starts; ports are configurable in `.env` |
| X4 | Git Bash path conversion silently breaks `docker exec` paths | `MSYS_NO_PATHCONV=1` in `common.sh` (D-P6); V1.3 exercises it |
| X5 | CRLF in shell or SQL files breaks containers | `.gitattributes` (task 0.2), V0.2 |
| X6 | Python 3.15 is very new; a dependency may lack a wheel later | Versions pinned from a verified install; CI uses the same pins; record a deviation if a pin must move |
| X7 | Hospital endpoints and Testcontainers class names are assumptions | Adapter (D-P14); confirmation task 6.4; gates IG-3 |
| X8 | `compose` override profile trick may not behave as expected | V1.1 checks it first and defines the fallback |
| X9 | Kafka named volume permissions (container user is not root) | V1.5 checks restart; fix recorded as a deviation |
| X10 | Passing checks on golden data could hide integration problems | Integration gates (section 8) are explicit and blocked, never silently treated as done |
