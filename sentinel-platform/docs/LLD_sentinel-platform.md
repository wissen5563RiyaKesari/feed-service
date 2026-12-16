# Low-Level Design: `sentinel-platform`

Component LLD for Project Sentinel. Covers **C1 Local platform** and **C14 Test harness** from the HLD.

| Item | Value |
|---|---|
| Repo | `sentinel-platform` |
| Owners | D1 (compose, topics, CI, resilience) and D5 (end-to-end tests); with 4 developers, D1 owns all of it with help from D4 on the Hospital-driving script. The labels D1 to D5 are not defined in the BRD or HLD. In BRD roles: D1 and D5 map to QA (Testcontainers, Playwright, volume, resilience, daily scoring) plus the Architect (setup); D3 is Java dev 2 (store); D4 is Java dev 1 (Hospital). **To confirm** |
| Estimate | 38 hours (section 15) |
| Depends on | Mock data pack (`sentinel-mock-data-pack.zip`); the other repos only at run time |
| Status | Draft v1. Items marked **to confirm** need a decision from the practice lead or another repo owner |

---

## 1. Purpose and scope

`sentinel-platform` is the repo every other repo leans on. It does two jobs:

1. **Run the world around the services.** One command starts Kafka, the database, the topic set, Kafka UI and the mail inbox, and a few scripts feed data in and reset everything.
2. **Prove the system works.** It holds the scoring tools, the acceptance-test runners (AT-1 to AT-10), the end-to-end tests, the resilience and volume tests, and the CI pipeline that runs them.

**In scope:** Docker Compose stack, topic creation, helper scripts, test data handling, outcome export contract, scorer suite, acceptance runbook, Testcontainers conventions, Playwright setup, CI pipeline.

**Out of scope:** any business logic (validator, workflow, Hospital), the database schema itself (owned by `sentinel-store`), the console code (owned by `sentinel-console`), cloud or production deployment, and security hardening.

## 2. Interfaces with other repos

| Counterpart | What platform provides | What platform needs from them |
|---|---|---|
| `sentinel-feed-service` | Kafka bootstrap `localhost:9092`, five topics, DB connection, SMTP host | Runnable jar; Micrometer counters on `/actuator/metrics`; Spring profile `local` |
| `sentinel-store` | Oracle (or PostgreSQL) container, database user `sentinel` | Liquibase changelog; **view `V_OUTCOME_EXPORT`** (section 7); `OUTCOME_LOG.CREATED_TS` column |
| `sentinel-hospital-service` | Mailpit for alerts, Kafka, DB | REST API as per OpenAPI (section 10, AT-4); a way to load the late users |
| `sentinel-console` | Base URL for Playwright, running stack | Angular dev or production build served on a known port (default `4200`) |
| `sentinel-converter` | Topics, dual-run profile settings | A command that publishes converter output to Kafka |
| `sentinel-contract` | Nothing at run time | JSON Schema file path, used by the fixture tool |

## 3. Repo structure

```
sentinel-platform/
├── docker/
│   ├── docker-compose.yml          # core stack (Kafka, Kafka UI, DB, Mailpit)
│   ├── docker-compose.postgres.yml # override: PostgreSQL 16 instead of Oracle
│   ├── .env                        # image versions, ports, passwords (local only)
│   └── init/                       # topic creation script, DB init SQL
├── scripts/
│   ├── up.sh  down.sh  reset.sh  reset-fast.sh
│   ├── wait-for-stack.sh
│   ├── publish-all.sh  publish-volume.sh
│   ├── run-services.sh             # starts built jars for system tests
│   ├── lag.sh  mail-clear.sh
│   └── dual-run.sh
├── data/                           # the unzipped mock pack (see section 6)
│   └── .gitignore                  # ignores generated volume file and exports
├── scorer/
│   ├── export_db.py                # DB to CSV exports
│   ├── check_outcomes.py           # wrapper over the pack's scorer (AT-1)
│   ├── check_state.py              # AT-2, AT-4
│   ├── check_hospital.py           # AT-3, AT-4
│   ├── check_dual_run.py           # AT-5
│   ├── check_idempotency.py        # AT-6
│   ├── check_volume.py             # AT-7
│   ├── check_queries.py            # AT-9
│   ├── work_hospital.py            # drives the Hospital API for AT-4
│   └── run_acceptance.sh           # runs the above in order, prints a table
├── fixtures/
│   ├── extract_fixture.py          # slice one scenario out of the pack
│   └── scenarios/                  # committed small JSONL files + expected rows
├── tests/                          # Maven module: Testcontainers stack smoke, resilience (AT-8)
├── e2e/                            # Playwright (TypeScript): console end to end (AT-10)
├── ci/                             # pipeline definition and quality-gate config
└── docs/
    └── runbook.md                  # one-page "how to run everything"
```

Python is used for scripts and the scorer because the pack's tools are Python (`kafka-python-ng`), so the whole team can run them without a build. Pin versions in `scorer/requirements.txt`.

## 4. Local stack design (C1)

### 4.1 Services

| Service | Image (pinned) | Ports | Readiness | Notes |
|---|---|---|---|---|
| `kafka` | `apache/kafka:3.7.0` | 9092 (host, `HOST`), 29092 (inside Docker network, `INTERNAL`) | Healthcheck: broker API versions call (section 4.2) | KRaft, single node, auto-create topics off |
| `kafka-init` | `apache/kafka:3.7.0` | none | Exits 0 when all five topics exist | Runs once, waits for Kafka health instead of `sleep 10` |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | 8085 | HTTP 200 on `/` | Consumer lag and message browser |
| `oracle` | `gvenzl/oracle-free:23.5-slim` | 1521 | Image's `healthcheck.sh` | App user `sentinel`; first start takes 1 to 2 minutes |
| `postgres` (override file) | `postgres:16` | 5433 (configurable) | `pg_isready` | Fallback when Oracle will not run; SQL must stay portable |
| `mailpit` | `axllent/mailpit:v1.20` | 8025 (UI and API), 1025 (SMTP) | HTTP 200 on `:8025` | Alert e-mails land here |

Versions live in `docker/.env` so one edit updates the stack.

### 4.2 Kafka listeners (important)

The host-facing Kafka port is **`9092`**, as in the HLD. Containers on the Docker network (`kafka-init`, `kafka-ui`) use a separate internal listener on `kafka:29092`, so the broker does not advertise an address that points back at the container itself.

The pack's original compose had these the other way round (host `29092`, internal `9092`, `sleep 10` in `kafka-init`). The pack's `docker-compose.yml`, `README.md` and `tools/publish.py` were changed to the layout below and verified: `kafka-init` created the five topics, and `publish.py` delivered all 18 alert messages from the host.

Notes from that check:
- `kafka-init` and `kafka-ui` wait on the Kafka healthcheck (`depends_on: kafka: condition: service_healthy`) instead of `sleep 10`.
- The host listener advertises **`127.0.0.1:9092`**, not `localhost`. On Windows, `localhost` resolves to IPv6 `::1` first, Docker publishes only on `127.0.0.1`, and kafka-python does not fall back, so `publish.py` printed "published N" while no message arrived. Java clients (Spring Kafka) may still use `localhost:9092`.
- `publish.py` prints "published N" even when delivery failed (it never checks the send results). The `publish-all.sh` wrapper must verify end offsets (for example with `kafka-get-offsets.sh`) after each publish instead of trusting that line.
- Inside the container, `localhost:9092` is the host listener, which is fine for the healthcheck and for `docker exec ... kafka-topics.sh --bootstrap-server localhost:9092 --list`.

```yaml
kafka:
  image: apache/kafka:3.7.0
  container_name: sentinel-kafka
  ports: ["127.0.0.1:9092:9092"]
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_LISTENERS: HOST://:9092,INTERNAL://:29092,CONTROLLER://:9093
    KAFKA_ADVERTISED_LISTENERS: HOST://127.0.0.1:9092,INTERNAL://kafka:29092
    KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,HOST:PLAINTEXT
    KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
  healthcheck:
    test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 > /dev/null 2>&1"]
    interval: 5s
    retries: 20
```

This block is exactly what was run. Platform's own `docker/docker-compose.yml` should start from it; adding `KAFKA_TRANSACTION_STATE_LOG_*` and `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` is optional and untested.

### 4.3 Topics

| Topic | Partitions | Replication | Purpose |
|---|---|---|---|
| `sentinel.feed.sign` | 3 | 1 | M-SIGN: PNL_SIGNOFF and TRADE_AMEND |
| `sentinel.feed.alert` | 3 | 1 | M-ALERT: COMMS_ALERT |
| `sentinel.feed.breach` | 3 | 1 | M-BREACH: MANDATE_BREACH |
| `sentinel.feed.retry` | 3 | 1 | Transient failures waiting to retry |
| `sentinel.feed.dlq` | 3 | 1 | Parked failures with error sidecar |

Creation is idempotent (`--if-not-exists`). The implementation currently applies
the optional `.dual` suffix to all five topics, including retry and DLQ, to
isolate dual-run traffic; this extends HLD Q6's three feed topics and remains
subject to owner confirmation (implementation plan OI-3).

### 4.4 Database

| Setting | Oracle | PostgreSQL fallback |
|---|---|---|
| JDBC URL | `jdbc:oracle:thin:@//localhost:1521/FREEPDB1` | `jdbc:postgresql://localhost:5433/sentinel` (configurable) |
| User and password | `sentinel` / `sentinel` | `sentinel` / `sentinel` |
| Admin | `system` / `sentinel_admin` (the pack sets `ORACLE_PASSWORD: sentinel_admin`; `sentinel_admin` is a password, not a user) | `postgres` |
| Schema for Kafka path | `sentinel` | `sentinel` |
| Schema for dual run | `sentinel_dual` (separate user) | `sentinel_dual` |

Liquibase in `sentinel-store` creates all tables. Platform only provides the empty
database and a second user for the dual run. Oracle initializes both users with
the image's `createAppUser` helper; PostgreSQL initializes roles and schemas in
`docker/init/postgres/01-create-roles-and-schemas.sh`.

### 4.5 Startup sequence

```mermaid
sequenceDiagram
    participant Dev as Developer
    participant Up as scripts/up.sh
    participant DC as docker compose
    participant K as kafka
    participant KI as kafka-init
    participant O as oracle
    participant W as wait-for-stack.sh
    Dev->>Up: ./scripts/up.sh
    Up->>DC: up -d
    DC->>K: start
    DC->>O: start
    DC->>DC: start mailpit and kafka-ui
    K-->>KI: healthy
    KI->>K: create 5 topics (if missing)
    KI-->>DC: exit 0
    O-->>W: healthcheck passes (1 to 2 min)
    Up->>W: poll until ready
    W-->>Dev: stack ready: Kafka, 5 topics, DB, Mailpit
```

`wait-for-stack.sh` succeeds only when all of these are true: broker answers, five topics exist, DB accepts a connection as `sentinel`, Mailpit and Kafka UI answer HTTP 200. It exits non-zero after a timeout (default 300 s, configurable).

### 4.6 Resource sizing

| Resource | Minimum | Comfortable |
|---|---|---|
| Docker memory | 6 GB | 8 GB |
| CPU cores | 4 | 6 or more |
| Disk | 10 GB | 20 GB |

Oracle Free slim is the heaviest part. If it will not start (memory, or an ARM machine without a working image), run `scripts/down.sh` and then `scripts/up.sh --postgres`, and note it in the demo.

### 4.7 Endpoints other repos use

| Item | Value from the host |
|---|---|
| Kafka bootstrap | `localhost:9092` (Python tools: `127.0.0.1:9092`, see 4.2) |
| Kafka UI | `http://localhost:8085` |
| Database | See 4.4 |
| SMTP | `localhost:1025` |
| Mailpit UI and API | `http://localhost:8025` |

These go into each repo's `application-local.yml`. No timeout, backoff or batch size is hard-coded in platform scripts; they come from `.env` or flags.

## 5. Scripts

| Script | What it does | Key options | Exit codes |
|---|---|---|---|
| `up.sh` | Starts the stack and waits until ready | `--postgres`, `--timeout` | 0 ready, 1 timeout |
| `down.sh` | Stops containers, keeps named Kafka and database volumes | | 0 |
| `reset.sh` | Full reset: deletes all Sentinel Kafka and database volumes, then restarts; validates volume ownership | `--confirm` required; `--postgres` selects PostgreSQL | 0, 1, 2 |
| `reset-fast.sh` | Destructively resets without restarting containers: deletes consumer groups and recreates the five feed topics, purges supported Oracle objects or recreates the PostgreSQL app schema, clears the archive and Mailpit, and runs the optional `POST_RESET_CMD` hook. Liquibase and directory reload require a configured hook or manual action. | `--confirm` required; `--dual` also purges `sentinel_dual` and removes dual topics; `--force` bypasses live PID-file checks | 0, 1, 2 |
| `wait-for-stack.sh` | Readiness check (section 4.5), bounded using GNU `timeout` after Compose startup | `--timeout`, `--engine oracle\|postgres` | 0, 1, 2 |
| `publish-all.sh` | Publishes the three pack files in order with `tools/publish.py` | `--rate` (default 10 msg/s), `--only <topic>` | 0, non-zero if any publish fails |
| `publish-volume.sh` | Runs `gen_volume.py` then publishes with `--rate 0` | `--records` (default 50000), `--batch` (default 500), `--rate` | 0, 1 |
| `run-services.sh` | Starts the feed service and Hospital service from built jars with the `local` profile | `--instances N` (default 1; use 2 for ordering tests) | 0, 1 |
| `lag.sh` | Prints consumer lag per group via `kafka-consumer-groups.sh` inside the container | `--group` | 0 |
| `mail-clear.sh` | Deletes all messages in Mailpit via its API | `--confirm` required | 0, nonzero |
| `dual-run.sh` | Runs the converter and the pipeline in dual-run mode | `--day` | 0, 1 |

Bash scripts run on macOS, Linux and Windows through WSL2 or Git Bash. Anything beyond starting processes lives in Python for portability.

**Publishing rules inherited from the pack's `publish.py`:**
- One line equals one message, keyed by the first record's `eventKey`.
- A line that is not valid JSON is sent as-is with the key `poison`; that is the deliberate poison message.
- Headers `sourceSystem` and `contractVersion` are set from the envelope when parseable.
- `acks=all`, `linger_ms=5`. The default bootstrap is `127.0.0.1:9092`; scripts pass `--bootstrap 127.0.0.1:$KAFKA_HOST_PORT`. At the default rate of 10 messages per second, the 60-message feed takes about 6 seconds; the 100-message volume file needs `--rate 0`.
- `publish.py` sends one file to one topic, so `publish-all.sh` runs it three times. Run it with `py` on this Windows machine (`python` is the Microsoft Store stub).

## 6. Test data handling

| Item | Rule |
|---|---|
| Pack location | Unzip to `data/` (keep the pack's folder names: `contract/`, `reference/`, `legacy/`, `kafka/`, `expected/`, `tools/`) |
| In version control | Commit the pack, since it is small and fictional, except the generated volume file |
| Ignored | `data/kafka/volume.trade_amend.jsonl` (about 100 messages of 500 records), all CSV exports under `out/` |
| Working directory | Run the pack tools from `data/`, because `gen_volume.py` reads `reference/directory_users.csv` by relative path |
| Reproducibility | `gen_volume.py` uses a fixed random seed, so the same file is produced every time |

**Scenario fixtures.** Small, fast integration tests in the other repos should not need the whole pack. `fixtures/extract_fixture.py` slices one scenario out of it:

```
python fixtures/extract_fixture.py --message LEDGERONE-20261104-900003 --topic sentinel.feed.sign \
    --out fixtures/scenarios/model_workflow_mismatch
# writes model_workflow_mismatch.jsonl and model_workflow_mismatch.expected.csv
```

For scenarios that need history (stale, closed, create-existing), the tool takes `--with-history <eventKey>` and includes the earlier messages that created the event. The `.expected.csv` holds only the matching rows from `expected_outcomes.csv`.

Starter set of scenarios to commit:

| Fixture | Message or event | Expected outcome |
|---|---|---|
| `unparseable_line` | The unparseable line on the alert feed (messageId `UNPARSEABLE`) | `REJECT_ENVELOPE` / `ENV_NOT_JSON` |
| `wrong_record_count` | `LIMITGUARD-20261104-900001` | `REJECT_ENVELOPE` / `ENV_INVALID` |
| `contract_unsupported` | `WATCHTOWER-20261104-900002` | `REJECT_ENVELOPE` / `CONTRACT_UNSUPPORTED` |
| `model_workflow_mismatch` | `LEDGERONE-20261104-900003` | `REJECT_ENVELOPE` / `MODEL_WORKFLOW_MISMATCH` |
| `duplicate_delivery` | `TRADEFIX-20261102-000003` published twice | `DUPLICATE_DELIVERY_IGNORED` on the second |
| `stale_update` | `TF-45990028` in `TRADEFIX-20261104-000018` | `STALE_IGNORED` |
| `create_existing` | `LO-G1466-20261102` in `LEDGERONE-20261104-000008` | `CREATE_EXISTING_IGNORED` |
| `event_closed` | `WT-300102` | `REJECT_BUSINESS_RULE` / `EVENT_CLOSED` |
| `no_open_event` | `TF-99999999` | `REJECT_BUSINESS_RULE` / `NO_OPEN_EVENT` |
| `duplicate_key` | `WT-300179` in `WATCHTOWER-20261103-000005` | `REJECT_VALIDATION` / `DUP_KEY_IN_MESSAGE` |
| `over_long_key` | `TF-45991804-XXXX…` | `REJECT_VALIDATION` / `SCHEMA_LENGTH:common.eventKey` |
| `referential_wait` | Any `UNKNOWN_UID:ownerUid` record | `REFERENTIAL_WAIT` |
| `protected_field` | Any `PROTECTED_FIELD_IGNORED:isTechnical` record | `ACCEPTED_UPDATE` with reason code |

Exact reason codes come from the pack's `expected_outcomes.csv`; the extractor copies them rather than retyping them.

## 7. Outcome export contract

The scorer reads outcomes from the database through one view. `sentinel-store` (D3) owns it; platform consumes it.

**View `V_OUTCOME_EXPORT`**, one row per outcome in `OUTCOME_LOG`:

| Column | Content |
|---|---|
| `messageId` | The envelope's messageId, or the literal `UNPARSEABLE` for the unparseable line |
| `recordIndex` | Zero-based index as text, or `*` for a whole-message outcome |
| `eventKey` | The record's key; empty for whole-message outcomes with no key |
| `outcome` | One of the ten outcome names in the manifest |
| `reasonCode` | Reason code, empty when none; accepted rows may carry one (for example `PROTECTED_FIELD_IGNORED:isTechnical`) |
| `createdTs` | When the outcome was recorded (used by AT-6 and AT-7; not exported to the scorer) |

`scorer/export_db.py` writes the first five columns to `out/outcomes.csv` with a header row. The pack's scorer compares on exactly (`messageId`, `recordIndex`) and then `outcome` and `reasonCode`. It also counts any exported row whose key is not in the manifest as an "unexpected row", and the wrapper treats that as a failure. Hospital replays create new `OUTCOME_LOG` rows under replay messageIds (`<original>-REPLAY-<caseId>-<attempt>`), so **export for AT-1 before any Hospital work**, or filter those ids out.

Snapshot and volume exports also require the view's `createdTs` and one
view row per `OUTCOME_LOG` row. Timestamps must be timezone-aware; Oracle
timestamps are converted to UTC in SQL. These assumptions must be confirmed
against the real store schema (IG-1).

Other exports use these queries (owned by D3, same names). In `V_HOSPITAL_EXPORT`, `recordIndex` is `*` for whole-message cases (the unparseable line uses messageId `UNPARSEABLE`), and `replayOutcome` is empty for discarded cases, as in `expected_hospital_cases.csv`:

| View | Columns | Used by |
|---|---|---|
| `V_STATE_EXPORT` | `eventKey, workflowCode, status, closed, versions, lastModified` (closed as `True` or `False`) | AT-2, AT-4, AT-5 |
| `V_HOSPITAL_EXPORT` | `messageId, recordIndex, eventKey, failureClass, reasonCode, caseState, replayOutcome` | AT-3, AT-4 |

## 8. Scorer suite

### 8.1 Data flow

```mermaid
flowchart LR
    S[Running services<br/>+ database] -->|export_db.py| E[out/*.csv]
    X[data/expected/*.csv] --> C[check_*.py]
    E --> C
    C --> R[report: PASS or FAIL per AT]
    R --> CI[CI exit code<br/>team channel post]
```

### 8.2 Checks

| Script | AT | Compares | Key | Pass when |
|---|---|---|---|---|
| `check_outcomes.py` | AT-1 | `out/outcomes.csv` vs `expected_outcomes.csv` | (`messageId`, `recordIndex`) | 1,205 of 1,205 match, 0 mismatches, 0 unexpected rows |
| `check_state.py --stage initial` | AT-2 | `V_STATE_EXPORT` vs `expected_final_state_initial.csv` | `eventKey` | 619 events; all of `workflowCode, status, closed, versions, lastModified` equal |
| `check_hospital.py --stage opened` | AT-3 | `V_HOSPITAL_EXPORT` vs `expected_hospital_cases.csv` | (`messageId`, `recordIndex`) | 37 cases; `failureClass` and `reasonCode` equal; no extra cases |
| `check_hospital.py --stage worked` and `check_state.py --stage after` | AT-4 | Case end states and replay outcomes; state vs `expected_final_state_after_hospital.csv` | as above | 26 `REPLAYED` with the expected replay outcome, 11 `DISCARDED`, 645 events matching |
| `check_dual_run.py` | AT-5 | `sentinel_dual` state vs Kafka-path state, before the Hospital | `eventKey` | Differences equal the 27 rows of `expected_dual_run_differences.csv` on (`eventKey`, `legacyStatus`, `kafkaStatus`) |
| `check_idempotency.py` | AT-6 | Counts before and after republishing | table counts | Section 8.4 |
| `check_volume.py` | AT-7 | Volume outcomes and timing | `messageId LIKE 'TRADEFIX-VOL-%'` | Section 8.5 |
| `check_queries.py` | AT-9 | The six queries from the brief, run against loaded data | | Each result equals a stored expected result (D3 supplies the expected results from the reference loaded data) |

The pack's own `check_outcomes.py` prints a summary line but **always exits 0**. The wrapper in `scorer/` runs it with `PYTHONIOENCODING=utf-8` (the line contains a `·`), takes the last non-empty line, matches it with a tolerant regex such as `(\d+)/(\d+) match\D+(\d+) mismatches\D+(\d+) unexpected`, and exits non-zero unless B and X are both 0 and N equals M.

For AT-5, compare on status, closed and `lastModified`, not on `versions`, because legacy files collapse intermediate versions (HLD 11.3).

### 8.3 Report format

`run_acceptance.sh` prints a table and writes `out/report.md`:

```
AT-1  outcomes vs manifest        PASS   1205/1205
AT-2  workflow state initial      PASS   619 events
AT-3  Hospital cases opened       FAIL   36/37 (missing: TRADEFIX-20261103-000008#9)
...
```

The same file is posted to the team channel each evening, as the brief asks. On failure, the first 25 differences are printed (the same cap as the pack's scorer) and the full list goes to `out/diff_<check>.csv`.

### 8.4 Idempotency check (AT-6)

1. After AT-1 to AT-4 have finished, record a snapshot: row counts of `FACT_FEED_RECORD`, `CONTROL_EVENT` (and the sum of `versions`), `HOSPITAL_CASE`, `HOSPITAL_CASE_EVENT`, `OUTCOME_LOG`, plus the highest `OUTCOME_LOG.createdTs`.
2. Run `publish-all.sh` again with the same three files.
3. Wait until lag is zero on all groups (`lag.sh`).
4. Compare.

**Pass when:** fact rows, `CONTROL_EVENT` rows and versions, Hospital cases and case events are unchanged; every new `OUTCOME_LOG` row is `DUPLICATE_DELIVERY_IGNORED`.

The platform exposes `check_idempotency.py --snapshot <file>` and
`--compare <file>` in addition to saved-file comparison. Comparison exports
rows strictly newer than the baseline timestamp and checks the exported count
against the change in `OUTCOME_LOG`; equal-timestamp additions cannot be
silently accepted. A baseline snapshot cannot be overwritten by comparison.
The runner consumes separately saved before/after snapshots and new outcomes.

**Known conflict to resolve (to confirm).** HLD 12.1 suggests *not* storing a messageId for messages that fail checks 1 to 3, so that a corrected whole message could be re-sent. AT-6 contradicts that. On a second publish, the four envelope-level failures (including the unparseable line, which has no id) would be evaluated again and open **new Hospital cases**, which fails "no new rows or cases". Either record every messageId at the point the message is first seen, and key the unparseable line on a hash of its raw bytes, or accept that the scorer treats these four as allowed exceptions. The first option matches the brief; D1 and D2 should decide before the first full score run, and HLD 12.1 should be updated to match.

A second wrinkle: the brief orders check 4 (duplicate messageId) after checks 1 to 3, so even a recorded messageId on a malformed envelope would be rejected again by check 1, 2 or 3 before check 4 runs. To meet AT-6, the known-messageId lookup has to run before checks 1 to 3 for these messages (or a re-sent bad envelope has to be mapped to `DUPLICATE_DELIVERY_IGNORED`). This changes the order the brief states, so raise it with the practice lead as a spec question rather than deciding it silently.

### 8.5 Volume check (AT-7)

1. Reset (`reset-fast.sh`) so counts are clean.
2. Generate and publish: `publish-volume.sh --records 50000 --batch 500` (this writes the publish start time to `out/volume_start.txt`).
3. Poll until 50,000 outcomes exist for `TRADEFIX-VOL-%` messages.
4. Compute elapsed time as the last `createdTs` minus the publish start time.

**Pass when:** exactly 50,000 `ACCEPTED_CREATE`, no other outcome for these messages, elapsed time under 600 seconds (about 83 records per second). Report the actual time, records per second, and the machine (OS, CPU model and cores, RAM, Docker memory limit, database used) in `out/volume_report.md`. The brief asks for honest numbers.

## 9. Test architecture (C14)

### 9.1 Layers

| Layer | Where it lives | Tooling | What it covers | Runs |
|---|---|---|---|---|
| Unit | Each service repo | JUnit 5, Mockito | One class or check at a time | Every commit |
| Component integration | Each service repo | Testcontainers: Kafka, DB, Mailpit | One service against real infrastructure, with scenario fixtures | Every pull request |
| Stack smoke | `tests/` (platform) | Testcontainers or the compose stack | Topics exist, DB reachable, Mailpit receives mail | Every pull request |
| System acceptance | `scorer/` | Bash, Python | AT-1 to AT-7, AT-9 against running services | After merge to main, and evening run |
| Resilience | `tests/` | JUnit 5 plus Docker CLI | AT-8: database outage | Nightly or on demand |
| Console end to end | `e2e/` | Playwright | AT-10 | After merge to main |
| Volume | `scorer/` | `publish-volume.sh`, `check_volume.py` | AT-7 | Nightly or on demand |

### 9.2 Testcontainers conventions

Used inside every service repo for component integration, as the brief requires in CI.

| Dependency | Container |
|---|---|
| Kafka | `org.testcontainers.kafka.KafkaContainer` with `apache/kafka:3.7.0` |
| Oracle | `OracleContainer` with `gvenzl/oracle-free:23.5-slim-faststart` (same version as the compose stack, faststart variant; verify the tag exists) |
| PostgreSQL | `PostgreSQLContainer` with `postgres:16` |
| Mailpit | `GenericContainer` with `axllent/mailpit:v1.20`, ports 1025 and 8025 |

Rules:
- **Share containers across tests in a JVM** with a singleton holder (start once, never stop explicitly; Ryuk cleans up), so a suite pays Oracle's startup once.
- **Isolate data, not containers.** Each test class uses a fresh topic name suffix and truncates tables, or uses a fresh schema through Liquibase.
- **Same images as local.** Image tags come from one shared constant file, so local stack and tests do not drift apart.
- **Database choice by profile.** Default Oracle; `-Pdb=postgres` switches to PostgreSQL, for CI runners that cannot run Oracle.
- **No sleeps.** Use Awaitility with a timeout from configuration.

Platform publishes a small test-support module (`sentinel-test-support`, in `tests/support`) with the singleton holder, image constants, and helpers to load a scenario fixture and publish it, so every repo does not rewrite this.

### 9.3 Playwright (AT-10)

| Setting | Value |
|---|---|
| Language | TypeScript |
| Base URL | `http://localhost:4200` (console) |
| Identity | Header `X-User: <triage user>`; a second user outside the TRIAGE group to prove actions are refused |
| Data | `reset-fast.sh`, then `publish-all.sh`, then a wait for lag zero |
| Spec | Find a case by event key; open it; start review; edit the payload; replay; check it reaches `REPLAYED`; discard another with a reason; check every step appears in the audit trail |
| Evidence | Trace and screenshot on failure, uploaded as CI artifacts |

Locators use roles and labels, which also checks the accessibility requirement (keyboard use, labelled controls).

The Phase 5 spec's accessible names, payload editor and audit labels are
**provisional**, not an agreed console contract; reconcile them at IG-5.
It uses two pack event keys, changes case state, and requires distinct
`TRIAGE_USER` and `NON_TRIAGE_USER`. An unreachable console skips the spec;
other failures do not count as a skip. The preparation script requires
`--confirm` because the fast reset is destructive and must not run as an
automatic Playwright setup.

## 10. Acceptance runbook

Run in this order from a fresh stack. Times are rough on a laptop.

```mermaid
flowchart TD
    A[reset.sh, run-services.sh] --> B[publish-all.sh]
    B --> C[AT-1 outcomes, AT-2 state, AT-3 cases]
    C --> F[dual-run.sh: AT-5, before any Hospital work]
    F --> D[work_hospital.py]
    D --> E[AT-4 final state]
    E --> G[AT-6 republish]
    G --> H[AT-9 six queries]
    H --> I[reset-fast.sh, AT-7 volume]
    I --> J[reset-fast.sh, AT-8 resilience]
    J --> K[AT-10 Playwright]
```

| AT | Procedure | Automation | Notes |
|---|---|---|---|
| AT-1 | `publish-all.sh`, wait for lag zero, export outcomes, run `check_outcomes.py` | Script | Publish the three files in file order; order across topics does not matter |
| AT-2 | Right after AT-1, run `check_state.py --stage initial` | Script | Must run **before** the Hospital changes anything |
| AT-3 | Right after AT-1, run `check_hospital.py --stage opened` | Script | Expect 37 cases |
| AT-4 | `work_hospital.py` (below), then `check_hospital.py --stage worked` and `check_state.py --stage after` | Script | 645 events at the end |
| AT-5 | `dual-run.sh` writes to `sentinel_dual`; run `check_dual_run.py` **before** AT-4 (as in the diagram above), or against a saved copy of the pre-Hospital state | Script | Needs the converter and a second set of services under the `dual-run` profile (own schema, consumer group and `.dual` topics); compare on status, closed and `lastModified` |
| AT-6 | Section 8.4 | Script | After AT-4 so Hospital data is included |
| AT-7 | Section 8.5 | Script | Reset first; report the time and the machine |
| AT-8 | Section 11 | JUnit and Docker CLI | Needs a feed slow enough to span the outage |
| AT-9 | `check_queries.py` on the loaded data | Script | D3 provides the expected results |
| AT-10 | `npx playwright test` in `e2e/` | Playwright | Needs fresh Hospital cases (reset and publish first) |

### 10.1 Driving the Hospital (AT-4)

`work_hospital.py` reads `expected_hospital_cases.csv` and calls the Hospital REST API. The manifest columns it uses: `operatorAction`, `fieldToFix`, `correctedValue`, `expectedCaseState`, `expectedReplayOutcome`.

```
1. load late users:  once, before any LOAD_LATE_USERS_THEN_REPLAY case
                     (reference/directory_users_late.csv, 8 people; 6 cases wait on them)
2. for each row in the manifest:
     EDIT_THEN_REPLAY            → take case → start review → edit field → replay
     LOAD_LATE_USERS_THEN_REPLAY → nothing (auto-replay after step 1); poll until REPLAYED
     DISCARD_WITH_REASON         → start review → discard with a reason (10+ characters)
3. poll until every case is in expectedCaseState; compare replay outcomes
```

**`correctedValue` is a JSON literal.** For example `"u53119"` (with the quotes) is a string and `1500000.0` is a number; parse it with a JSON parser, do not strip quotes by hand. `fieldToFix` is a dotted path into the record (for example `mandatory.ownerUid`).

The endpoints below are **assumptions, to confirm** against the OpenAPI file D4 publishes on day 2:

| Action | Assumed call |
|---|---|
| List cases | `GET /api/cases?state=&source=&q=` |
| Start review | `POST /api/cases/{id}/review` |
| Edit payload | `PUT /api/cases/{id}/payload` (body: full or patched record) |
| Replay | `POST /api/cases/{id}/replay` |
| Discard | `POST /api/cases/{id}/discard` (body: `{ "reason": "…" }`) |
| Load late users | `POST /api/admin/directory/load` or a CLI in `sentinel-store` |

All calls send `X-User` with a TRIAGE user.

The Phase 4 adapter additionally assumes `GET /api/cases?page=N` returns
`{"content": [...], "totalPages": N}`, case detail is available through
`GET /api/cases/{id}` with a `payload` object, edits send the full record,
and directory loading accepts `{"users": [...]}` containing CSV rows.
Polling and request timeouts are configurable CLI options. The driver validates
the manifest before mutations, supports resuming `IN_REVIEW` and `FIXED`
cases, checks terminal replay outcomes, and fails on duplicate case keys.
These API details remain **to confirm** against the real service (IG-3);
mock verification does not establish integration.

## 11. Resilience test (AT-8)

**What the brief says:** stop the database for 30 seconds mid-run; no record is lost; transient cases open only after five failures. Backoff is 2, 5, 10, 20, 40 seconds.

**Method** (Java test in `tests/`, drives Docker through the CLI):

1. `reset-fast.sh`; start the services.
2. Publish a slow feed so the run spans the outage: `publish.py ... --rate 2` on the volume file (100 messages takes about 50 seconds).
3. After about 15 seconds: `docker compose stop oracle`; wait 30 seconds; `docker compose start oracle`; wait for its healthcheck.
4. Wait until lag is zero and no retry or case activity remains (poll counters and `V_OUTCOME_EXPORT`).
5. Assert.

**Assertions**

| Check | Pass when |
|---|---|
| No record lost | Every published record has exactly one terminal outcome, either `ACCEPTED_CREATE` or a `TRANSIENT` Hospital case that has been replayed |
| Cases only after five failures | Every `TRANSIENT` case shows an attempt count of at least five; none with fewer |
| Offsets | Consumer lag returns to zero; no message skipped |
| No duplicates | Fact rows for any record number exactly one per version |

**Timing reality check.** With a 2, 5, 10, 20, 40 second backoff, a record that first fails at time 0 fails again at about 2, 7, 17 and 37 seconds. If the database returns after 30 seconds, that record succeeds on its fifth attempt, and **no case should open**. But `docker compose stop` followed by `start` means the database is *not* ready the moment it is started: Oracle needs time to come up, so the effective outage is longer than 30 seconds and some in-flight records will reach a fifth failure and open a transient case. Both outcomes are legitimate. The test therefore asserts the rules above rather than a fixed case count.

Run two variants:

| Variant | Command | Expected |
|---|---|---|
| A: pure 30 s outage | `docker pause sentinel-oracle`, wait 30 s, `docker unpause` | Records recover, no transient case. A paused container keeps TCP connections open, so JDBC calls hang rather than fail fast; the services' connection and socket timeouts (from `application.yml`) must be shorter than the first backoff step for this variant to be meaningful |
| B: stop and start (as the brief says) | `docker compose stop oracle` … `start oracle` | Recovery, with possibly some transient cases, each with five or more attempts |

**To confirm with the practice lead:** whether "five failures" means five failed attempts (case opens at about 37 seconds) or five retries after the first failure (case opens after about 77 seconds). The test reads the threshold from configuration, so it works either way once decided.

## 12. Ordering test

The brief also requires "per-event order holds with three partitions and two consumer instances running".

1. `run-services.sh --instances 2`.
2. Publish the pack feed three times from scratch (reset between runs).
3. AT-1 and AT-2 must pass every time.

HLD risk R1 applies: messages are keyed by their first record's `eventKey`, so versions of one event in different messages can be processed in parallel. Passing three of three runs does not prove ordering safety, so also keep the single-instance run as the reference score. Record any run-to-run differences in `out/` for the practice lead.

## 13. CI pipeline

```mermaid
flowchart LR
    A[Commit or PR] --> B[Build and unit tests]
    B --> C[Integration tests<br/>Testcontainers]
    C --> D[Quality gate<br/>coverage 80%, Sonar]
    D -->|merge to main| E[Start stack, run services]
    E --> F[Acceptance: AT-1 to AT-6, AT-9]
    F --> G[Playwright AT-10]
    G --> H[Post report]
    H -.nightly.-> I[Volume AT-7]
    H -.nightly.-> J[Resilience AT-8]
```

| Stage | Runs on | Fails the build when |
|---|---|---|
| Build and unit tests | Every commit | Any test fails |
| Integration tests | Every pull request | Any Testcontainers test fails |
| Quality gate | Every pull request | Coverage on new code under 80%, or any Sonar blocker or critical issue |
| System acceptance | Merge to main | Any AT in 1 to 6 or 9 fails, or the checks report unexpected rows |
| Playwright | Merge to main | Any console spec fails (trace saved) |
| Nightly | Schedule | AT-7 over 10 minutes, or AT-8 assertions fail |

**Runner needs:** Docker, 8 GB of RAM for Docker, 4 cores, Java 17, Node (for Angular and Playwright), Python 3.
**Artifacts kept:** `out/report.md`, the diff files, the volume report, Playwright traces, JaCoCo reports.
**Daily rhythm (brief):** the report is posted to the team channel every evening; the first score run is day 5; after the day-8 freeze only fixes go in.

## 14. Configuration

Platform adds no hard-coded values. All of these come from `docker/.env` or flags, with defaults shown:

| Setting | Default |
|---|---|
| `KAFKA_IMAGE` | `apache/kafka:3.7.0` |
| `KAFKA_UI_IMAGE` | `provectuslabs/kafka-ui:v0.7.2` |
| `ORACLE_IMAGE` | `gvenzl/oracle-free:23.5-slim` |
| `POSTGRES_IMAGE` | `postgres:16` |
| `MAILPIT_IMAGE` | `axllent/mailpit:v1.20` |
| `KAFKA_HOST_PORT` / `KAFKA_UI_PORT` | `9092` / `8085` |
| `DB_PORT` | `1521` (Oracle) or `5432` (PostgreSQL) |
| `DB_APP_USER` / `DB_APP_PASSWORD` | `sentinel` / `sentinel` |
| `TOPIC_PARTITIONS` | `3` |
| `STACK_WAIT_TIMEOUT_SEC` | `300` |
| `PUBLISH_RATE` | `10` |
| `VOLUME_RECORDS` / `VOLUME_BATCH` | `50000` / `500` |
| `VOLUME_TARGET_SEC` | `600` |
| `RETRY_FAILURE_THRESHOLD` | `5` (for the AT-8 assertion) |

## 15. Task breakdown and estimate

| # | Task | Hours | When |
|---|---|---|---|
| 1 | Compose file, `.env`, five topics, listener check, wait script | 4 | Sprint 1, day 1 |
| 2 | Publisher and scorer wiring (`publish-all.sh`, `check_outcomes.py` wrapper, export view hand-over) | 3 | Sprint 1, day 2 to 3 |
| 3 | Testcontainers setup and `sentinel-test-support` module | 7 | Sprint 1 to 2 |
| 4 | Scorer checks for AT-2 to AT-6, AT-9, `work_hospital.py`, report | 11 | Sprint 2 to 3 (AT-2, AT-3 first) |
| 5 | Playwright end-to-end (AT-10) | included in task 4's 11 h for the scripts; Playwright specs shared with D5 | Sprint 3 |
| 6 | CI pipeline with scorer on every merge | 5 | Sprint 2 |
| 7 | Resilience test (AT-8) | 4 | Sprint 3 |
| 8 | Volume rehearsal and report (AT-7) | 4 | Sprint 3 (5,000-record rehearsal in sprint 2) |
| | **Total** | **38** | |

Fixture extraction (section 6) is part of task 3. Pick first: tasks 1 and 2, because every other repo needs a running stack and a first score on day 5. Pick later: 7 and 8, because they only mean something once the happy path is correct.

## 16. Risks and open questions

| ID | Item | Mitigation or decision needed |
|---|---|---|
| P1 | (Resolved) Host port is 9092 as in the HLD; the pack's compose was changed to a `HOST` 9092 / `INTERNAL` 29092 layout and verified (4.2). Two traps found: `sleep 10` in `kafka-init`, and `localhost` resolving to IPv6 on Windows so `publish.py` silently dropped messages | Compose uses healthchecks; the broker advertises `127.0.0.1:9092`; publish wrappers verify end offsets |
| P2 | Oracle will not start (memory, ARM) | PostgreSQL override; keep SQL portable; note it in the demo |
| P3 | **AT-6 vs HLD 12.1 and check order:** failed envelopes would be re-evaluated and open new cases on a second publish; and the brief's check 4 runs after checks 1 to 3 | Decide on recording every messageId, hashing the unparseable line and looking up known ids before checks 1 to 3; raise as a spec question; update HLD 12.1 |
| P4 | "Fifth failure" is ambiguous (five attempts or five retries) | Confirm with practice lead; threshold is configuration |
| P5 | AT-8 outage variant B is longer than 30 seconds because Oracle needs time to restart | Assert rules, not a fixed case count; also run variant A with `docker pause` |
| P6 | Pack scorer exits 0 even on mismatches | Wrapper parses the last non-empty line (UTF-8) and sets the exit code |
| P7 | Pack scorer checks only AT-1; the other checks must be written | Tasks in section 15 |
| P8 | `V_OUTCOME_EXPORT`, `V_STATE_EXPORT`, `V_HOSPITAL_EXPORT` and `OUTCOME_LOG.CREATED_TS` must exist in the store schema | Agree with D3 on day 1 |
| P9 | Hospital REST endpoints in 10.1 are assumed | Replace with the real OpenAPI on day 2 |
| P10 | Ordering with three partitions and two instances (HLD R1) | Run as in section 12; keep single-instance as the reference |
| P11 | Windows developers | Use WSL2 or Git Bash for the shell scripts; Python scripts run natively. On this machine use `py`, since `python` is the Microsoft Store stub |
| P12 | Nothing in the original draft loaded `reference/directory_users.csv` into `DIM_PERSON` before AT-1, and `reset-fast.sh` wipes it. Without it every record gets `UNKNOWN_UID` | The Hospital/feed services (C10 directory loader) load it at start-up from a configured path, and `reset-fast.sh` re-triggers the load (section 5). **To confirm** with the owners of C10 |

## 17. Definition of done

- `./scripts/up.sh` brings up a clean stack in under 5 minutes on a team laptop and exits 0 only when everything is ready.
- `./scripts/reset-fast.sh` returns the system to empty without restarting containers.
- `./scorer/run_acceptance.sh` runs AT-1 to AT-6 and AT-9 and exits non-zero on any failure, with a readable report.
- AT-7 and AT-8 run from a script and write a report with honest numbers and machine details.
- AT-10 runs in CI with traces on failure.
- Every repo can start a Kafka and database test container through `sentinel-test-support`.
- `docs/runbook.md` lets a new team member run the whole thing in one page.
- Scripts and scorer have their own tests (at least one test per check, using a tiny input file).
