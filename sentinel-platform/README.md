# Sentinel platform

Local platform and test harness for Project Sentinel. See the
[implementation plan](docs/IMPLEMENTATION_PLAN_sentinel-platform.md)
and [platform LLD](docs/LLD_sentinel-platform.md).

Run the Phase 0 preflight from the repository root using Git Bash on Windows:

```bash
./scripts/doctor.sh
```

The preflight needs Docker and Compose v2, Java 17, Maven, Node 20 or newer,
Python 3.10 or newer, Git and curl. Until `docker/.env` is created in Phase 1,
it checks the default host ports in the implementation plan. It reports
conflicting listeners as errors, and stopped containers with matching published
ports as warnings. It does not start, stop or modify any container.

When created, `docker/.env` must use shell-compatible `KEY=VALUE` entries.
The port keys are `KAFKA_HOST_PORT`, `KAFKA_UI_PORT`, `DB_PORT`,
`POSTGRES_HOST_PORT`, `MAILPIT_UI_PORT`, `MAILPIT_SMTP_PORT`, `CONSOLE_PORT`,
`HOSPITAL_PORT` and `FEED_PORT_BASE`. The second feed port is one above the
base. Unset keys retain the documented defaults.

The byte-preserved mock pack is in [data](data/PACK_SOURCE.md). Its original
README refers to its own Compose file, which is deliberately not copied here.

## Local stack

From Git Bash (Windows) or Bash (Linux), start the Oracle stack with
`./scripts/up.sh`, or select the PostgreSQL fallback with
`./scripts/up.sh --postgres`. `./scripts/down.sh` removes the platform
containers but retains its named Kafka and database volumes. Run it before
switching database engines. Readiness can be rechecked with
`./scripts/wait-for-stack.sh --engine oracle` (or `--engine postgres`).
The readiness timeout starts after Compose finishes starting services;
`--timeout SECONDS` sets it. The check requires GNU `timeout`.

Kafka advertises `127.0.0.1:9092` to host clients; Kafka UI is at
`http://127.0.0.1:8085` and Mailpit at `http://127.0.0.1:8025`.
Oracle is at `127.0.0.1:1521/FREEPDB1`; PostgreSQL uses port 5433.
The passwords in `docker/.env` are fictional local-only credentials.
Both databases and Kafka retain their data on `down.sh`.

**Destructive:** `./scripts/reset.sh --confirm` deletes all Sentinel Kafka,
Oracle and PostgreSQL volumes before restarting Oracle. Use
`./scripts/reset.sh --confirm --postgres` to restart PostgreSQL instead.
This removes all persisted data in those volumes, not just test data.

### Creating PostgreSQL users

To create additional PostgreSQL users on the running PostgreSQL container, use
the following command. Replace `username` and `password` with your desired
credentials:

```bash
docker exec sentinel-postgres psql -U postgres -d sentinel -c "CREATE USER username WITH PASSWORD 'password';"
```

To grant CREATEDB privilege to the new user:

```bash
docker exec sentinel-postgres psql -U postgres -d sentinel -c "ALTER USER username CREATEDB;"
```

**Example:** Create the `postgres_test` user with the same password as the
postgres admin user (`sentinel_admin`):

```bash
docker exec sentinel-postgres psql -U postgres -d sentinel -c "CREATE USER postgres_test WITH PASSWORD 'sentinel_admin';"
docker exec sentinel-postgres psql -U postgres -d sentinel -c "ALTER USER postgres_test CREATEDB;"
```

Verify the user creation:

```bash
docker exec sentinel-postgres psql -U postgres -d sentinel -c "\du postgres_test"
```

The created user can connect to PostgreSQL on `127.0.0.1:5433` from the host
using any PostgreSQL client with the specified credentials.

## Publishing and scoring

Run `./scripts/setup-python.sh` once to create the project-local Python
environment. Publish the pack with `./scripts/publish-all.sh`; use
`--rate 0` for no delay or `--only sentinel.feed.alert` for one feed. Delivery
is checked against Kafka end-offset changes. Do not publish concurrently with
other producers to the same topics: offset changes cannot attribute records
to a particular producer. A failure can leave some records published; do not
blindly retry if duplicate deliveries matter.

`./scripts/lag.sh --group GROUP --wait-zero --timeout 60` checks committed
consumer offsets. Without a group, all groups are checked; an empty group list
is an error unless `--allow-empty` is supplied.

Run `scorer/.venv/Scripts/python scorer/check_outcomes.py out/outcomes.csv`
on Windows (`scorer/.venv/bin/python` on Linux). The scorer writes
`out/diff_outcomes.csv` and uses exit codes 0 (match), 1 (difference), and
2 (invalid input or disagreement with the pack scorer). The wrapper also
compares `eventKey`, which the original pack scorer does not.

The scorer checks can also run against saved exports through the project Python:

```text
python scorer/check_state.py --stage initial --input out/state_initial.csv
python scorer/check_hospital.py --stage opened --input out/hospital_opened.csv
python scorer/check_dual_run.py --kafka out/state_initial.csv --dual out/state_dual.csv
python scorer/check_volume.py --input out/volume_outcomes.csv --start out/volume_start.txt
python scorer/check_idempotency.py --before out/before.json --after out/after.json --new-outcomes out/new_outcomes.csv
```

Use the project-local Python path shown above. The state and Hospital checks
also accept `--stage after` and `--stage worked`, respectively. Each check
writes its own `diff_AT*.csv` and `result_AT*.json`. Idempotency snapshots
are JSON objects with non-negative integer fields `fact_feed_record`,
`control_event`, `control_event_versions`, `hospital_case`,
`hospital_case_event` and `outcome_log`, plus `latest_created_ts` as an
ISO-8601 timestamp with timezone. The idempotency outcomes CSV requires
`messageId,recordIndex,outcome,createdTs`; volume outcomes require the same
columns.

The database exporter reads the three store-owned views and writes
`outcomes.csv`, `state.csv` and `hospital.csv` in the output directory:

```text
python scorer/export_db.py --db oracle --schema sentinel --output-dir out
python scorer/check_idempotency.py --db oracle --snapshot out/before.json
# Republish the same messages and wait for consumer lag to reach zero.
python scorer/check_idempotency.py --db oracle --compare out/before.json
python scorer/export_db.py --db oracle --volume
```

Use `--db postgres` for PostgreSQL, or omit `--db` to use `DB_ENGINE` from
`docker/.env`. The snapshot command refuses to overwrite an existing
snapshot; comparison preserves the baseline and writes
`idempotency_after.json` and `new_outcomes.csv` in the output directory.
Each database export also overwrites its output CSVs, so save the staged
inputs before running another export. Snapshot and exported outcome counts
must agree, timestamps must include a timezone, and new outcomes must be
strictly newer than the baseline timestamp; a count mismatch fails the
idempotency check. The volume target comes from `VOLUME_TARGET_SEC` (default
600) and can be overridden with `--target-seconds`.

Run `./scorer/run_acceptance.sh --input-dir out --output-dir out` from Git
Bash or Bash. The runner consumes staged files `outcomes.csv`,
`state_initial.csv`, `hospital_opened.csv`, `state_dual.csv`,
`hospital_worked.csv`, `state_after.csv`, `before.json`, `after.json` and
`new_outcomes.csv`. Save each export at the appropriate stage; the runner
does not run services, publish data or create these staged inputs. Use
`--only AT-2` for a single check, or `--with-volume` to include AT-7.
Missing inputs are reported as SKIP and cause a nonzero exit unless
`--allow-skip` is supplied. The Markdown report is `report.md`.

AT-9 expects a `queries.json` list of six distinct objects with `name`,
`sql`, `expected`, and optional `params` fields in `--queries-dir` (default
`../sentinel-store/queries`). SQL and expected CSV paths must remain inside
that directory. Each SQL file must contain one `SELECT` without a semicolon;
queries run in a read-only transaction and results are compared as row
multisets with case-insensitive headers. Use trusted query fixtures only.
The actual store views, query fixtures, and end-to-end integrations are not
yet verified together; store SQL exists but needs a compatible fixture
contract and independently calculated expected results. See IG-8 in the
implementation plan.

## Hospital driver

The Phase 4 driver uses a **provisional** Hospital API, tested against a
local mock, not the real service. Reconcile it with the Hospital OpenAPI
before using it against a real service (IG-3). It performs state-changing
requests and loads the late directory; use it only in the intended test
environment.

Set `TRIAGE_USER` and run the project-local Python:

```text
python scorer/work_hospital.py --base-url http://127.0.0.1:8090
```

By default the driver reads `data/expected/expected_hospital_cases.csv`
and `data/reference/directory_users_late.csv`. Override these with
`--manifest` and `--directory`. `HOSPITAL_BASE_URL` sets the default URL;
`--timeout`, `--interval` and `--request-timeout` control polling and HTTP
timeouts in seconds. Missing `TRIAGE_USER` exits 2; a case mismatch, API
failure or polling timeout exits 1 and identifies the failure. A successful
rerun skips cases already in their expected terminal state and checks their
replay outcomes.

The assumed API returns paginated `GET /api/cases?page=N` objects with
`content` and `totalPages`, and `GET /api/cases/{id}` with `payload`.
It accepts `POST` to case `review`, `replay` and `discard`, `PUT` to case
`payload` with the full edited record, and `POST /api/admin/directory/load`
with `{"users": [...]}`. Every request carries `X-User`. These response
shapes, pagination and directory-load body are assumptions, not an agreed
Hospital contract.

## Fixtures and Testcontainers support

The [fixtures](fixtures/) directory contains a pack extractor and 13 small
starter scenarios. Re-run `python fixtures/extract_fixture.py --help` for
selectors. The Maven aggregator in [tests](tests/) publishes the
`sentinel-test-support` artifact with Kafka, Oracle/PostgreSQL, Mailpit,
topic, database and fixture helpers. It uses Testcontainers 1.20.6:
`org.testcontainers:kafka` with `org.testcontainers.kafka.KafkaContainer`,
`org.testcontainers:oracle-xe`, `org.testcontainers:postgresql` with
`org.postgresql.jdbc` containers, and `GenericContainer` for Mailpit.

## Playwright console tests

The [e2e](e2e/) project contains the AT-10 console skeleton and a local
identity-header self-test. Its console selectors and audit labels are
provisional; a successful self-test does not verify the real console (IG-5).
From PowerShell in `e2e`, keep the browser download in this project:

```powershell
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path (Get-Location) '.cache\ms-playwright'
npm ci
npx playwright install chromium
npx tsc --noEmit
npx playwright test
```

Set `CONSOLE_URL` to the intended test console (default
`http://localhost:4200`), and set distinct `TRIAGE_USER` and
`NON_TRIAGE_USER` values before running the real console spec. The spec
skips when the console is unreachable; a reachable but failing console or
missing identities is an error. It changes Hospital cases, so run it only
against an approved isolated test environment with fresh pack data. Request
interception sends `X-User` to every request whose path matches `/api/**`,
including requests to other origins. The test contexts block service workers
so their network requests cannot bypass page interception.

**Destructive:** from Git Bash, `bash e2e/scripts/prepare-data.sh --confirm`
resets Sentinel state, publishes the pack, then waits for all known consumer
groups to reach zero lag. Stop services before reset and configure
`POST_RESET_CMD` to restart the consumers after it if needed; the lag check
fails if there are no groups. `LAG_TIMEOUT_SEC` controls the wait (default
60). Confirm the reset separately for each run. Preparation can leave
partial state on failure.

**Destructive:** `./scripts/reset-fast.sh --confirm` deletes all consumer
groups on the Sentinel broker, recreates the five feed topics, clears the
active app schema, Mailpit and the archive under `out/`. `--dual` also
removes the five dual topics and clears the dual schema. Stop the services
first; `--force` bypasses the live PID-file check but does not stop them.
It refuses Oracle schemas containing unsupported object types. A failure
can leave a partially reset state. `POST_RESET_CMD`, if configured, runs
after the reset. `./scripts/mail-clear.sh --confirm` clears all Mailpit
messages independently.
