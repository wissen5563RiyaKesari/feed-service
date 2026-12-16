# Feed service runbook

These commands use Windows PowerShell from the feed repository root. Do not use a shared database or broker for tests, change offsets, delete topics, or remove containers, volumes, schemas or archives without the owner's explicit approval. Avoid putting credentials in source files or command history.

## Prerequisites

- Java 17, Maven and Python 3 (`py -3`); Kafka and PostgreSQL for a running service. PostgreSQL is the verified store; Oracle remains unverified.
- Resolve `sentinel-contract:1.0.0` and `sentinel-store:0.1.0-SNAPSHOT:library` from an approved artifact repository or local Maven repository. With approved sibling checkouts, build/install contract using `mvn -B install` and store using `mvn -B package install:install` from their respective roots. Store `verify` is a separate quality gate.
- Provision the input, retry and DLQ topics, a database and the store schema/reference data through their owners. Use the store's `db/changelog/db.changelog-master.xml`; Liquibase can write to the configured database. Directory/reference data must be loaded separately; a successful migration alone is not a populated directory.
- Set an archive directory writable by the service and protected from unauthorized access. The archive and DLQ can contain raw payloads.
- Run `.\scripts\doctor.ps1` where execution policy permits. If policy blocks it, ask an administrator for guidance; do not silently bypass policy. Check `java -version`, `mvn -v`, `py -3 --version`, the configured addresses and ports.

## Build and local tests

From the feed root, with no `SENTINEL_FEED_TEST_*`, `SENTINEL_FEED_E2E_*` or `SENTINEL_FEED_VOLUME_PATH` environment variables set:

```powershell
py -3 scripts\generate_golden_snapshots.py --check
mvn -B test
mvn -B -DskipTests package
```

The local suite reports skipped opt-in database/broker tests; it is not an integration-gate pass. The golden snapshot check validates the approved feed-specific expectations, not the unchanged pack's conflicting expectations. For the opt-in PostgreSQL golden test only, set `SENTINEL_FEED_TEST_URL`, `SENTINEL_FEED_TEST_USERNAME`, `SENTINEL_FEED_TEST_PASSWORD` and `SENTINEL_FEED_TEST_ALLOW_WRITES=true`, then run `mvn -B '-Dtest=FeedGoldenStateDatabaseTest' test`. It creates a new schema and writes archive files; it does not clean them. Use only a specifically approved isolated database.

## Start: normal profile

Use provisioned, approved endpoints; replace the placeholders through your deployment's secret mechanism. Set `KAFKA_BOOTSTRAP_SERVERS`, `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME` and `SPRING_DATASOURCE_PASSWORD` in the process environment. The JDBC URL must point to the intended normal schema. Then:

```powershell
java -jar target\sentinel-feed-service-0.1.0-SNAPSHOT.jar `
  --sentinel.feed.store.enabled=true `
  --spring.liquibase.change-log=classpath:db/changelog/db.changelog-master.xml `
  --sentinel.feed.archive.root=C:\sentinel\archive
```

Change the example archive path to the approved writable location. Store integration defaults to **disabled**; do not use that default as a working feed. Use a unique `--sentinel.feed.consumer.group-prefix=<prefix>` only when deliberately creating new consumer groups; changing a group changes offset ownership and may replay or skip records depending on the offset-reset policy. Auto-commit must remain disabled and acknowledgment `MANUAL` or `MANUAL_IMMEDIATE`.

## Start: dual-run profile

Provision distinct normal and dual PostgreSQL schemas and `.dual` input topics first. Supply the same environment variables as for normal mode, pointing at the database containing the pre-existing dual schema. The declared normal schema must be the actual normal deployment schema, not a guess. Start instead with:

```powershell
java -jar target\sentinel-feed-service-0.1.0-SNAPSHOT.jar `
  --spring.profiles.active=dual-run `
  --sentinel.feed.store.enabled=true `
  --sentinel.feed.dual-run.normal-store-schema=<actual-normal-schema> `
  --sentinel.feed.dual-run.store-schema=<pre-existing-dual-schema> `
  --sentinel.feed.archive.root=C:\sentinel\dual-archive
```

Replace placeholders and archive path. The guarded Hikari datasource requires PostgreSQL, a search path containing only the dual schema, and matching Liquibase schemas; separate Liquibase credentials and connection-init SQL are rejected. The profile uses `.dual` input topics/groups but shared retry/DLQ topics. It does not create schemas or guarantee converter reconciliation.

## Health, metrics and offsets

Default management HTTP binds to `127.0.0.1:8081`; health details and metrics are unauthenticated. Restrict access before changing its bind address.

```powershell
Invoke-RestMethod 'http://127.0.0.1:8081/actuator/health'
Invoke-RestMethod 'http://127.0.0.1:8081/actuator/metrics/sentinel.feed.received?tag=topic:sentinel.feed.alert'
```

Health requires running listeners, assignment for each listener, store and broker connectivity, and no locally observed blocked assigned partition. An idle instance without assignments can report out of service. Counters are process-local; retry and parked count successful sends, not unique records. Kafka client fetch lag reflects consumer position, not committed group offsets, and may appear after the binder refresh.

To inspect committed offsets and broker end offsets, use an approved Kafka distribution's `kafka-consumer-groups.bat` against the intended broker, for each group:

```powershell
& "$KafkaBin\kafka-consumer-groups.bat" --bootstrap-server $env:KAFKA_BOOTSTRAP_SERVERS --describe --group sentinel-feed.alert
```

`$KafkaBin` is the approved distribution's `bin\windows` directory. Default groups are `sentinel-feed.sign`, `sentinel-feed.alert` and `sentinel-feed.breach`; custom prefixes change these names and dual run adds `.dual`. Review partition, current offset, log end offset and lag. A missing committed offset is not zero. Never reset offsets as a diagnostic; correlate progress with committed store outcomes and investigate a non-advancing partition.

If the Kafka CLI is unavailable, the following read-only alternative uses the already resolved Kafka client and JDK 17. It creates only files under `target`. Set `$env:FEED_GROUP` to the group being inspected and `$env:KAFKA_BOOTSTRAP_SERVERS` to the intended broker before running:

```powershell
mvn -B dependency:build-classpath '-Dmdep.outputFile=target\runbook-classpath.txt'
if ($LASTEXITCODE -ne 0) { throw 'Unable to resolve the client classpath' }
@'
import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.TopicPartition;

class InspectFeedOffsets {
    public static void main(String[] args) throws Exception {
        String broker = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        String group = System.getenv("FEED_GROUP");
        if (broker == null || broker.isBlank() || group == null || group.isBlank()) {
            throw new IllegalArgumentException("KAFKA_BOOTSTRAP_SERVERS and FEED_GROUP are required");
        }
        try (var admin = Admin.create(Map.of("bootstrap.servers", broker))) {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            if (committed.isEmpty()) {
                throw new IllegalStateException("No committed offsets found for group " + group);
            }
            var requests = new HashMap<TopicPartition, OffsetSpec>();
            committed.keySet().forEach(tp -> requests.put(tp, OffsetSpec.latest()));
            var ends = admin.listOffsets(requests).all().get();
            committed.forEach((tp, offset) -> {
                long end = ends.get(tp).offset();
                System.out.printf("%s committed=%d end=%d lag=%d%n", tp, offset.offset(), end, end - offset.offset());
            });
        }
    }
}
'@ | Set-Content -Encoding Ascii target\InspectFeedOffsets.java
$classpath = (Get-Content -Raw target\runbook-classpath.txt).Trim()
java --class-path $classpath target\InspectFeedOffsets.java
if ($LASTEXITCODE -ne 0) { throw 'Offset inspection failed' }
```

This alternative lists only partitions with committed offsets; check topic partitions separately to identify any without commits. It never changes group offsets.

## Retry and DLQ recovery

The default is five total attempts: immediate, then waits of 2, 5, 10 and 20 seconds; the configured 40-second entry is unused unless the attempt count changes. Failed retry-marker or DLQ publication propagates; the input is not acknowledged. DLQ publication is at least once, so downstream consumers must deduplicate by source topic/partition/offset/record index.

The health check requires running, assigned listeners, no blocked partitions, an available broker and a ready store when store integration is enabled. With store integration disabled, health reports `store=disabled` and does not gate on store connectivity; this is not production readiness. For failures, check broker availability, store connectivity, listener health, application logs and the store's `DLQ_OUTBOX` rows (`PUBLISHED=false` means pending). A committed pending outbox is dispatched when the corresponding delivery is processed again; there is no independent background outbox scanner. Restore the failed dependency, then coordinate a safe redelivery with the service and store owners. Do not manually mark outbox rows published, discard messages or reset offsets without an approved recovery plan. Legacy validation-envelope pending sidecars fail explicitly and need manual reconciliation. Whole-envelope validation rejection is audit-only: archive, outcome and progress, without a fact, Hospital case or DLQ.

## Troubleshooting and handover

- Startup with a missing store bean: enable store integration and provide the datasource and store artifact. Do not interpret disabled store mode as a successful production deployment.
- Dual startup rejection: verify both schema names, existing dual schema, Hikari search path and Liquibase settings; do not relax isolation checks.
- Health unavailable: check assignment, broker and database separately; blocked state is local to this process. A metric may not exist until the first matching event.
- Unexpected results: compare the feed-specific snapshots, then review OI-3, OI-12 and OI-13 in the [plan](./IMPLEMENTATION_PLAN_sentinel-feed-service.md). Do not alter source pack fixtures to force a pass.
- Integration gates IG-1 and IG-3 through IG-6, the CI/integration findings gate QG-1, real-stack AT-7/AT-8 and Oracle remain open or unverified. Consult the plan's open items and evidence before release.

Open handover decisions include counterpart packaging/deployment (OI-1), rejected-envelope identity/export (OI-3), retry count (OI-4), cross-partition ordering (OI-5), dual resource ownership (OI-6), downstream DLQ deduplication (OI-7), non-PostgreSQL store portability (OI-8), Hospital disposition (OI-9), transient-envelope counterpart integration (OI-11), and pack/export alignment (OI-12/OI-13). OI-10 was decided as audit-only for validation envelopes; see the plan for the exact decision and evidence.
