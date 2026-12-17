# Feed adapter boundaries

## Contract

`ContractAdapter` exposes the `ParseOutcome` and `SchemaViolation` types from `sentinel-contract` 1.0.0. `ContractLibraryAdapter` delegates to that artifact's `EnvelopeParser.parse(byte[])` and `RecordSchemaValidator.validate(modelCode, record)`; no second contract model or parser is introduced.

## Consumer processing (Phases 2-3)

`FeedTopicResolver` derives the three input topics from `KafkaConventions` and applies the configured `.dual` suffix only when dual-run is enabled. Each listener creates a `FeedDelivery` retaining the raw bytes, key, headers, topic, partition, offset and timestamp. `FeedEnvelopeCoordinator` uses the contract parser for checks 1-3 and dispatches parsed records in array order. It archives a rejected envelope, persists the failure through the store, and then passes the committed result to the whole-envelope handler. The listener acknowledges only after processing returns successfully; downstream exceptions propagate without acknowledgment. Startup rejects Kafka auto-commit and non-manual listener acknowledgment modes.

For a parsed delivery, `FeedEnvelopeCoordinator` calls `StoreTransactionPort.processDelivery(...)` with `header.messageId` before invoking `FeedRecordValidator`. The callback validates each record in array order (schema, duplicate event key, then source rules) and calls the store record operation with the validation result. A completed-delivery result must leave the callback untouched, so it cannot run schema checks or record handling. Validation failures retain the original Kafka delivery and record and produce a `REJECT_VALIDATION`/`VALIDATION` result plus a DLQ sidecar request.

Tests use an in-memory store stand-in and pack fixtures. They verify the feed-side callback ordering and exact check 5-7 outcomes, but do not prove store locking, one-transaction behavior, crash recovery or durable DLQ publication. Kafka listener containers are not started by the unit/pack tests.

A separate isolated-broker test starts two consumers in one group and checks same-key message order within each assigned partition. A multi-record envelope is keyed by its first record, so other records in that envelope can share an event key with a message in another partition; no cross-partition ordering is guaranteed.

## Dual run

With the `dual-run` profile and store enabled, set `sentinel.feed.dual-run.normal-store-schema` to the actual normal deployment schema, and provision the distinct `sentinel.feed.dual-run.store-schema` before startup. The profile configures the Hikari pool, store Liquibase changelog and Liquibase default schema for the dual schema. Startup rejects missing, equal or invalid schema names, mismatched pool or Liquibase schemas, separate Liquibase connection settings, Hikari connection-init SQL, non-Hikari datasources, non-PostgreSQL databases, and connections whose search path does not contain only the existing dual schema. If enabling dual run without the profile, configure those pool and Liquibase properties explicitly. The declared normal schema must accurately reflect the normal deployment; the service cannot inspect a separate normal deployment.

The archive writer permits the three resolved dual input topics explicitly. Retry and DLQ topics remain shared, and their source-coordinate keys identify the original input topic. Schema provisioning, least-privilege database credentials, downstream handling and real converter reconciliation remain deployment/integration responsibilities.

## Store

`StoreTransactionPort` exposes a feed-side delivery-wide `processDelivery(...)` callback that supplies record and outbox-staging operations, plus separate archive, transactional envelope-failure and pending-dispatch operations. Its `RecordInput`, envelope failure, identity, rejection and result types map to the store's corresponding types. Because the contract does not expose a trusted header for rejected envelopes, the user-approved fallback uses the raw SHA-256 identity and exported ID `UNPARSEABLE`; the archive partition uses the Kafka timestamp's UTC date. Empty bytes are archived; null payloads and missing timestamps fail without acknowledgment. A validation-envelope rejection creates an outcome and progress, but no fact, Hospital case or DLQ copy; transient envelope recovery still creates a case and DLQ copy.

`RecordTransactionService.processDeliveryBatch(...)` checks completed delivery status before invoking delivery-wide work and processes its records in index order inside the same Spring transaction. It retains the earlier per-record `processDelivery(...)` API. A `library`-classified store artifact and feed-side `StoreTransactionAdapter` map the callback and its result types. `sentinel.feed.store.enabled` defaults to `false`; enabling it imports the store transaction beans and requires a configured datasource and transaction manager. A default `LoggingFeedEnvelopeHandler` logs committed notifications without payloads; a deployment-supplied handler can replace it. No HTTP adapter or separate committed preflight is used.

The store has mock-based tests and real-database tests for duplicate handling, rollback and partial-delivery resume. Focused feed/PostgreSQL tests also verified envelope archival and persistence before acknowledgment, partial resume and recoverable versus fatal extra-field failures. The copied-pack redelivery test migrates the database, writes rows and archive files, and mocks DLQ publication; other database tests require the schema and reference data already provisioned. Run them only against an approved, isolated database by configuring `SENTINEL_FEED_TEST_URL`, `SENTINEL_FEED_TEST_USERNAME`, `SENTINEL_FEED_TEST_PASSWORD` and `SENTINEL_FEED_TEST_ALLOW_WRITES=true` in the environment. The tests do not clean the database.

The handler is called after the store transaction and outbox dispatch. A handler failure is propagated, but its other effects can still be skipped on redelivery once the delivery is complete. Do not rely on those effects as durable work. IG-2 is verified on PostgreSQL; IG-1 and Oracle verification remain open.

The feed service owns DLQ publication. Handlers continue receiving notifications, including existing sidecar metadata, but must not publish DLQ messages; their other effects remain post-commit and are not made durable by this design.

The feed-specific golden snapshots under `data\golden` are derived from the unchanged pack with `py -3 scripts\generate_golden_snapshots.py`; use `--check` to verify they are current. They retain all four rejected-envelope outcomes as a multiset with exported ID `UNPARSEABLE`, omit exactly the four audit-only envelope Hospital cases, and leave the overlength event key blank for the identified rejected record. The Hospital snapshot covers initial case identity, class and reason, not later operator actions or case states. These approved local expectations do not make the unchanged pack comparison pass or resolve counterpart contract alignment.

## Retry and terminal recovery (Phase 6)

The listener container uses the configured in-place retry schedule: attempt 1 is immediate, then attempts 2-5 wait 2/5/10/20 seconds. Each retry marker is synchronously sent to `sentinel.feed.retry`, keyed by source topic/partition/offset/next attempt; a failed send propagates and leaves the source delivery unacknowledged. On exhaustion, parsed deliveries are persisted as `TRANSIENT_RETRIES_EXHAUSTED`/`REJECT_TRANSIENT` through the delivery transaction, then mapped to a DLQ sidecar keyed by source topic/partition/offset/record index.

A feed-owned DLQ publisher sends the original bytes and headers, with a JSON error sidecar in the last `sentinel-error-sidecar` header and a source-coordinate key. It uses a byte-array producer with `acks=all` and idempotence enabled, waits for the send result and propagates failures. A successful Kafka send followed by an uncommitted outbox update can still produce duplicates, so consumers must deduplicate by the sidecar key.

The coordinator stages record-validation and exhausted-transient sidecars in the same store transaction as their cases and progress. Rejected validation envelopes use the audit-only transactional operation; exhausted envelope failures use the transient variant. After commit, the dispatcher locks pending entries for the delivery identity, publishes them and marks them only after a successful send. It is also called for completed duplicates, before the listener acknowledges. A failed stage rolls back the case transaction; a failed send leaves the outbox pending and propagates without listener acknowledgment. Pending legacy validation-envelope sidecars fail explicitly for manual reconciliation and are not published or deleted automatically; existing published records and cases are not removed.

The feed-side `FeedDlqOutbox` bridge serializes messages for staging and checks identity, key, index and case metadata before invoking the publisher through the store dispatcher. Staging requires the caller's existing store transaction. Full multi-instance integration, downstream deduplication and real counterpart verification remain gated.

## Stateful validation (Phase 4)

`StatefulRecordValidator` implements the ordered checks against a read-only boundary. For accepted records, the opt-in store adapter supplies its directory decision to the store's transaction-scoped callback. The store applies checks 8-11 first and, for a new CREATE, uses a provisional unique event insertion before the callback; a referential rejection removes that reservation before the transaction completes. This is the user-selected store-first deviation from the original feed-first design. Focused PostgreSQL tests passed for referential rejection, rollback, state-guard precedence, competing CREATEs and feed adapter mapping; Oracle remains unverified.

## Observability

The topic-tagged counters `sentinel.feed.received`, `accepted`, `rejected`, `retried` and `parked` measure processing attempts, committed record/envelope outcomes, successful retry-marker publications and successful DLQ sends respectively. Accepted/rejected count applied outcomes, not duplicate or ignored outcomes. A repeated at-least-once sidecar send counts again; counters are process-local and are not an audit ledger.

Actuator health and metrics are exposed on loopback port `8081` by default. Health checks running listeners, an assignment for each listener, locally observed blocked partitions, store connectivity and Kafka cluster reachability, using separately configured validation timeouts. An idle instance with no assignment is reported out of service. Failure state is process-local; these checks do not establish end-to-end availability. Health details and metrics are unauthenticated, so restrict access before changing the management bind address.

Kafka client fetch-lag gauges use the original feed topic names; the Kafka client normally replaces dots with underscores in its metric tags, so the feed maps its own topic tags back. These gauges reflect consumer position, not committed group offsets, and may appear after Micrometer's periodic refresh. Platform group-lag verification remains separate.

For local development, build the store's `library` classifier into the local Maven repository before building feed, for example from `sentinel-store`: `mvn -B package install:install`. This is not a substitute for the store's `verify` quality gate.
