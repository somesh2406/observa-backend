# Processing Consumer Recovery: Projection Reconciliation and DLQ Redrive

## Status and scope

This document defines the operational recovery design for the current Observa dual-sink
processing path. Iceberg is the canonical normalized event history; ClickHouse is a rebuildable
analytical projection. Kafka remains the delivery/replay transport.

The current repository has:
- An Iceberg-first `DualSinkProcessor`.
- A ClickHouse writer with deterministic insert tokens derived from Kafka topic/partition/offset
  coordinates.
- An Iceberg logical-event key derived from tenant, source ID, CloudEvents source and event ID.
- A bounded Kafka retry policy and an acknowledged DLQ handoff.
- An Iceberg snapshot-summary checkpoint protocol that requires exactly one active
  `processing-consumer` replica.

The repository does **not** currently include an Iceberg SQL query engine, an automated
reconciliation worker, a DLQ redrive command, or a distributed repair lease. The procedures below
are the required design and controlled operator workflow; they must not be represented as already
automated.

## 1. Correctness contract

For a valid event with logical identity:

`(tenant_id, source_id, event_source, event_id)`

the target state is:

1. Immutable raw evidence remains in object storage.
2. Iceberg contains the canonical normalized event at most once by its `dedup_key`.
3. ClickHouse contains an eventually complete projection. Physical retry rows may exist, but
   analytical reads return one logical row per `(tenant_id, dedup_key)`.
4. The source Kafka offset is committed only after both sinks succeed, or after the DLQ broker
   acknowledges durable handoff.
5. A failed or ambiguous operation is replayed, never silently acknowledged.

This is at-least-once delivery with idempotent sink behavior, not a distributed transaction and
not an exactly-once guarantee.

### Failure matrix

| Failure | Iceberg | ClickHouse | Source offset | Recovery |
|---|---|---|---|---|
| Iceberg unavailable | No new commit | Not attempted | Not committed unless DLQ ack succeeds | Kafka redelivery after dependency recovery |
| ClickHouse unavailable after Iceberg commit | Event remains committed | Missing | Not committed unless DLQ ack succeeds | Replay; Iceberg logical-key check skips duplicate, ClickHouse is retried |
| ClickHouse accepts insert but response is lost | Event committed | Insert may already exist | Not committed until retry succeeds | Same Kafka batch/token retry; ClickHouse insert dedup window suppresses matching block retry |
| Process crashes after both sinks, before Kafka commit | Event committed | Event committed | Not committed | Kafka redelivery; both sinks must be idempotent |
| DLQ broker unavailable | Depends on failure point | Depends on failure point | Not committed | Consumer stops; restart after DLQ recovery and retry the handoff |

If the bounded ClickHouse insert-deduplication window has expired, a replay can create another
physical row. The logical projection must still collapse the event using `tenant_id` and
`dedup_key`.

## 2. Projection reconciliation design

### 2.1 Purpose

Reconciliation detects canonical Iceberg events that are absent from the ClickHouse logical
projection. It is a repair control, not a second ingestion pipeline and not a substitute for
Kafka retry/DLQ handling.

The reconciliation key is `(tenant_id, dedup_key)`. Do not compare only `event_id`: CloudEvents
IDs are scoped by source, and Observa's logical key also includes trusted tenant and source
identity.

### 2.2 Required components

A production reconciliation job should have these stages:

1. **Run coordinator** — creates a unique run ID, bounded time range, tenant scope, schema version,
   and audit record. It prevents overlapping repair runs for the same scope.
2. **Iceberg manifest reader** — queries the canonical `observa.events.raw_events` table through
   an explicitly selected Iceberg-compatible SQL engine. The query engine is not currently
   provisioned by this repository and must be selected/deployed before implementing the worker.
3. **Candidate manifest** — writes a durable, immutable manifest containing the logical key,
   event payload, tenant/source identity, original Kafka coordinates, event/receipt timestamps,
   contract version and raw-evidence reference. Store the manifest and its checksum with the run
   metadata.
4. **ClickHouse comparator** — checks candidate keys against the ClickHouse logical projection,
   not the raw physical row count.
5. **Repair planner** — emits missing keys and mismatch classifications. The default mode is
   report-only; repair requires an explicit operator approval.
6. **Repair executor** — replays only missing canonical events through the same ClickHouse
   normalization/write code, using the original Kafka provenance from Iceberg. It must use a
   deterministic per-event insert token for repair retries.
7. **Verifier** — repeats the comparison after repair and records remaining missing/mismatched
   keys.
8. **Audit sink** — records run ID, filters, manifest checksum, counts, operator identity, repair
   outcomes and errors. It must not mutate or delete canonical Iceberg evidence.

### 2.3 Bounded scan and watermark

Do not scan the entire Iceberg history on every run. Use a bounded `received_at` interval and
tenant scope. The lower bound should overlap the prior successful run by a configured safety
period so late-arriving events and transient query failures are reconsidered. The upper bound must
be behind the current ingestion watermark by a grace period longer than normal processing and
replication visibility delay.

Use `received_at` for the reconciliation window because the ClickHouse table is partitioned by
`toYYYYMM(received_at)`. Keep `event_time` as business occurrence time; late-arriving events can
have an old `event_time` but a recent `received_at`.

Never advance the reconciliation watermark merely because the Iceberg query succeeded. Advance it
only after comparison and verification have completed and the run audit record is durable.

### 2.4 Iceberg candidate query

The Iceberg schema stores `received_at` as an RFC3339Nano **string**, not a native timestamp.
The following uses Trino's `from_iso8601_timestamp` as an example; adapt the parser and catalog/schema
qualification to the Iceberg query engine selected for deployment:

```sql
SELECT
    tenant_id,
    dedup_key,
    source_id,
    event_id,
    event_source,
    event_type,
    event_name,
    event_time,
    received_at,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    kafka_key,
    event_json,
    contract_version,
    raw_evidence_bucket,
    raw_evidence_key,
    raw_evidence_version_id,
    raw_evidence_sha256,
    raw_evidence_size
FROM observa.events.raw_events
WHERE from_iso8601_timestamp(received_at) >= from_iso8601_timestamp('2026-11-01T00:00:00Z')
  AND from_iso8601_timestamp(received_at) <  from_iso8601_timestamp('2026-11-02T00:00:00Z')
  AND tenant_id = 'TENANT_ID';
```

The dates and tenant above are placeholders. Always bind values through the query engine's
parameter mechanism; do not concatenate untrusted tenant input into SQL.

Before comparing, verify that the Iceberg query returns no conflicting duplicate rows for the same
logical key. If it does, stop and investigate canonical history rather than selecting an arbitrary
row.

### 2.5 ClickHouse comparison

Stage the candidate manifest in a dedicated operations table or pass it as a bounded external data
set. Do not create permanent reconciliation tables in the application event table.

The comparison is a left anti-join against the logical ClickHouse key set:

```sql
SELECT
    c.tenant_id,
    c.dedup_key
FROM observa_ops.reconciliation_candidates AS c
LEFT ANTI JOIN
(
    SELECT tenant_id, dedup_key
    FROM observa.normalized_events
    WHERE received_at >= toDateTime64('2026-11-01 00:00:00', 9, 'UTC')
      AND received_at <  toDateTime64('2026-11-02 00:00:00', 9, 'UTC')
    GROUP BY tenant_id, dedup_key
) AS p
USING (tenant_id, dedup_key)
WHERE c.run_id = 'RUN_ID';
```

If the candidate event's `received_at` can differ from the ClickHouse projection's stored value due to
legacy data or schema evolution, broaden the ClickHouse range to cover the complete candidate
receipt-time range. Do not use an `event_time` filter as a substitute for the receipt-time partition
filter.

For high-assurance reconciliation, also compare payload fingerprints (for example SHA-256 of
`event_json`) and critical normalized fields. A present key with a mismatching payload is a
projection mismatch, not a missing event; report it separately and do not overwrite it automatically.

### 2.6 Safe repair

Repair only keys classified as missing. Do not rewrite Iceberg and do not delete ClickHouse rows.

Preferred repair path:
- Reconstruct a validated `kgo.Record` from the Iceberg row, retaining the original topic,
  partition, offset, key, CloudEvent bytes, tenant/source/ingestion/receipt/contract headers and
  complete raw-evidence reference headers.
- Decode the stored CloudEvent using the shared event contract.
- Call the existing ClickHouse writer for one event per deterministic repair block. A one-event
  block makes its token reproducible from the original Kafka coordinates, even though the original
  consumer batch boundaries are not stored in Iceberg.
- Retry the same repair record with the same token. Do not generate a random token per attempt.
- Record each attempted logical key and outcome in the reconciliation audit.

The current ClickHouse writer's public API accepts `icebergstore.EventRecord` and derives the token
from Kafka coordinates. A future reconciliation worker should depend on that interface rather than
implementing a second JSONEachRow writer.

**Concurrency guard:** the current system has no distributed repair lease. Until a shared lease or
fencing mechanism exists, execute repair only in a controlled maintenance window with the single
processing-consumer stopped, or run report-only. Do not race a reconciliation repair with normal
consumer writes. The one-replica consumer restriction still applies when it is restarted.

After repair, re-run the same manifest comparison. Completion requires zero missing keys and zero
unresolved payload mismatches for the run scope. Keep the manifest and audit record for subsequent
investigation.

## 3. Controlled DLQ redrive

### 3.1 Current DLQ record contract

The DLQ publisher preserves the original record key, value and headers, and appends:

- `observa_dlq_original_topic`
- `observa_dlq_original_partition`
- `observa_dlq_original_offset`
- `observa_dlq_failed_at`
- `observa_dlq_attempts`
- `observa_dlq_error_type`
- `observa_dlq_error`

DLQ publication is at-least-once. If the DLQ broker acknowledges a record but the source-offset
commit response is lost, the same source record may be published to the DLQ again. Identify a DLQ
entry by original `(topic, partition, offset)`, not by DLQ offset alone.

### 3.2 Operator workflow

1. **Inspect** the DLQ record, original coordinates, failure type, attempt count and error. Confirm
   that the event payload and trusted metadata headers are intact.
2. **Classify** the root cause. Fix the dependency/configuration issue or deploy the corrected
   contract before redrive. Do not redrive permanently invalid records until their payload or
   contract issue is corrected through an approved, auditable process.
3. **Select** an explicit bounded set of DLQ topic partitions and offsets. Never run an unbounded
   "copy all DLQ records" operation against production.
4. **Create a redrive run** with a unique run ID, operator identity, selected DLQ coordinates,
   original source coordinates, reason/ticket, target topic and start time. Reject a second active
   run for the same original coordinates unless explicitly approved.
5. **Republish** the original key and value to the configured source topic consumed by the normal
   processing group. Preserve the original Observa tenant/source/ingestion/receipt/contract and
   evidence headers. Remove the `observa_dlq_*` diagnostic headers from the new source record and
   append redrive audit headers such as `observa_redrive_id` and original DLQ coordinates.
6. **Wait for broker acknowledgement** for every republished record. A publish timeout is
   ambiguous; retrying may create another Kafka copy. The sink logical identity and redrive ledger
   must make this safe.
7. **Verify both sinks** by `(tenant_id, dedup_key)` and the expected event payload fingerprint.
   Do not treat successful Kafka publication as successful sink recovery.
8. **Close the run** only after both sink checks pass. Retain failed and ambiguous entries for
   another controlled attempt; never mark them complete on producer timeout.

Redrive must use the existing source topic and consumer group so that the normal
`DualSinkProcessor` performs Iceberg-first and ClickHouse-second persistence. Do not bypass the
processor with direct ad-hoc writes from an operator shell.

### 3.3 Idempotency behavior during redrive

A redriven record receives new Kafka topic/partition/offset coordinates. Therefore its ClickHouse
insert token differs from the original delivery token and ClickHouse may physically insert another
row. This is expected and must not be confused with a logical duplicate.

- Iceberg checks the stable `dedup_key` and skips an event already present in canonical history.
- ClickHouse stores the same stable `dedup_key`; the logical projection groups by
  `(tenant_id, dedup_key)`.
- If the event was in Iceberg but missing in ClickHouse, redrive fills the ClickHouse projection.
- If the event was missing from both stores, redrive writes both.
- If the event already exists in both, redrive may add a physical ClickHouse retry row, but the
  logical projection still returns one event.
- The `ReplacingMergeTree` sorting key is not the logical identity. Do not rely on background
  merges or `FINAL` alone to deduplicate rows whose sorting-key components differ.

Use a deterministic tie-breaker in the logical projection when duplicate rows have equal `version`.
For example:

```sql
SELECT
    tenant_id,
    dedup_key,
    argMax(
        tuple(event_id, event_source, event_name, event_time, event_json),
        tuple(version, kafka_topic, kafka_partition, kafka_offset)
    ) AS event
FROM observa.normalized_events
WHERE tenant_id = 'TENANT_ID'
GROUP BY tenant_id, dedup_key;
```

This returns one logical event tuple per tenant/key and makes equal-version selection deterministic
for distinct Kafka provenance. All event fields that must remain mutually consistent should be
selected in one tuple-valued `argMax`, not with separate `argMax` calls that can choose different
rows on a tie.

### 3.4 Redrive safety rules

- Never reset the live processing consumer group's offsets to replay a DLQ record.
- Never change the processing consumer group ID to "make replay easier".
- Never remove or rewrite the trusted tenant/source/evidence headers.
- Never redrive before correcting a permanent contract/data error.
- Never mark a redrive complete based only on Kafka producer acknowledgement.
- Keep the one-active-replica processing-consumer restriction.
- Expect duplicate DLQ copies and duplicate source publications after ambiguous acknowledgements;
  deduplicate the operator ledger by original coordinates and validate sinks by logical key.
- Use bounded selection, explicit approval, an audit trail and post-redrive verification.

## 4. Required integration and failure-injection tests

### Deterministic in-process failure simulation

Run from the repository root:

```sh
go test ./services/processing-consumer/internal/consumer \
  -run '^TestFailureInjection' -count=1 -v
```

These tests inject:
- Iceberg unavailable, followed by restart and successful recovery.
- ClickHouse unavailable after Iceberg commit, followed by restart.
- ClickHouse accepting the insert while the simulated client loses the response.
- Process failure immediately before source-offset commit, followed by redelivery.
- DLQ broker unavailable, followed by restart, acknowledged DLQ handoff and processing of the
  next record in the partition.

They exercise the real `Runner` and `DualSinkProcessor` with deterministic sink/DLQ doubles. They
verify no premature source offset commit, sink idempotency, DLQ acknowledgement ordering and
partition progress after dependency recovery. They do not emulate Kafka broker internals or prove
network-level behavior.

### Real ClickHouse integration test

The opt-in test creates a unique scratch `ReplacingMergeTree` table, disables background merges
only for that scratch table, sets a two-block non-replicated insert-deduplication window, and
asserts physical row counts separately from logical projections and `FINAL` version semantics.

Run against the deployed ClickHouse endpoint:

```sh
OBSERVA_CLICKHOUSE_INTEGRATION_ENDPOINT='http://127.0.0.1:8123' \
OBSERVA_CLICKHOUSE_INTEGRATION_USERNAME='INTEGRATION_USER' \
OBSERVA_CLICKHOUSE_INTEGRATION_PASSWORD='INTEGRATION_PASSWORD' \
go test ./services/processing-consumer/internal/clickhousestore \
  -run '^TestClickHouseIntegrationWriteAndQuery$' -count=1 -v
```

The test account must be allowed to create/drop its scratch table, alter the scratch table setting,
and issue `SYSTEM STOP/START MERGES` for that table. Run this against the same ClickHouse version
and configuration as the deployed service. A skipped test is not a pass.

### Full service integration

A full external integration run additionally needs:
- A reachable Kafka broker with source and DLQ topics.
- The deployed Polaris/Iceberg catalog and RustFS object store.
- ClickHouse 25.8 (or the exact deployed version).
- Integration credentials and isolated test topics/group IDs.

The deterministic failure-injection suite is required in ordinary CI. The external service tests
must run in an integration environment before a release that changes the write path or recovery
protocol.
