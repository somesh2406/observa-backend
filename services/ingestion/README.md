# Observa Ingestion Service

The Go service accepts one CloudEvents 1.0 structured JSON event, validates the Observa v1
profile, enforces a Redis-backed tenant quota, stores the exact request bytes in RustFS, and
publishes the original event bytes plus a trusted raw-evidence reference to Kafka.
The public HTTP entrypoint is Envoy; the ingestion listener is not published to the host in the
integrated Compose stack.

## Routes

- `POST /v1/events`
- `GET /health/live`
- `GET /health/ready`

## Request behavior

1. Require `Content-Type: application/cloudevents+json` and enforce the configured body limit.
2. Decode one JSON event and validate it using `libs/eventcontract`.
3. In authenticated mode, require `X-Observa-Tenant` and `X-Observa-Source`.
4. Apply the tenant quota using Redis. Limiter errors fail closed with `503`; exceeded quotas
   return `429`.
5. Persist the exact request bytes to the configured S3-compatible raw-evidence bucket. The object key is unique per ingestion attempt; the bucket is versioned and protected by Object Lock.
6. Publish original request bytes to Kafka with evidence bucket/key/version ID/SHA-256/size headers. Return `202` only after both durable object storage and Kafka delivery are confirmed.

## Raw evidence durability

The ingestion service writes the original HTTP body byte-for-byte to RustFS before Kafka
publication. The `observa.events.v1` Kafka record retains its existing value (the original event)
and adds `observa_evidence_bucket`, `observa_evidence_key`, `observa_evidence_version_id`,
`observa_evidence_sha256`, and `observa_evidence_size` headers. A failed evidence write prevents Kafka publication and returns
`503 evidence_persistence_failed`. If Kafka delivery is ambiguous after the object write, an
unreferenced object may remain; its unique ingestion key avoids overwriting evidence and the
configured Object Lock retention protects it from premature deletion. Reconciliation/garbage
collection is intentionally not implemented yet.

Readiness checks the bucket, versioning state, and positive default COMPLIANCE Object Lock retention. The Compose initializer creates `observa-raw-evidence` with versioning and COMPLIANCE Object Lock.
The local one-day retention is only a development default; production retention and bucket IAM
policy must be approved and configured for the applicable records policy.

## Kafka key and delivery

The key is `tenantID:sourceID` without a session ID and
`tenantID:sourceID:sessionID` when `data.context.session_id` is present. The event ID is not part
of the key.

The boundary is at-least-once, not exactly-once. An ambiguous timeout can lead to duplicate
publication. Consumers outside this repository must deduplicate by CloudEvents `event.id`.

## Configuration and local execution

The service reads the JSON config file selected by `--config` or `OBSERVA_CONFIG_FILE`; otherwise
Viper searches `configs/ingestion.local.json`. Environment variables with the `OBSERVA_` prefix
override config values. The service always creates a Redis tenant limiter; no in-memory backend
is implemented.

See [configuration](../../docs/getting-started/configuration.md),
[API reference](../../docs/reference/api.md), and
[local setup](../../docs/getting-started/local-setup.md).
