# Glossary

- **Tenant** — the customer/organization identity derived from the verified JWT claim
  `tenant_id` in gateway-authenticated mode. Tenant identity is used for ingestion quota isolation and mandatory read-query isolation.
- **Source** — the producer identity derived from the verified JWT claim `source_id` in
  gateway-authenticated mode. It is forwarded as `X-Observa-Source`.
- **Event** — one CloudEvents 1.0 structured JSON object submitted to `POST /v1/events`.
- **Namespace** — in this implementation, a syntactic segment in `data.event_name`; the
  validator applies a lowercase dotted/colon/hyphen/underscore pattern but does not check a
  namespace registry.
- **Category** — one of the three accepted CloudEvents `type` values:
  `com.observa.user_action`, `com.observa.business_state`, or
  `com.observa.technical_signal`.
- **Partition** — a Kafka topic subdivision to which records are assigned. The producer key
  groups the same tenant/source/session tuple.
- **Consumer group** — a Kafka consumer coordination identity. The processing service uses `observa-processing-v1`; its Iceberg checkpoint protocol currently runs as one active consumer replica.
- **Edge rate limit** — the shared coarse limit applied by Envoy through its external
  rate-limit service and `redis-edge`.
- **Tenant quota** — the per-tenant fixed-window request counter applied by ingestion through
  `redis-tenant`.
- **Ingestion ID** — a server-generated random 16-byte hexadecimal identifier returned in the
  accepted response and written to Kafka header `observa_ingestion_id`.
- **Received timestamp** — server-generated UTC timestamp recorded in Kafka header
  `observa_received_at` and returned as `received_at`.
- **Raw evidence object** — byte-for-byte HTTP request body stored in the versioned, Object-Locked
  `observa-raw-evidence` RustFS bucket before Kafka publication; referenced by bucket, key, version ID, and SHA-256.
- **Iceberg raw event table** — append-only canonical evidence table `observa.events.raw_events`;
  it stores original CloudEvent bytes, trusted provenance, Kafka source coordinates, and the versioned RustFS raw-evidence reference as Parquet.
- **Polaris** — Iceberg REST catalog service used to manage namespaces, tables, and table metadata.
- **RustFS** — S3-compatible object storage used for the `observa-raw-evidence` request archive and for Iceberg metadata and Parquet data files in `observa-warehouse`.
- **Normalized event projection** — the ClickHouse row written by the processing consumer to
  `observa.normalized_events`; it contains queryable tenant, event, user, application, session,
  trace, Kafka-origin, and raw-evidence metadata.
- **Logical event** — one event identity represented by `(tenant_id, dedup_key)`, regardless of
  physical retry/duplicate rows that may remain in ClickHouse before background merges.
- **Read path** — the independent `services/query-api` service that reads the ClickHouse logical
  projection for Application Activity, User Activity, Session Timeline, and Event Detail.
- **Keyset cursor** — an opaque pagination position based on `(event_time, dedup_key)`. It is not
  an authorization token; every page query independently applies the authenticated tenant filter.
