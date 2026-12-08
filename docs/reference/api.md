# Observa HTTP APIs

## Event ingestion

| Property | Value |
|---|---|
| Method | `POST` |
| Path | `/v1/events` |
| External transport | HTTPS through Envoy |
| Required content type | `application/cloudevents+json` |
| Body | One Observa CloudEvents 1.0 structured JSON event |
| Maximum body | `http.max_body_bytes`, default 1 MiB, maximum 16 MiB |

The route is registered at `services/ingestion/internal/ingestion/router.go:12-15`.
The handler enforces media type and body size at
`services/ingestion/internal/ingestion/handler.go:69-100`.

## Headers

- `Content-Type: application/cloudevents+json` is required.
- `Authorization: Bearer <JWT>` is required at Envoy for `/v1/events`.
- Envoy maps verified JWT claim `tenant_id` to `X-Observa-Tenant`.
- Envoy maps verified JWT claim `source_id` to `X-Observa-Source`.
- The ingestion handler requires both identity headers when
  `development.allow_unauthenticated=false`.

The mapping is in `deploy/gateway/envoy.yaml:43-67`; handler use is in
`services/ingestion/internal/ingestion/handler.go:103-116`. The Gateway API mapping is in
`deploy/gateway/security-policy.yaml.tmpl:10-22`.

## Responses

| HTTP status | Exact `code` | Exact `message` | Trigger |
|---:|---|---|---|
| `202` | — | — | Raw evidence is persisted and Kafka confirms delivery. Body includes `status: accepted`, event `id`, `ingestion_id`, `received_at`, and `evidence` (`bucket`, `key`, `version_id`, `sha256`, `size`). |
| `400` | `invalid_request_body` | `Request body could not be read` | Body read error other than max-bytes error. |
| `400` | `invalid_event` | `Request body must contain one event` | Empty/whitespace body. |
| `400` | `invalid_event` | `Event does not conform to the Observa event contract` | Event decode or validation error. |
| `401` | `missing_trusted_identity` | `Verified tenant and source identity are required` | Tenant or source identity header missing in authenticated mode. |
| `413` | `request_too_large` | `Request body exceeds the configured limit` | Declared or actual body exceeds configured limit. |
| `415` | `unsupported_media_type` | `Content-Type must be application/cloudevents+json` | Missing, malformed, or unsupported media type. |
| `429` | `tenant_rate_limit_exceeded` | `Tenant ingestion quota exceeded` | Tenant quota exceeded. |
| `503` | `rate_limiter_unavailable` | `Tenant quota could not be checked` | Limiter missing or Redis operation failed. |
| `503` | `evidence_storage_unavailable` | `Raw event evidence could not be persisted` | Handler was constructed without an evidence store; production bootstrap rejects disabled storage at startup. |
| `503` | `evidence_persistence_failed` | `Raw event evidence could not be durably stored` | RustFS/S3-compatible PutObject failed. Kafka is not published. |
| `503` | `publication_unconfirmed` | `Event publication was not confirmed; retry with the same event id` | Kafka delivery not confirmed. |
| `500` | `internal_error` | `The request could not be processed` | Ingestion ID generation failed. |

Exact response strings are in `services/ingestion/internal/ingestion/handler.go:58-169`.
Gateway-level JWT and edge-rate-limit responses are generated before the ingestion handler and
are not assigned the handler's JSON error codes.

## Health endpoints

| Method | Path | Success behavior |
|---|---|---|
| `GET` | `/health/live` | `200` with `{"status":"live"}`; does not check Kafka. |
| `GET` | `/health/ready` | `200` with `{"status":"ready"}` only when Kafka, tenant-quota Redis, and raw-evidence object storage are reachable with versioning and default COMPLIANCE retention; otherwise `503 not_ready`. |

Routes: `services/ingestion/internal/ingestion/router.go:17-23`.
Readiness response: `services/ingestion/internal/ingestion/handler.go:58-67`.

## Delivery boundary

A `202` means the raw evidence object was persisted and the Kafka producer received delivery confirmation. The response includes the immutable object reference (bucket, key, version ID) and SHA-256 digest; the Kafka record carries the same reference in trusted headers. It does not mean a consumer
processed the event or that a downstream store/query projection is available. Delivery is
at-least-once; clients should retry an unconfirmed event using the same CloudEvents `id`.


## Tenant-scoped read APIs

The read API is implemented by the separate `services/query-api` service and is exposed through
Envoy. All `/v1/*` routes require a JWT validated against the configured issuer, audience, and JWKS.
Envoy maps the verified JWT `tenant_id` claim to `X-Observa-Tenant`. The query API rejects requests
without that header. Clients must not send a tenant identifier in query parameters; tenant scope is
never selected by the caller.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/applications/{applicationID}/activity` | Events associated with a business application |
| `GET` | `/v1/sessions/{sessionID}/timeline` | Events associated with a session |
| `GET` | `/v1/users/{userID}/activity` | Events associated with a user |
| `GET` | `/v1/events/{eventID}` | Event detail; optional `source` query parameter disambiguates IDs |

List endpoints accept:

- `limit`: optional integer, default `50`; local maximum `200` (hard maximum `1000`).
- `from`: optional RFC3339 timestamp, inclusive.
- `to`: optional RFC3339 timestamp, inclusive.
- `cursor`: optional opaque keyset-pagination cursor returned as `next_cursor`.

List responses contain normalized summary fields (the full CloudEvents payload is returned only by
Event Detail) and have the shape `{"items": [...], "next_cursor": "..."}`. An empty result returns
`items: []`. `next_cursor` is omitted when there is no next page. Application/user activity ordering is descending by `event_time`, then `dedup_key`; session timeline
ordering is ascending to preserve the session event sequence. The cursor is a position token, not an authorization token; every
request independently enforces tenant scope.

Event detail returns `404 event_not_found` when no matching event exists. CloudEvents IDs are unique
within a source rather than necessarily globally unique, so if multiple sources in one tenant contain
the same ID, the API returns `409 ambiguous_event_id`; pass `?source=<CloudEvents source>` to
disambiguate.
Event Detail includes the original CloudEvents object, normalized context, Kafka topic/partition/offset,
contract version, and raw-evidence object references where present. Activity list endpoints omit the
full event payload to keep pages bounded.

Read API errors:

| HTTP | Code | Meaning |
|---:|---|---|
| `400` | `invalid_query` / `invalid_*_id` | Invalid filter, cursor, timestamp, or path identifier |
| `401` | `missing_trusted_tenant` | Verified tenant identity header is missing or invalid |
| `404` | `event_not_found` | No event matched in the authenticated tenant |
| `409` | `ambiguous_event_id` | Event ID matched multiple CloudEvents sources |
| `502` | `query_failed` | ClickHouse query failed; internal database details are not returned |
| `503` | `not_ready` | ClickHouse readiness check failed |

Health endpoints are `GET /health/live` and `GET /health/ready`. The query service is not
host-published in local Compose; access it through Envoy on `https://localhost:8443`. An ingestion
`202` does not guarantee immediate query visibility because the processing consumer writes the
ClickHouse projection asynchronously. See the [read path HLD](../architecture/read-path-hld.md)
and [ClickHouse read path LLD](../architecture/read-path-clickhouse-lld.md).
