# observa-query-service

Read-only REST API for investigating **actor journeys** and **session journeys**
over the ClickHouse projection `observa.normalized_events` written by
`services/processing-consumer`. It does not ingest, process or modify data.

## How the data model maps to the API

There are no actor or session tables. Both are reconstructed from event rows:

| API concept | Stored source | Notes |
|---|---|---|
| tenant | `tenant_id` | From the trusted `X-Observa-Tenant` header only. Never from a query parameter. |
| actor | `user_id` (non-empty) | The event contract has **no actor type, name or profile**. |
| session | `session_id` (non-empty) | A session's `actor_id` is the `user_id` of its latest event that has one. |
| activity | one event (`dedup_key`) | Duplicates of a replayed event are removed (`LIMIT 1 BY dedup_key`, `uniqExact`). |
| `category` | `event_type` | The contract's closed enum: `user_action`, `business_state`, `technical_signal`. |
| `event_name` | `event_name` | For example `page.view`, `loan.submit`. |
| `outcome` | `outcome` | `succeeded`/`failed`/`denied`/`cancelled`/`unknown`, or `null` when not sent. |
| `application_id` | `business_application_id` | The business case (for example a loan application). |
| `source_application` | `event_source` | The CloudEvents `source`. |
| `source_id` | `source_id` | The authenticated ingestion source. |
| `attributes`, `error`, `producer_version` | extracted from `event_json` | `attributes` is returned verbatim. |

Screen, page, navigation, channel, platform, stage and device are **not contract
fields**. Producers may send them inside `attributes`, with inconsistent keys
(the live demo sends `path`/`navigation`; the contract example sends
`screen`/`channel`). The service returns `attributes` as sent and does not
filter or classify on them.

Derived values:

- **failure_count**: distinct events with `outcome = "failed"`. `denied` and the
  other outcomes are reported separately in `outcome_counts`.
- **session status**: `active` when the latest event is newer than
  `session.inactivity_timeout` (default 30m), otherwise `inactive`. The contract
  has no session-end event, so "completed" cannot be observed.
- **duration_ms**: last event time minus first event time.
- Lists (`source_applications`, `application_ids`, `source_ids`) hold at most
  10 distinct values each.

## Endpoints

All API routes are `GET`, require `X-Observa-Tenant`, and reject unknown,
repeated or empty query parameters with `400`. Timestamps are RFC 3339 in UTC.
Time windows are half-open: `[from, to)`.

| Endpoint | Parameters |
|---|---|
| `/api/v1/actors` | `q` (actor_id prefix), `has_sessions` (`true`/`false`), `from`, `to`, `order` (`desc`\*/`asc`, by last activity), `limit`, `cursor` |
| `/api/v1/actors/{actor_id}` | none |
| `/api/v1/actors/{actor_id}/sessions` | `q` (session_id prefix), `source_application`, `status` (`active`/`inactive`), `sort` (`last_activity_at`\*/`started_at`), `order`, `from`, `to`, `limit`, `cursor` |
| `/api/v1/actors/{actor_id}/activities` | `session_id`, `application_id`, `category`, `outcome`, `event_name`, `from`, `to`, `order` (`desc`\*/`asc`), `limit`, `cursor` |
| `/api/v1/sessions` | `actor_id`, `q`, `source_application`, `status`, `sort`, `order` (`desc`\*), `from`, `to`, `limit`, `cursor` |
| `/api/v1/sessions/{session_id}` | none |
| `/api/v1/sessions/{session_id}/activities` | `application_id`, `category`, `outcome`, `event_name`, `from`, `to`, `order` (`asc`\*/`desc`), `limit`, `cursor` |
| `/health/live`, `/health/ready` | none, no tenant header needed |

\* default. `limit` defaults to 50 and is at most 200.

**Time windows.** `/actors` and `/sessions` without `actor_id` aggregate the
tenant's events, so they always apply a window: `to` defaults to now, `from`
to 7 days before `to`, and the span may not exceed 31 days. Their summaries
count **only events inside the window**, and the response echoes the
`window`. Actor-scoped listings (`/actors/{id}/sessions`, `/sessions?actor_id=`)
and activity listings have no default window.

**Not found.** `/actors/{id}` and `/sessions/{id}` return `404` when the
tenant has no matching event. The sub-collections (`.../sessions`,
`.../activities`) return an empty page instead, to avoid an extra
aggregation on every page request.

### Pagination

Keyset pagination with opaque cursors. Activities are ordered by
`(event_time, dedup_key)`, sessions by `(started_at | last_activity_at,
session_id)`, actors by `(last_activity_at, actor_id)`. These orders are total,
so a stable dataset pages with no duplicates and no gaps.

A cursor is bound to the tenant, the endpoint and every filter, including
`order` and explicit `from`/`to`. Reusing it with different values returns
`400 invalid_cursor`. `limit` may change between pages. Defaulted windows and
the session-status reference time are frozen in the cursor, so all pages of a
listing use the same bounds.

Consistency: ClickHouse provides no snapshot across requests. An event written
after the first page appears on a later page only if it sorts after the cursor
position. Aggregated summaries reflect the data at the moment each page is
read, and a duplicate that has not yet merged never appears twice.

### Response shapes

```json
// GET /api/v1/sessions/{id}/activities
{
  "data": [{
    "event_id": "d4f2d85d-…", "event_type": "com.observa.business_state", "category": "business_state",
    "event_name": "auth.login_succeeded", "outcome": "succeeded", "subject": null,
    "occurred_at": "2026-12-17T10:53:49.234Z", "received_at": "2026-12-17T10:53:49.363453208Z",
    "actor_id": "demo-user-7f3a9c21", "session_id": "9aeaf29e-…", "application_id": null,
    "source_application": "urn:observa:application:observa-web-demo", "source_id": "source-local-test",
    "request_id": null, "trace_id": null, "span_id": null, "producer_version": "0.1.0",
    "error": null, "attributes": {"method": "demo_credentials", "branch_id": "BLR001"}
  }],
  "pagination": {"next_cursor": null, "has_more": false, "limit": 50}
}
```

Session details contain `session`, `time_boundaries` and `activity_summary`.
Actor details contain `actor`, `activity_summary`, `session_summary`,
`most_recent_activity` and `current_session`. Errors look like this:

```json
{"error": {"code": "invalid_parameter", "message": "limit: must be between 1 and 200", "request_id": "…"}}
```

| Status | `code` |
|---|---|
| 400 | `invalid_parameter`, `invalid_cursor`, `query_too_broad` (a memory, rows-read or response-size limit was hit) |
| 401 | `missing_tenant_identity` |
| 403 | `untrusted_peer` |
| 404 | `not_found`, `route_not_found` |
| 408 | `query_timeout` |
| 429 | `too_many_requests` (no free query slot; `Retry-After: 1`) |
| 500 | `internal_error` |
| 503 | `dependency_unavailable` |

ClickHouse error text is never returned or logged. Only the exception code is logged.

## Security model

- The gateway validates the JWT and sets `X-Observa-Tenant` from its
  `tenant_id` claim (`deploy/gateway/security-policy.yaml.tmpl`).
- The service honours that header only from peers inside
  `security.trusted_proxy_cidrs`. Any other peer gets `403` before the header is
  read. A missing, repeated or malformed tenant header gets `401`.
- Every statement filters `tenant_id = {tenant_id:String}` first. Request
  values are bound only as typed ClickHouse parameters, never concatenated
  into SQL.
- Statements run with `readonly=2`, `max_execution_time`, and optional
  `max_memory_usage` and `max_rows_to_read` limits. Concurrency is bounded per
  instance. ClickHouse cancels a query when the client disconnects.
- Responses carry `Cache-Control: no-store`. There is no cache.

## Configuration

`configs/observa-query-service.local.json`. The file is decoded strictly and
validated at startup, and the process fails fast on any error. The ClickHouse
password is never in the file: `clickhouse.password_env` names the
environment variable that holds it. Outside `environment=development`, the
ClickHouse endpoint must be `https`, `tls.insecure_skip_verify` is refused, and
the trusted proxy list may not contain a catch-all network.

Environment overrides: `OBSERVA_ENVIRONMENT`, `OBSERVA_QUERY_HTTP_ADDRESS`,
`OBSERVA_QUERY_HTTP_REQUEST_TIMEOUT`, `OBSERVA_QUERY_CLICKHOUSE_ENDPOINT`,
`…_DATABASE`, `…_TABLE`, `…_USERNAME`, `…_PASSWORD_ENV`, `…_TLS_CA_FILE`,
`…_TLS_SERVER_NAME`, `…_QUERY_TIMEOUT`, `…_MAX_CONCURRENT_QUERIES`,
`…_MAX_OPEN_CONNECTIONS` (all `OBSERVA_QUERY_CLICKHOUSE_…`),
`OBSERVA_QUERY_TRUSTED_PROXY_CIDRS` (comma-separated),
`OBSERVA_QUERY_LOGGER_LEVEL` and `OBSERVA_QUERY_LOGGER_FORMAT`.

The ClickHouse user needs `SELECT` on the table and must be allowed to change
query settings. A `readonly=1` profile cannot work, because the service sets
`readonly=2` itself.

## Build, run, test

This module is not listed in the root `go.work`, so build it with the
workspace disabled:

```sh
cd services/observa-query-service
GOWORK=off go build ./...
export OBSERVA_CLICKHOUSE_PASSWORD=...        # local compose default: observa-local-clickhouse-password
GOWORK=off go run ./cmd/observa-query-service -config ../../configs/observa-query-service.local.json

curl -H 'X-Observa-Tenant: tenant-local-test' 'http://127.0.0.1:8082/api/v1/sessions?limit=10'

gofmt -l . && GOWORK=off go vet ./... && GOWORK=off go test -race ./...

# ClickHouse integration tests (create and drop their own database):
OBSERVA_QUERY_IT_CLICKHOUSE_ENDPOINT=http://127.0.0.1:8123 \
OBSERVA_QUERY_IT_CLICKHOUSE_USER=observa \
OBSERVA_QUERY_IT_CLICKHOUSE_PASSWORD=... \
GOWORK=off go test -run Integration -v ./internal/store/clickhouse/
```

## Known limitations

- `event_time` is not in the table's sorting key (`ORDER BY (tenant_id,
  dedup_key)`), so time filters do not prune data. Tenant-wide listings read
  all of the tenant's rows, and only actor and session lookups benefit from
  the bloom-filter skip indexes. Large tenants will need a projection or a
  time-ordered table before these listings are fast. This service does not
  change the schema.
- Actor type, channel, platform, screen, page, navigation, stage and device
  cannot be filtered or summarized until the event contract defines them.
- Cursors are not signed. They only encode a position inside the caller's own
  tenant-scoped result, and are bound to the tenant and filters by a hash.
- Integration with the gateway is pending: the route template in
  `deploy/gateway/http-route.yaml.tmpl` points `GET /v1/{applications,sessions,users,events}/`
  at `observa-query-api:8082`, while this service serves `/api/v1/...`. The
  root `go.work` does not list this module, and there is no Dockerfile target.
