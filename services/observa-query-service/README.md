# observa-query-service

Read-only REST API for investigating **actor journeys** and **session journeys**,
and for a tenant-wide **dashboard overview**, over the ClickHouse projection `observa.normalized_events` written by
`services/processing-consumer`. It does not ingest, process or modify data.

## How the data model maps to the API

There are no actor or session tables. Both are reconstructed from event rows:

| API concept | Stored source | Notes |
|---|---|---|
| tenant | `tenant_id` | From the trusted `X-Observa-Tenant` header only. Never from a query parameter. |
| actor | `user_id` (non-empty) | The event contract has **no actor type, name or profile**. |
| session | `session_id` (non-empty) | Identified by `(tenant_id, session_id)`. `actor_id` is the `user_id` of its latest event that has one; `actor_count` and `actor_ids` (up to 10, sorted) show every actor seen in it. Events without `user_id` stay in the session and are never attributed to an actor. |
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
- **session status**: `active` when the session's latest event is newer than
  `session.inactivity_timeout` (default 30m), otherwise `inactive`. The contract
  has no session-end event, so "completed" cannot be observed. Status always
  uses the session's latest event overall, even in a listing whose window ends
  earlier, and the `status` filter uses the same rule.
- **duration_ms**: last event time minus first event time.
- Lists (`actor_ids`, `source_applications`, `application_ids`, `source_ids`)
  hold at most 10 distinct values each: the 10 lexicographically smallest,
  sorted, so the same data always returns the same list. `actor_count` is the
  authoritative total. `actor_ids` is complete exactly when
  `len(actor_ids) == actor_count`; when it is truncated, the latest actor
  (`actor_id`) may be missing from it. The other lists have no total count.
- **"Latest" values** (a session's `actor_id`, an actor's
  `most_recent_session`, `most_recent_activity`) follow the timeline order
  `(event_time, dedup_key)`. Events with the same timestamp therefore resolve
  the same way every time, and the latest actor of a session is the actor of
  the last event in its timeline.
- **Identifiers** in paths and filters (`actor_id`, `session_id`,
  `application_id`, `q`) follow the contract: 1-128 characters. Whitespace,
  backslashes and control characters are legal and are matched exactly
  (percent-encode them in the URL, for example `CORP%5Ctsmith`).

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
| `/api/v1/dashboard/overview` | `from`, `to` |
| `/health/live`, `/health/ready` | none, no tenant header needed |

\* default. `limit` defaults to 50 and is at most 200.

**Time windows.** `/actors`, `/sessions` without `actor_id`, and
`/dashboard/overview` aggregate the tenant's events, so they always apply a
window: `to` defaults to now, `from`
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
listing use the same bounds. A window or reference time read from a cursor is
checked against the same policy as a request parameter (`max_time_range`,
storable range, no future reference time), so an edited cursor cannot widen a
query.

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
`most_recent_activity` and `most_recent_session`. `most_recent_session` is the
session of the actor's latest session-bearing event, whatever its `status`; it
was called `current_session` before, a name that wrongly implied the session
was active. Errors look like this:

```json
{"error": {"code": "invalid_parameter", "message": "limit: must be between 1 and 200", "request_id": "…"}}
```

| Status | `code` |
|---|---|
| 400 | `invalid_parameter`, `invalid_cursor`, `query_too_broad` (a memory, rows-read or response-size limit was hit) |
| 401 | `missing_tenant_identity` |
| 403 | `untrusted_peer` |
| 404 | `not_found`, `route_not_found` |
| 429 | `too_many_requests` (no free query slot; `Retry-After: 1`) |
| 500 | `internal_error` |
| 503 | `dependency_unavailable` |
| 504 | `query_timeout` (was 408, which means the client was too slow and invites automatic retries) |

ClickHouse error text is never returned or logged. Only the exception code is logged.

### Dashboard overview

`GET /api/v1/dashboard/overview?from=…&to=…` returns aggregate activity of the
tenant inside one reporting window. It is not paginated: the response is a
bounded aggregate, not a list of records.

- **Window.** As for `/actors` and `/sessions`: `to` defaults to now, `from` to
  `pagination.default_time_range` (7 days) before `to`, the span may not exceed
  `pagination.max_time_range` (31 days), and `[from, to)` is half-open. The
  effective window is echoed in `window`. Every metric, including the distinct
  actor and session counts, covers **only events inside the window**.
- **Parameters.** Only `from` and `to`. Any other parameter (including
  `tenant_id`, `limit` or `cursor`), a repeated or an empty one returns
  `400 invalid_parameter`.
- **Tenant.** Taken from the trusted `X-Observa-Tenant` header (or the
  development tenant), exactly as for the other endpoints, and bound into the
  single ClickHouse statement.

Example (the trend is shortened to one day):

```json
{
  "window": {"from": "2026-12-13T00:00:00Z", "to": "2026-12-20T00:00:00Z"},
  "summary": {"total_events": 24850, "unique_actors": 3240, "total_sessions": 5680, "failed_events": 142, "failure_rate_percent": 0.57},
  "activity_trend": [
    {"date": "2026-12-13", "event_count": 3200, "unique_actor_count": 450, "session_count": 720, "failed_event_count": 18}
  ],
  "category_breakdown": {"user_action": 12000, "business_state": 8000, "technical_signal": 4850},
  "outcome_breakdown": {"succeeded": 22000, "failed": 142, "denied": 200, "cancelled": 100, "unknown": 50, "unspecified": 2358}
}
```

| Field | Definition |
|---|---|
| `summary.total_events` | Distinct events (`dedup_key`) in the window |
| `summary.unique_actors` | Distinct non-empty `user_id` among those events |
| `summary.total_sessions` | Distinct non-empty `session_id` among those events |
| `summary.failed_events` | Events with `outcome = "failed"`; `denied`, `cancelled` and `unknown` are not failures |
| `summary.failure_rate_percent` | `failed_events / total_events * 100`, rounded to two decimals; `0` when there are no events |
| `activity_trend` | One entry per UTC calendar day that overlaps the window, oldest first. Days without events are present with zero counts. The first and last day count only the part inside the window. Daily distinct actors and sessions do not add up to the window totals, because one actor or session can be active on several days |
| `category_breakdown` | Events per contract category (`event_type` without `com.observa.`) |
| `outcome_breakdown` | Events per outcome; `unspecified` counts events stored without an outcome (`''`) |

Every field is always present; an empty window returns zeros and a
zero-filled `activity_trend`. The category counts, the outcome counts and the
daily `event_count` values each add up to `total_events`.

**Replays.** Each logical event is counted once, using its canonical copy: the
copy with the highest `version`, which is the one `ReplacingMergeTree(version)`
keeps after merging. If a producer re-sends an event `id` with different
content, its day, category, outcome, actor and session all come from that one
copy, so the event can never be counted in two buckets.

## Frontend contract summary

This is the stable contract that frontend work can rely on.

| Endpoint | Time scope when `from`/`to` are absent | Pagination order (default first) | Not found |
|---|---|---|---|
| `GET /actors` | last 7 days (`default_time_range`), at most 31 days, echoed in `window` | `last_activity_at` desc, then `actor_id` | empty page |
| `GET /actors/{id}` | all time | - | `404 not_found` |
| `GET /actors/{id}/sessions` | all time (no `window` in the response) | `last_activity_at` or `started_at`, desc, then `session_id` | empty page |
| `GET /actors/{id}/activities` | all time | `occurred_at` desc, then `dedup_key` | empty page |
| `GET /sessions` | last 7 days, at most 31 days, echoed in `window`; with `actor_id`, all time | as `/actors/{id}/sessions` | empty page |
| `GET /sessions/{id}` | all time | - | `404 not_found` |
| `GET /sessions/{id}/activities` | all time | `occurred_at` asc, then `dedup_key` | empty page |
| `GET /dashboard/overview` | last 7 days, at most 31 days, echoed in `window` | not paginated | zero counts |

- **Windows** are half-open `[from, to)`. An explicit `from` or `to`
  overrides the default; a missing `to` means now. `from >= to`, timestamps
  without an offset, and spans over 31 days on tenant-wide listings return
  `400 invalid_parameter`. Every timestamp in a response is UTC RFC 3339 with
  up to nanosecond precision (for example `2026-12-18T07:28:20.057Z`).
  `window` is present only on `/actors` and `/sessions` responses that were
  restricted to a window. Listing summaries cover the window's events only.
  Detail endpoints are always all-time, so a session's `started_at` in a
  windowed list can be later than in `/sessions/{id}`.
- **Pagination**: `limit` defaults to 50, max 200. `pagination.next_cursor` is
  null and `has_more` false on the last page; an empty result is
  `{"data": [], "pagination": {"next_cursor": null, "has_more": false, ...}}`.
  Send the cursor back with the same filters. Only `limit` may change, and any
  other change returns `400 invalid_cursor`. There is no snapshot across pages:
  ordering is total, so a stable dataset pages without gaps or duplicates, but
  events written between requests can change later pages and summaries.
- **Session status**: `active` means the session has an event newer than
  `now - session.inactivity_timeout` (30 minutes); an event exactly at the
  boundary counts as `inactive`. "now" is the request time, frozen in the
  cursor for later pages. Status always considers all of the session's events,
  and there is no `completed` status. `most_recent_session` in actor details
  uses the same rule, so it may be `inactive`.
- **Nullable fields** are always present, as `null`, never omitted.
  Activities: `category`, `outcome`, `subject`, `actor_id`, `session_id`,
  `application_id` (the contract's `business_application_id`), `request_id`,
  `trace_id`, `span_id`, `producer_version`, `error`, `attributes`; inside
  `error`, `code`, `category` and `message`. Sessions: `actor_id`. Actor
  details: `most_recent_session`. Arrays are never null.
- **Outcome values** are the contract's `succeeded`, `failed`, `denied`,
  `cancelled` and `unknown`, or `null` when the producer sent none
  (`unspecified` in `outcome_counts`). `failure_count` counts `failed` only.
- **Attributes** are returned exactly as the producer sent them. Keys such as
  `screen_name`, `screen_code`, `page_name`, `action`, `action_type`,
  `navigation`, `stage_name`, `substage_name`, `channel` and `platform` are
  optional and not normalized. In the local data, producers send `path`,
  `navigation` and `screen`. A timeline must render without them: a
  screen-level or business-stage journey can only be drawn for producers that
  send such keys consistently.
- **Actor identity** is the event `user_id` only. There are no names, emails,
  types, roles or organizations.

## Security model

- The gateway validates the JWT and sets `X-Observa-Tenant` from its
  `tenant_id` claim (`deploy/gateway/security-policy.yaml.tmpl`).
- The service honours that header only from peers inside
  `security.trusted_proxy_cidrs`. Any other peer gets `403` before the header is
  read. A missing, repeated or malformed tenant header gets `401`.
- Every statement filters `tenant_id = {tenant_id:String}` first. Request
  values are bound only as typed ClickHouse parameters, never concatenated
  into SQL.
- ClickHouse parses parameter values in its escaped text format, so the client
  escapes `\`, tab, newline, CR, NUL, backspace and form feed before sending
  them. Without that, `CORP\tsmith` would be bound as `CORP<TAB>smith`.
- Statements run with `readonly=2`, `max_execution_time`, and optional
  `max_memory_usage` and `max_rows_to_read` limits. Concurrency is bounded per
  instance. ClickHouse cancels a query when the client disconnects.
- Responses carry `Cache-Control: no-store`. There is no cache.
- At the gateway (`deploy/gateway/envoy.yaml`), the query routes strip any
  caller-supplied `X-Observa-Tenant` before authentication, so the tenant can
  only come from the validated JWT once `jwt_authn` is enabled.
- No source identity is needed. Ingestion requires `X-Observa-Source` to record
  which producer sent an event; reads are authorized by tenant alone.

### Local development mode

JWT validation is disabled in the local gateway, so there is no verified
tenant. As in ingestion, `development.allow_unauthenticated: true` with
`development.tenant_id` (from the config file) scopes **every** request to that
tenant and ignores the tenant header. It is refused unless
`environment=development`. The local config uses `tenant-local-test`, the
tenant that local ingestion writes. The trusted-peer check still applies.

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
`OBSERVA_QUERY_DEVELOPMENT_ALLOW_UNAUTHENTICATED`,
`OBSERVA_QUERY_DEVELOPMENT_TENANT_ID`, `OBSERVA_QUERY_LOGGER_LEVEL` and
`OBSERVA_QUERY_LOGGER_FORMAT`.

### ClickHouse account

The service connects as `observa_query`, defined in
`deploy/local/clickhouse/users.d/observa-query.xml`. That user has `SELECT` on
`observa.normalized_events` only and a `readonly=2` profile, which forbids
writes but allows the per-query limits the service sends. A `readonly=1`
profile would reject every query. Its password comes from
`OBSERVA_CLICKHOUSE_QUERY_PASSWORD` (local default
`observa-local-query-password`).

## Build, run, test

With Docker Compose (from `deploy/local`), the service runs as `query-service`
and is reachable only through the gateway:

```sh
docker compose up -d --build clickhouse query-service envoy
curl -k https://127.0.0.1:8443/api/v1/sessions
curl -k https://127.0.0.1:8443/health/query/ready
```

Docker image: `docker build --target query-service .` at the repository root.

The module is part of the root `go.work` workspace:

```sh
cd services/observa-query-service
go build ./...
export OBSERVA_CLICKHOUSE_QUERY_PASSWORD=observa-local-query-password
go run ./cmd/observa-query-service -config ../../configs/observa-query-service.local.json

curl 'http://127.0.0.1:8082/api/v1/sessions?limit=10'   # development mode: tenant from config

gofmt -l . && go vet ./... && go test -race ./...

# ClickHouse integration tests (create and drop their own database):
OBSERVA_QUERY_IT_CLICKHOUSE_ENDPOINT=http://127.0.0.1:8123 \
OBSERVA_QUERY_IT_CLICKHOUSE_USER=observa \
OBSERVA_QUERY_IT_CLICKHOUSE_PASSWORD=... \
go test -run Integration -v ./internal/store/clickhouse/
```

## Query design and measured cost

Listings run in two phases inside one statement. A narrow ranking subquery
groups rows with only `min`/`max`/`countIf`, applies filters, keyset and order,
and returns one page of keys. Only those keys are fully aggregated (actors,
sessions) or materialized with `event_json` (actor activities, fetched by
`dedup_key`, which is in the sorting key). Session-scoped activity pages are
small and are read directly.

Measured on ClickHouse 26.8 (local Docker, WSL2) with a synthetic tenant of
5M rows over 60 days: 20k actors, 200k sessions, one actor with 80k events,
2% replayed duplicates, query-condition cache disabled. "Before" is the
previous SQL, run directly (best of three). "After" gives the same
measurement for the new SQL shape, then the server-side peak memory and the
end-to-end HTTP time measured through the service binary:

| Query | Before | After (SQL) | After (service) |
|---|---|---|---|
| `/sessions`, 31-day window | 778 MiB, 1246 ms | 99 MiB, 273 ms | ≤115 MiB, 424 ms |
| `/actors`, 31-day window | 314 MiB, 974 ms | 29 MiB, 241 ms | 35 MiB, 390 ms |
| `/actors/{heavy}/activities` | 5.16 GiB read, 352 MiB, 1087 ms | 787 MiB read, 70 MiB, 305 ms | 75 MiB, 516 ms |
| `/sessions/{id}/activities` | 171 MiB read, 70 MiB, 47 ms | direct query kept: the late-materialized form measured 78 ms | 91 ms |

These are single-node, single-user figures, not a capacity plan.

**Dashboard overview.** One statement. The inner query reads only the
window's rows of the tenant, and only `dedup_key`, `version`, `event_time`,
`event_type`, `outcome`, `user_id` and `session_id` (never `event_json`). It
groups them by `dedup_key` and keeps each column of the highest-`version` copy
(`argMax(…, version)`). The outer query aggregates those canonical rows with
`GROUPING SETS ((day), ())`, which yields the daily rows and the window total
in one pass; days are `toDate32(event_time)` in UTC. Missing days are filled
with zeros by the service, so the trend has at most `max_time_range` + 1
entries.

Cost: the canonicalization keeps one aggregation state per distinct event in
the window, so memory grows with the number of events in the window. It is
bounded by `max_memory_usage` and fails as `400 query_too_broad`. Measured
on ClickHouse 26.8.63.7 (local binary, WSL2) with a synthetic tenant of 5.09M
rows: 5M events over 60 days, 20k actors, 200k sessions, and 94k unmerged
replays, all with a different time than their original and 83% with a
different outcome (a harsher case than identical replays). SQL only, best of
three, query-condition cache disabled:

| Window | Events in window | Time | Peak memory |
|---|---|---|---|
| 7 days | 594k | 0.5 s | 240 MiB |
| 31 days | 2.6M | 1.6 s | 810-880 MiB |

Both read every row of the tenant (5.09M rows, 550 MiB), because
`event_time` is not in the sorting key. With the default 1 GiB
`max_memory_usage`, a tenant with more than about 3M events in one window gets
`query_too_broad`; reduce the window or raise the limit.

Counting with `uniqExactIf(dedup_key, …)` per bucket, as the actor and session
summaries do, was measured as the alternative. It is not cheaper (370 MiB at
7 days, and the 31-day window exceeded 1 GiB), and on the data above it
counted 178 events as failed that are not failed in their canonical copy,
so its outcome counts no longer added up to the total.

## Known limitations

- `event_time` is not in the table's sorting key (`ORDER BY (tenant_id,
  dedup_key)`), so time filters do not prune data. Tenant-wide listings read
  all of the tenant's rows. Because `dedup_key` is a hash, one actor's or
  session's rows are spread over all of the tenant's granules, so the
  bloom-filter indexes only help for rare identifiers: `/actors/{id}` for an
  actor with 80k events still reads every row of a 5M-row tenant (about 0.5 s,
  670 MiB, no `event_json`). Large tenants need a projection or a time-ordered
  table before these queries scale. This service does not change the schema.
- A status-filtered `/sessions` listing whose window does not reach the present
  scans the tenant once more to find the active sessions.
- `session_id` is not namespaced by source in the contract. Two producers of
  one tenant that send the same `session_id` are reported as one session
  (`source_ids` and `source_applications` show this). Uniqueness across
  sources cannot be checked from the stored data.
- Replays are assumed to carry identical content. If a producer re-sends an
  event `id` with a different `time`, the copies share a `dedup_key` but sort
  at different positions, and both can appear in activity pages until
  ReplacingMergeTree merges them.
- Actor-scoped listings without `from`/`to` are read against live data; a
  session that gains events between pages can move ahead of the cursor.
- Windowed summaries (`started_at`, counts, `actor_ids`) cover only the
  window's events, so a session crossing the window start shows a later
  `started_at` than `/sessions/{id}`.
- The dashboard chooses each event's canonical copy among the copies **inside
  the window**. A replay that moved an event's `event_time` across a window
  boundary is counted in the window that holds a copy, so two adjacent windows
  can both count it until ReplacingMergeTree merges the copies.
- Like every tenant-wide read, the dashboard reads all of the tenant's rows
  (`event_time` is not in the sorting key), and a 31-day window aggregates
  every event in it on each request. There is no cache or pre-aggregation.
- Actor type, channel, platform, screen, page, navigation, stage and device
  cannot be filtered or summarized until the event contract defines them.
- Cursors are not signed. They only encode a position inside the caller's own
  tenant-scoped result, and are bound to the tenant and filters by a hash.
- In Compose, the trusted-proxy networks default to the private ranges Docker
  assigns to bridge networks, because Envoy's container IP is not fixed. Any
  container on that network can therefore reach the API directly.
