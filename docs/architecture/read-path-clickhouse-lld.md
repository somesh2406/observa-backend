# ClickHouse Read Path — Low-Level Design

## Package layout

- `services/query-api/cmd/query-api`: environment configuration, HTTP server lifecycle, graceful shutdown.
- `services/query-api/internal/api`: routes, tenant-header validation, request validation, pagination, and HTTP errors.
- `services/query-api/internal/clickhouse`: ClickHouse HTTP client, parameterized SQL, logical-event projection, cursor codec, and response models.

## Query flow

1. Envoy validates JWT for `/v1/*` and maps verified `tenant_id` to `X-Observa-Tenant`.
2. The API rejects missing, blank, oversized, or control/whitespace-containing tenant values.
3. The handler validates path identifiers, optional time bounds, page size, and cursor.
4. The repository builds SQL only from fixed query fragments. All user values are bound with ClickHouse `{name:Type}` parameters.
5. The inner projection applies the tenant predicate before aggregation and groups by tenant/dedup key.
6. The outer query applies the endpoint-specific filter and optional time/cursor predicates.
7. Application/user activity results are ordered by event time and dedup key descending; session timelines are ordered ascending. One extra row determines whether a next cursor exists.
8. The API returns event JSON as a parsed JSON object, not a quoted JSON string.

## SQL shape

```sql
SELECT *
FROM (
  SELECT tenant_id, dedup_key,
         tupleElement(latest, 1) AS event_id,
         tupleElement(latest, 2) AS event_name,
         tupleElement(latest, 3) AS event_time,
         tupleElement(latest, 4) AS event_json
  FROM (
    SELECT tenant_id, dedup_key,
           argMax(tuple(event_id, event_name, event_time, event_json), version) AS latest
    FROM observa.normalized_events
    WHERE tenant_id = {tenant_id:String}
    GROUP BY tenant_id, dedup_key
  )
) AS logical_events
WHERE business_application_id = {application_id:String}
ORDER BY event_time DESC, dedup_key DESC
LIMIT {limit:UInt32}
FORMAT JSON;
```

The production list projection selects normalized summary fields only; event detail adds the original
`event_json`, Kafka origin coordinates, contract version, and raw-evidence reference fields. Both use
one `argMax(tuple(...), version)` so all selected fields originate from the same physical row.
The database/table identifiers are validated against a strict identifier pattern because ClickHouse
query parameters bind values, not SQL identifiers.

## API contract

| Method and path                                 | Repository filter             | Success                      |
| ----------------------------------------------- | ----------------------------- | ---------------------------- |
| `GET /v1/applications/{applicationID}/activity` | `business_application_id`     | `200 Page`                   |
| `GET /v1/sessions/{sessionID}/timeline`         | `session_id`                  | `200 Page`                   |
| `GET /v1/users/{userID}/activity`               | `user_id`                     | `200 Page`                   |
| `GET /v1/events/{eventID}`                      | `event_id`, optional `source` | `200 Event`, `404`, or `409` |

List query parameters: `limit`, `from`, `to`, `cursor`. All list endpoints use the same stable
keyset pagination contract. Detail returns `409` if the CloudEvents ID is ambiguous within the tenant
and no source is supplied.

## Security controls

- Tenant is taken exclusively from the gateway-verified header.
- No tenant parameter is accepted from callers.
- Tenant filtering for data reads is embedded in the inner logical projection so it applies before aggregation.
- All filter values use ClickHouse typed query parameters.
- Database and table names are validated before interpolation.
- Service is private to the Compose network; Envoy is the public entry point.
- Responses set `Cache-Control: no-store` because activity/event data may be sensitive.
- ClickHouse errors are not reflected to API clients.
- Production must supply a SELECT-only ClickHouse principal and inject credentials through its secret manager; local Compose reuses the configured local ClickHouse account for simplicity.

## Limits

- Default page size: 50.
- Compose maximum page size: 200.
- Hard maximum: 1000.
- ClickHouse request timeout: 10 seconds by default.
- Query execution limit: 8 seconds.
- ClickHouse result row limit: 1001.
- HTTP list handler deadline: 12 seconds.

## Consistency

The query API reads the live ClickHouse projection. An ingestion `202 Accepted` means Kafka accepted
the event; it does not guarantee that the processing consumer has written the ClickHouse row yet.
Callers must tolerate short read-after-write lag. The logical projection deduplicates replayed rows
by `dedup_key` and chooses the latest `version`.

## Query cost and schema considerations

The current ClickHouse table has bloom-filter indexes for `user_id` and `session_id`, but no dedicated
skipping index for `business_application_id` or `event_id`. Application Activity and Event Detail can
therefore scan more rows within a tenant. The query execution limit is intentionally bounded; a
latency failure is surfaced as a generic `502`. Add indexes or a dedicated serving projection only
through a separately reviewed ClickHouse migration backed by workload measurements. The query API
does not alter the table schema at startup.

## Tests

- API tests cover tenant requirement, verified tenant propagation, all three list routes, detail
  source disambiguation, pagination validation, and health endpoints.
- Repository tests cover mandatory tenant SQL predicate, bound values (including SQL-injection-like
  tenant strings), cursor encoding/decoding, and identifier validation.
- A real ClickHouse integration test is still required in CI/local acceptance to validate SQL syntax,
  ClickHouse 25.8 JSON response shape, and query plans against the actual table.
