
#!/bin/sh
set -eu

BASE_URL="${OBSERVA_BASE_URL:-https://127.0.0.1:8443}"
CORS_ORIGIN="${OBSERVA_CORS_ALLOWED_ORIGIN:-http://localhost:5173}"
TEST_JWT="${OBSERVA_TEST_JWT:-}"
INSECURE="${OBSERVA_CURL_INSECURE:-true}"
QUERY_WAIT_SECONDS="${OBSERVA_QUERY_WAIT_SECONDS:-90}"

CONNECT_TIMEOUT=3
MAX_TIME=15

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' 0

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

pass() {
    echo "PASS: $*"
}

# Execute a request and return its HTTP status code.
# Response body and headers are written to the supplied files.
request() {
    body_file="$1"
    headers_file="$2"
    shift 2

    if [ "$INSECURE" = "true" ]; then
        curl --insecure \
            --connect-timeout "$CONNECT_TIMEOUT" \
            --max-time "$MAX_TIME" \
            --silent --show-error \
            -D "$headers_file" \
            -o "$body_file" \
            -w '%{http_code}' \
            "$@"
    else
        curl \
            --connect-timeout "$CONNECT_TIMEOUT" \
            --max-time "$MAX_TIME" \
            --silent --show-error \
            -D "$headers_file" \
            -o "$body_file" \
            -w '%{http_code}' \
            "$@"
    fi
}

status() {
    request /dev/null /dev/null "$@"
}

# Wait for a gateway endpoint to return the expected status.
wait_for_status() {
    path="$1"
    expected="$2"
    tries=0
    actual="000"

    while [ "$tries" -lt 60 ]; do
        if actual="$(status "$BASE_URL$path" 2>/dev/null)"; then
            :
        else
            actual="000"
        fi

        if [ "$actual" = "$expected" ]; then
            pass "$path returned HTTP $actual"
            return 0
        fi

        tries=$((tries + 1))
        sleep 1
    done

    fail "$path returned HTTP $actual after ${tries}s; expected $expected"
}

# Assert an HTTP response code.
expect_status() {
    expected="$1"
    description="$2"
    shift 2

    if actual="$(status "$@" 2>/dev/null)"; then
        :
    else
        actual="000"
    fi

    [ "$actual" = "$expected" ] ||
        fail "$description returned HTTP $actual; expected $expected"

    pass "$description returned HTTP $actual"
}

# Verify a browser preflight request.
assert_preflight() {
    path="$1"
    method="$2"
    requested_headers="$3"

    if actual="$(request "$TMP_DIR/cors-body" "$TMP_DIR/cors-headers" \
        -X OPTIONS \
        -H "Origin: $CORS_ORIGIN" \
        -H "Access-Control-Request-Method: $method" \
        -H "Access-Control-Request-Headers: $requested_headers" \
        "$BASE_URL$path")"; then
        :
    else
        actual="000"
    fi

    [ "$actual" = "200" ] ||
        fail "CORS preflight $path returned HTTP $actual; expected 200"

    grep -Fqi "access-control-allow-origin: $CORS_ORIGIN" \
        "$TMP_DIR/cors-headers" ||
        fail "CORS did not allow origin $CORS_ORIGIN for $path"

    grep -Eiq "^access-control-allow-methods:.*${method}" \
        "$TMP_DIR/cors-headers" ||
        fail "CORS did not allow method $method for $path"

    grep -Eiq '^access-control-allow-headers:.*authorization' \
        "$TMP_DIR/cors-headers" ||
        fail "CORS did not allow the Authorization header"

    pass "CORS preflight $method $path accepted for $CORS_ORIGIN"
}

echo "Testing Observa through $BASE_URL"

# 1. Gateway and ingestion health.
wait_for_status /health/live 200
wait_for_status /health/ready 200

# 2. Authentication enforcement.
expect_status 401 "Unauthenticated event ingestion" \
    -X POST \
    -H 'Content-Type: application/cloudevents+json' \
    --data '{"specversion":"1.0"}' \
    "$BASE_URL/v1/events"

expect_status 401 "Unauthenticated query" \
    "$BASE_URL/api/v1/actors/integration-smoke-user/activities"

expect_status 401 "Invalid JWT rejection" \
    -H 'Authorization: Bearer invalid.invalid.invalid' \
    "$BASE_URL/api/v1/actors/integration-smoke-user/activities"

# 3. CORS preflight.
assert_preflight \
    /v1/events \
    POST \
    authorization,content-type

assert_preflight \
    /api/v1/actors/integration-smoke-user/activities \
    GET \
    authorization

# 4. Disallowed origin must not receive CORS permission.
if actual="$(request "$TMP_DIR/denied-body" "$TMP_DIR/denied-headers" \
    -X OPTIONS \
    -H 'Origin: https://not-allowed.invalid' \
    -H 'Access-Control-Request-Method: GET' \
    -H 'Access-Control-Request-Headers: authorization' \
    "$BASE_URL/api/v1/actors/integration-smoke-user/activities")"; then
    :
else
    actual="000"
fi

[ "$actual" = "200" ] ||
    fail "Disallowed-origin preflight returned HTTP $actual; expected 200"

if grep -Eiq '^access-control-allow-origin:' "$TMP_DIR/denied-headers"; then
    fail "Disallowed origin received Access-Control-Allow-Origin"
fi

pass "Disallowed origin receives no CORS permission"

# 5. Full authenticated ingestion and query test.
if [ -n "$TEST_JWT" ]; then

    event_id="integration-$(date -u +%Y%m%dT%H%M%SZ)-$$"
    event_time="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    user_id="integration-user-$$"
    session_id="integration-session-$$"

    cat > "$TMP_DIR/event.json" <<EOF
{
  "specversion": "1.0",
  "id": "$event_id",
  "source": "https://integration.observa.local/smoke",
  "type": "com.observa.user_action",
  "time": "$event_time",
  "datacontenttype": "application/json",
  "dataschema": "https://somesh2406.github.io/observa-event-contracts/schemas/event-data-v1.schema.json",
  "data": {
    "event_name": "integration.smoke",
    "outcome": "succeeded",
    "context": {
      "user_id": "$user_id",
      "session_id": "$session_id"
    },
    "attributes": {
      "test_suite": "integration"
    }
  }
}
EOF

    if actual="$(request "$TMP_DIR/ingest-body" "$TMP_DIR/ingest-headers" \
        -X POST \
        -H "Origin: $CORS_ORIGIN" \
        -H "Authorization: Bearer $TEST_JWT" \
        -H 'Content-Type: application/cloudevents+json' \
        --data-binary @"$TMP_DIR/event.json" \
        "$BASE_URL/v1/events")"; then
        :
    else
        actual="000"
    fi

    [ "$actual" = "202" ] ||
        fail "Authenticated ingestion returned HTTP $actual; expected 202. Response: $(cat "$TMP_DIR/ingest-body")"

    grep -Fqi "access-control-allow-origin: $CORS_ORIGIN" \
        "$TMP_DIR/ingest-headers" ||
        fail "Authenticated ingestion response is missing its CORS origin header"

    pass "Authenticated event accepted by ingestion: $event_id"

    # Poll because Kafka processing and ClickHouse projection are asynchronous.
    found=false
    tries=0

    while [ "$tries" -lt "$QUERY_WAIT_SECONDS" ]; do

        if query_status="$(request "$TMP_DIR/query-body" "$TMP_DIR/query-headers" \
            -H "Authorization: Bearer $TEST_JWT" \
            "$BASE_URL/api/v1/actors/$user_id/activities?limit=20")"; then
            :
        else
            query_status="000"
        fi

        if [ "$query_status" = "200" ] &&
            grep -Fq "\"event_id\":\"$event_id\"" "$TMP_DIR/query-body"; then
            found=true
            break
        fi

        tries=$((tries + 1))
        sleep 1
    done

    [ "$found" = "true" ] ||
        fail "Event $event_id was accepted but did not become queryable within ${QUERY_WAIT_SECONDS}s"

    pass "Event processed and visible through the query API"

else
    echo "SKIP: Authenticated ingestion/query test."
    echo "Set OBSERVA_TEST_JWT to run it."
fi

echo ""
echo "PASS: Observa gateway integration smoke tests completed"
