#!/bin/sh
# Idempotent Polaris (1.8.0) setup for the development processing-consumer:
#
#   catalog         POLARIS_CATALOG   (INTERNAL, S3 on RustFS, vended credentials)
#   catalog role    POLARIS_CATALOG_ROLE, granted only the privileges the
#                   processing-consumer's Iceberg writer needs
#   principal role  POLARIS_PRINCIPAL_ROLE, assigned the catalog role
#   principal       POLARIS_PRINCIPAL, assigned the principal role, with the
#                   client id/secret the processing-consumer is configured with
#
# Existing resources are verified, never silently accepted or modified.
# Secrets are read from the environment only. They are never printed, never
# passed as command-line arguments and never written outside the tmpfs work
# directory, which is removed on exit.
set -eu

: "${POLARIS_URL:?POLARIS_URL is required}"
: "${POLARIS_REALM:?POLARIS_REALM is required}"
: "${POLARIS_ROOT_CLIENT_ID:?POLARIS_ROOT_CLIENT_ID is required}"
: "${POLARIS_ROOT_CLIENT_SECRET:?POLARIS_ROOT_CLIENT_SECRET is required}"
: "${POLARIS_CATALOG:?POLARIS_CATALOG is required}"
: "${POLARIS_STORAGE_BASE:?POLARIS_STORAGE_BASE is required}"
: "${POLARIS_STORAGE_ENDPOINT:?POLARIS_STORAGE_ENDPOINT is required}"
: "${POLARIS_STORAGE_ENDPOINT_INTERNAL:?POLARIS_STORAGE_ENDPOINT_INTERNAL is required}"
: "${POLARIS_STORAGE_REGION:?POLARIS_STORAGE_REGION is required}"
: "${POLARIS_CATALOG_ROLE:?POLARIS_CATALOG_ROLE is required}"
: "${POLARIS_PRINCIPAL_ROLE:?POLARIS_PRINCIPAL_ROLE is required}"
: "${POLARIS_PRINCIPAL:?POLARIS_PRINCIPAL is required}"
: "${POLARIS_PRINCIPAL_CLIENT_ID:?POLARIS_PRINCIPAL_CLIENT_ID is required}"
: "${POLARIS_PRINCIPAL_CLIENT_SECRET:?POLARIS_PRINCIPAL_CLIENT_SECRET is required}"

# Privileges required by the processing-consumer (Polaris RbacOperationSemantics):
#   NAMESPACE_EXISTS -> NAMESPACE_LIST         CREATE_NAMESPACE -> NAMESPACE_CREATE
#   TABLE_EXISTS     -> TABLE_LIST             CREATE_TABLE_*   -> TABLE_CREATE (+ TABLE_WRITE_DATA)
#   LOAD_TABLE_WITH_WRITE_DELEGATION -> TABLE_WRITE_DATA
#   UPDATE_TABLE (schema evolution, appends) -> TABLE_WRITE_PROPERTIES
# No drop or access-management privileges are granted.
PRIVILEGES="NAMESPACE_LIST NAMESPACE_CREATE TABLE_LIST TABLE_CREATE TABLE_WRITE_PROPERTIES TABLE_WRITE_DATA"

API="${POLARIS_URL}/api/management/v1"
TOKEN_URL="${POLARIS_URL}/api/catalog/v1/oauth/tokens"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/polaris-setup.XXXXXX")
trap 'rm -rf "$WORK"' EXIT INT TERM
RESP="$WORK/response"
AUTH="$WORK/auth.cfg"
STATUS=""

log() { printf 'polaris-setup: %s\n' "$*"; }

# Prints the status and a bounded error summary from the last response.
# Only error responses are printed; they do not contain credentials.
fail() {
  printf 'polaris-setup: ERROR: %s (HTTP %s)\n' "$1" "${STATUS:-none}" >&2
  if [ -s "$RESP" ]; then
    jq -c '.error // .' "$RESP" 2>/dev/null | head -c 1000 >&2 || head -c 1000 "$RESP" >&2
    printf '\n' >&2
  fi
  exit 1
}

# curl with bounded timeouts. Never prints response bodies.
http() {
  curl --silent --show-error --connect-timeout 5 --max-time 30 \
    --output "$RESP" --write-out '%{http_code}' "$@"
}

# request METHOD URL [BODY_FILE]; authenticated with the current token.
request() {
  _method=$1
  _url=$2
  _body=${3:-}
  : > "$RESP"
  if [ -n "$_body" ]; then
    STATUS=$(http --config "$AUTH" -X "$_method" -H 'Accept: application/json' \
      -H 'Content-Type: application/json' --data-binary "@$_body" "$_url") ||
      fail "$_method $_url could not be sent"
  else
    STATUS=$(http --config "$AUTH" -X "$_method" -H 'Accept: application/json' "$_url") ||
      fail "$_method $_url could not be sent"
  fi
}

# token ID_VAR SECRET_VAR: requests a token with the credentials held in the
# named environment variables. Returns non-zero if they are rejected.
token() {
    _id_var=$1
    _secret_var=$2

    _client_id=$(printenv "$_id_var") || return 1
    _client_secret=$(printenv "$_secret_var") || return 1

    # Keep credentials out of the curl command line.
    jq -nr --arg user "$_client_id:$_client_secret" \
        '"user = " + ($user | @json)' \
        > "$WORK/oauth-auth.cfg"

    chmod 600 "$WORK/oauth-auth.cfg"

    : > "$RESP"

    STATUS=$(http \
        --config "$WORK/oauth-auth.cfg" \
        -X POST \
        -H "Polaris-Realm: ${POLARIS_REALM}" \
        -H 'Content-Type: application/x-www-form-urlencoded' \
        --data-urlencode 'grant_type=client_credentials' \
        --data-urlencode 'scope=PRINCIPAL_ROLE:ALL' \
        "$TOKEN_URL") || STATUS=000

    rm -f "$WORK/oauth-auth.cfg"

    unset _client_id _client_secret

    [ "$STATUS" = "200" ] || return 1

    _token=$(jq -r '.access_token // empty' "$RESP")
    : > "$RESP"

    [ -n "$_token" ] || return 1

    printf 'header = "Authorization: Bearer %s"\nheader = "Polaris-Realm: %s"\n' \
        "$_token" "$POLARIS_REALM" > "$AUTH"

    chmod 600 "$AUTH"
} 

body() { # body FILE JQ_PROGRAM: builds a JSON request body from the environment
  jq -n "$2" > "$1"
}

# ensure_named KIND GET_URL CREATE_URL BODY_FILE: creates a named resource if it
# is missing. A concurrent 409 is accepted only once the resource is readable.
ensure_named() {
  request GET "$2"
  case "$STATUS" in
    200) log "$1 exists"; return 0 ;;
    404) ;;
    *) fail "could not read $1" ;;
  esac
  request POST "$3" "$4"
  case "$STATUS" in
    201) log "$1 created"; : > "$RESP" ;; # response may contain credentials
    409)
      request GET "$2"
      [ "$STATUS" = "200" ] || fail "$1 reported as existing but cannot be read"
      log "$1 exists (created concurrently)"
      ;;
    *) fail "could not create $1" ;;
  esac
}

uri() { jq -rn --arg v "$1" '$v | @uri'; }

CATALOG=$(uri "$POLARIS_CATALOG")
CATALOG_ROLE=$(uri "$POLARIS_CATALOG_ROLE")
PRINCIPAL_ROLE=$(uri "$POLARIS_PRINCIPAL_ROLE")
PRINCIPAL=$(uri "$POLARIS_PRINCIPAL")

# --- 1. Authenticate as the bootstrap root principal (bounded wait).
attempt=0
until token POLARIS_ROOT_CLIENT_ID POLARIS_ROOT_CLIENT_SECRET; do
  attempt=$((attempt + 1))
  [ "$attempt" -lt 30 ] || fail "root principal could not obtain a token"
  sleep 2
done
log "authenticated as the root principal in realm ${POLARIS_REALM}"

# --- 2. Catalog: create, or verify that the existing one matches.
CATALOG_CHECK='
  def norm: rtrimstr("/");
  .type == "INTERNAL"
  and (.properties["default-base-location"] | norm) == (env.POLARIS_STORAGE_BASE | norm)
  and .storageConfigInfo.storageType == "S3"
  and .storageConfigInfo.endpoint == env.POLARIS_STORAGE_ENDPOINT
  and .storageConfigInfo.endpointInternal == env.POLARIS_STORAGE_ENDPOINT_INTERNAL
  and .storageConfigInfo.region == env.POLARIS_STORAGE_REGION
  and .storageConfigInfo.pathStyleAccess == true
  and (.storageConfigInfo.stsUnavailable // false) == false
  and any(.storageConfigInfo.allowedLocations[]?; norm == (env.POLARIS_STORAGE_BASE | norm))'

body "$WORK/catalog.json" '{
  catalog: {
    name: env.POLARIS_CATALOG,
    type: "INTERNAL",
    readOnly: false,
    properties: { "default-base-location": env.POLARIS_STORAGE_BASE },
    storageConfigInfo: {
      storageType: "S3",
      allowedLocations: [env.POLARIS_STORAGE_BASE],
      region: env.POLARIS_STORAGE_REGION,
      endpoint: env.POLARIS_STORAGE_ENDPOINT,
      endpointInternal: env.POLARIS_STORAGE_ENDPOINT_INTERNAL,
      pathStyleAccess: true
    }
  }
}'
ensure_named "catalog ${POLARIS_CATALOG}" "$API/catalogs/$CATALOG" "$API/catalogs" "$WORK/catalog.json"
request GET "$API/catalogs/$CATALOG"
[ "$STATUS" = "200" ] || fail "could not read catalog ${POLARIS_CATALOG}"
jq -e "$CATALOG_CHECK" "$RESP" > /dev/null ||
  fail "catalog ${POLARIS_CATALOG} exists with a different configuration; refusing to modify it"

# --- 3. Catalog role and its grants.
body "$WORK/catalog-role.json" '{ catalogRole: { name: env.POLARIS_CATALOG_ROLE } }'
ensure_named "catalog role ${POLARIS_CATALOG_ROLE}" \
  "$API/catalogs/$CATALOG/catalog-roles/$CATALOG_ROLE" \
  "$API/catalogs/$CATALOG/catalog-roles" "$WORK/catalog-role.json"

request GET "$API/catalogs/$CATALOG/catalog-roles/$CATALOG_ROLE/grants"
[ "$STATUS" = "200" ] || fail "could not list grants of catalog role ${POLARIS_CATALOG_ROLE}"
cp "$RESP" "$WORK/grants.json"
for privilege in $PRIVILEGES; do
  if jq -e --arg p "$privilege" \
    'any(.grants[]?; .type == "catalog" and .privilege == $p)' "$WORK/grants.json" > /dev/null; then
    continue
  fi
  jq -n --arg p "$privilege" '{ grant: { type: "catalog", privilege: $p } }' > "$WORK/grant.json"
  request PUT "$API/catalogs/$CATALOG/catalog-roles/$CATALOG_ROLE/grants" "$WORK/grant.json"
  [ "$STATUS" = "201" ] || fail "could not grant ${privilege} to ${POLARIS_CATALOG_ROLE}"
  log "granted ${privilege} on catalog ${POLARIS_CATALOG}"
done

# --- 4. Principal role, assigned the catalog role.
body "$WORK/principal-role.json" '{ principalRole: { name: env.POLARIS_PRINCIPAL_ROLE } }'
ensure_named "principal role ${POLARIS_PRINCIPAL_ROLE}" \
  "$API/principal-roles/$PRINCIPAL_ROLE" "$API/principal-roles" "$WORK/principal-role.json"

request GET "$API/principal-roles/$PRINCIPAL_ROLE/catalog-roles/$CATALOG"
[ "$STATUS" = "200" ] || fail "could not list catalog roles of ${POLARIS_PRINCIPAL_ROLE}"
if ! jq -e 'any(.roles[]?; .name == env.POLARIS_CATALOG_ROLE)' "$RESP" > /dev/null; then
  request PUT "$API/principal-roles/$PRINCIPAL_ROLE/catalog-roles/$CATALOG" "$WORK/catalog-role.json"
  [ "$STATUS" = "201" ] || fail "could not assign ${POLARIS_CATALOG_ROLE} to ${POLARIS_PRINCIPAL_ROLE}"
  log "assigned catalog role ${POLARIS_CATALOG_ROLE} to ${POLARIS_PRINCIPAL_ROLE}"
fi

# --- 5. Principal, assigned the principal role.
body "$WORK/principal.json" '{ principal: { name: env.POLARIS_PRINCIPAL }, credentialRotationRequired: false }'
ensure_named "principal ${POLARIS_PRINCIPAL}" \
  "$API/principals/$PRINCIPAL" "$API/principals" "$WORK/principal.json"

request GET "$API/principals/$PRINCIPAL/principal-roles"
[ "$STATUS" = "200" ] || fail "could not list principal roles of ${POLARIS_PRINCIPAL}"
if ! jq -e 'any(.roles[]?; .name == env.POLARIS_PRINCIPAL_ROLE)' "$RESP" > /dev/null; then
  request PUT "$API/principals/$PRINCIPAL/principal-roles" "$WORK/principal-role.json"
  [ "$STATUS" = "201" ] || fail "could not assign ${POLARIS_PRINCIPAL_ROLE} to ${POLARIS_PRINCIPAL}"
  log "assigned principal role ${POLARIS_PRINCIPAL_ROLE} to ${POLARIS_PRINCIPAL}"
fi

# --- 6. Converge the principal's credentials to the configured development values.
# Keep the root token aside; token() overwrites the auth config.
cp "$AUTH" "$WORK/root-auth.cfg"
if token POLARIS_PRINCIPAL_CLIENT_ID POLARIS_PRINCIPAL_CLIENT_SECRET; then
  log "principal ${POLARIS_PRINCIPAL} already uses the configured credentials"
else
  cp "$WORK/root-auth.cfg" "$AUTH"
  body "$WORK/reset.json" '{ clientId: env.POLARIS_PRINCIPAL_CLIENT_ID, clientSecret: env.POLARIS_PRINCIPAL_CLIENT_SECRET }'
  request POST "$API/principals/$PRINCIPAL/reset" "$WORK/reset.json"
  rm -f "$WORK/reset.json"
  [ "$STATUS" = "200" ] || fail "could not set the credentials of ${POLARIS_PRINCIPAL}"
  : > "$RESP" # the response echoes the credentials
  log "set the configured credentials on principal ${POLARIS_PRINCIPAL}"
  token POLARIS_PRINCIPAL_CLIENT_ID POLARIS_PRINCIPAL_CLIENT_SECRET ||
    fail "principal ${POLARIS_PRINCIPAL} cannot authenticate with the configured credentials"
fi

# --- 7. Verify the processing-consumer's view of the catalog.
request GET "${POLARIS_URL}/api/catalog/v1/config?warehouse=${CATALOG}"
[ "$STATUS" = "200" ] ||
  fail "principal ${POLARIS_PRINCIPAL} cannot access catalog ${POLARIS_CATALOG}"

log "setup complete: catalog ${POLARIS_CATALOG} is ready for principal ${POLARIS_PRINCIPAL}"
