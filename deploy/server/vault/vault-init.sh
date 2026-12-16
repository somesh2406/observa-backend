#!/bin/sh
set -eu

: "${VAULT_ADDR:?VAULT_ADDR is required}"
: "${VAULT_ADMIN_TOKEN:?VAULT_ADMIN_TOKEN is required}"
: "${KAFKA_INGESTION_USERNAME:?KAFKA_INGESTION_USERNAME is required}"
: "${KAFKA_INGESTION_PASSWORD:?KAFKA_INGESTION_PASSWORD is required}"

export VAULT_TOKEN="$VAULT_ADMIN_TOKEN"
KV_PATH="${OBSERVA_VAULT_KV_V2_PATH:-observa/ingestion}"
TOKEN_FILE="/vault-token/token"

# 1. Wait until Vault is reachable and unsealed
until vault status >/dev/null 2>&1; do
  echo "Waiting for Vault at $VAULT_ADDR..."
  sleep 2
done

# 2. Ensure KV v2 is enabled at secret/ (ignore error if already mounted)
if ! vault secrets list -format=json | grep -q '"secret/"'; then
  vault secrets enable -path=secret kv-v2
fi

# 3. Write Kafka SASL credentials to Vault
vault kv put "secret/${KV_PATH}" \
  kafka_username="${KAFKA_INGESTION_USERNAME}" \
  kafka_password="${KAFKA_INGESTION_PASSWORD}"

# 4. Write read-only policy from the mounted HCL file
vault policy write observa-ingestion /vault-config/observa-ingestion-policy.hcl

# 5. Reuse existing valid token, or create a new read-only token
if [ -s "$TOKEN_FILE" ] && VAULT_TOKEN="$(cat "$TOKEN_FILE")" vault token lookup >/dev/null 2>&1; then
  echo "Existing ingestion Vault token is still valid."
else
  VAULT_TOKEN="$VAULT_ADMIN_TOKEN" vault token create \
    -field=token \
    -policy=observa-ingestion \
    -period=720h | tr -d '\r\n' > "$TOKEN_FILE"
  chmod 0644 "$TOKEN_FILE"
  echo "Created new read-only ingestion Vault token."
fi