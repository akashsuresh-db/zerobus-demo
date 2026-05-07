#!/usr/bin/env bash
# Generates scoped Zerobus OAuth tokens for each signal type.
# Requires DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET to be set.
# Usage: source get_tokens.sh
set -euo pipefail

: "${DATABRICKS_CLIENT_ID:?DATABRICKS_CLIENT_ID is required}"
: "${DATABRICKS_CLIENT_SECRET:?DATABRICKS_CLIENT_SECRET is required}"
: "${WORKSPACE_URL:=e2-demo-field-eng.cloud.databricks.com}"
: "${WORKSPACE_ID:=1444828305810485}"
: "${CATALOG:=akash_s_otel}"
: "${SCHEMA:=otel}"
: "${TABLE_PREFIX:=akash_s}"
: "${REGION:=us-west-2}"

get_token() {
  local table="$1"
  local auth_details
  auth_details=$(cat <<EOF
[{
  "type": "unity_catalog_privileges",
  "privileges": ["USE CATALOG"],
  "object_type": "CATALOG",
  "object_full_path": "$CATALOG"
},{
  "type": "unity_catalog_privileges",
  "privileges": ["USE SCHEMA"],
  "object_type": "SCHEMA",
  "object_full_path": "$CATALOG.$SCHEMA"
},{
  "type": "unity_catalog_privileges",
  "privileges": ["SELECT", "MODIFY"],
  "object_type": "TABLE",
  "object_full_path": "$CATALOG.$SCHEMA.$table"
}]
EOF
)
  curl -s -X POST \
    -u "${DATABRICKS_CLIENT_ID}:${DATABRICKS_CLIENT_SECRET}" \
    -d "grant_type=client_credentials" \
    -d "scope=all-apis" \
    -d "resource=api://databricks/workspaces/${WORKSPACE_ID}/zerobusDirectWriteApi" \
    --data-urlencode "authorization_details=${auth_details}" \
    "https://${WORKSPACE_URL}/oidc/v1/token" | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])"
}

echo "Generating Zerobus tokens..."
export TOKEN_SPANS=$(get_token "${TABLE_PREFIX}_otel_spans")
export TOKEN_LOGS=$(get_token "${TABLE_PREFIX}_otel_logs")
export TOKEN_METRICS=$(get_token "${TABLE_PREFIX}_otel_metrics")

echo "TOKEN_SPANS   : ${TOKEN_SPANS:0:20}..."
echo "TOKEN_LOGS    : ${TOKEN_LOGS:0:20}..."
echo "TOKEN_METRICS : ${TOKEN_METRICS:0:20}..."
echo "Tokens exported. Run: python3 telemetry_app.py"
