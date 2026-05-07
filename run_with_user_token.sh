#!/usr/bin/env bash
# Quick-start: runs the app using your current Databricks CLI session token.
# Token expires in ~1 hour. For long-running use, set up a service principal
# and use get_tokens.sh instead.
set -euo pipefail

WORKSPACE_ID="1444828305810485"
REGION="us-west-2"
CATALOG="akash_s_otel"
SCHEMA="otel"
TABLE_PREFIX="akash_s"

echo "Fetching token from Databricks CLI..."
TOKEN=$(databricks --profile e2-demo-west auth token --output json | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")

export WORKSPACE_ID
export REGION
export CATALOG
export SCHEMA
export TABLE_PREFIX
export TOKEN_SPANS="$TOKEN"
export TOKEN_LOGS="$TOKEN"
export TOKEN_METRICS="$TOKEN"
export OTEL_SERVICE_NAME="akash-otel-demo"

echo "Token acquired. Starting telemetry app..."
python3 "$(dirname "$0")/telemetry_app.py"
