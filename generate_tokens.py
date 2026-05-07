#!/usr/bin/env python3
"""
Generate scoped Zerobus OAuth tokens for each signal table.
Run once before starting telemetry_app.py. Tokens expire in ~1 hour.

Requires:
  DATABRICKS_CLIENT_ID     — service principal app ID (d01a4a8d-2f83-40c8-9d4d-239713752dca)
  DATABRICKS_CLIENT_SECRET — created via Databricks UI (Settings → Service Principals
                             → akash-s-otel-ingest → OAuth → Generate secret)
"""
import os, sys, json, urllib.request, urllib.parse, urllib.error

WORKSPACE_URL = "e2-demo-field-eng.cloud.databricks.com"
WORKSPACE_ID  = "1444828305810485"
CATALOG       = "akash_s_otel"
SCHEMA        = "otel"
TABLE_PREFIX  = "akash_s"

CLIENT_ID     = os.environ.get("DATABRICKS_CLIENT_ID",     "d01a4a8d-2f83-40c8-9d4d-239713752dca")
CLIENT_SECRET = os.environ.get("DATABRICKS_CLIENT_SECRET", "")

if not CLIENT_SECRET:
    print("ERROR: DATABRICKS_CLIENT_SECRET not set.")
    print()
    print("To get it:")
    print("  1. Go to https://e2-demo-field-eng.cloud.databricks.com")
    print("  2. Settings → Service Principals → akash-s-otel-ingest")
    print("  3. Click 'Generate secret' under OAuth section")
    print("  4. export DATABRICKS_CLIENT_SECRET=<secret>")
    sys.exit(1)


def get_zerobus_token(table_full_name: str) -> str:
    auth_details = json.dumps([
        {"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"],
         "object_type": "CATALOG", "object_full_path": CATALOG},
        {"type": "unity_catalog_privileges", "privileges": ["USE SCHEMA"],
         "object_type": "SCHEMA", "object_full_path": f"{CATALOG}.{SCHEMA}"},
        {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
         "object_type": "TABLE", "object_full_path": table_full_name},
    ])
    params = urllib.parse.urlencode({
        "grant_type":          "client_credentials",
        "scope":               "all-apis",
        "resource":            f"api://databricks/workspaces/{WORKSPACE_ID}/zerobusDirectWriteApi",
        "authorization_details": auth_details,
    }).encode()
    req = urllib.request.Request(
        f"https://{WORKSPACE_URL}/oidc/v1/token",
        data=params,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST"
    )
    # Basic auth with client credentials
    import base64
    creds = base64.b64encode(f"{CLIENT_ID}:{CLIENT_SECRET}".encode()).decode()
    req.add_header("Authorization", f"Basic {creds}")

    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read())["access_token"]
    except urllib.error.HTTPError as e:
        print(f"Token error for {table_full_name}: HTTP {e.code} {e.read().decode()[:300]}")
        sys.exit(1)


tables = {
    "spans":   f"{CATALOG}.{SCHEMA}.{TABLE_PREFIX}_otel_spans",
    "logs":    f"{CATALOG}.{SCHEMA}.{TABLE_PREFIX}_otel_logs",
    "metrics": f"{CATALOG}.{SCHEMA}.{TABLE_PREFIX}_otel_metrics",
}

print("Generating Zerobus OAuth tokens...")
tokens = {}
for signal, table in tables.items():
    token = get_zerobus_token(table)
    tokens[signal] = token
    print(f"  {signal:8s}: {token[:30]}...")

# Write to .env file for the app to source
env_path = os.path.join(os.path.dirname(__file__), ".env.tokens")
with open(env_path, "w") as f:
    f.write(f"export WORKSPACE_ID={WORKSPACE_ID}\n")
    f.write(f"export REGION=us-west-2\n")
    f.write(f"export CATALOG={CATALOG}\n")
    f.write(f"export SCHEMA={SCHEMA}\n")
    f.write(f"export TABLE_PREFIX={TABLE_PREFIX}\n")
    f.write(f"export TOKEN_SPANS={tokens['spans']}\n")
    f.write(f"export TOKEN_LOGS={tokens['logs']}\n")
    f.write(f"export TOKEN_METRICS={tokens['metrics']}\n")

print(f"\nTokens written to {env_path}")
print("Run: source .env.tokens && python3 telemetry_app.py")
