#!/usr/bin/env python3
"""
Query ingested OpenTelemetry data from Unity Catalog tables.
Runs via the Databricks SQL Statement API — no cluster needed.
"""
import subprocess, json, urllib.request, time

HOST         = "https://e2-demo-field-eng.cloud.databricks.com"
WAREHOUSE_ID = "01370556fad60fda"
CATALOG      = "akash_s_otel"
SCHEMA       = "otel"
PREFIX       = "akash_s"

result = subprocess.run(
    ["databricks", "--profile", "e2-demo-west", "auth", "token"],
    capture_output=True, text=True
)
TOKEN = json.loads(result.stdout)["access_token"]


def run_query(label, sql):
    payload = json.dumps({"warehouse_id": WAREHOUSE_ID, "statement": sql, "wait_timeout": "0s"}).encode()
    req = urllib.request.Request(f"{HOST}/api/2.0/sql/statements", data=payload,
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req) as r:
        stmt_id = json.loads(r.read())["statement_id"]

    for _ in range(30):
        time.sleep(2)
        req2 = urllib.request.Request(f"{HOST}/api/2.0/sql/statements/{stmt_id}",
            headers={"Authorization": f"Bearer {TOKEN}"})
        with urllib.request.urlopen(req2) as r2:
            d = json.loads(r2.read())
        state = d.get("status", {}).get("state", "?")
        if state == "SUCCEEDED":
            cols = [c["name"] for c in d.get("manifest", {}).get("schema", {}).get("columns", [])]
            rows = d.get("result", {}).get("data_array", [])
            print(f"\n{'─'*60}")
            print(f"  {label}")
            print(f"{'─'*60}")
            if not rows:
                print("  (no data yet)")
                return
            print("  " + " | ".join(f"{c:25s}" for c in cols[:4]))
            print("  " + "-" * 80)
            for row in rows[:5]:
                print("  " + " | ".join(f"{str(v)[:25]:25s}" for v in row[:4]))
            if len(rows) > 5:
                print(f"  ... and {len(rows)-5} more rows")
            return
        elif state in ("FAILED", "CANCELED"):
            err = d.get("status", {}).get("error", {})
            print(f"  {label}: {state} — {err}")
            return
    print(f"  {label}: TIMEOUT")


QUERIES = [
    ("Spans count & top services",
     f"SELECT service_name, COUNT(*) as span_count, AVG((end_time_unix_nano - start_time_unix_nano)/1e6) as avg_duration_ms "
     f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans GROUP BY service_name ORDER BY span_count DESC LIMIT 10"),

    ("Recent error spans",
     f"SELECT time, service_name, name, status.code, status.message "
     f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans "
     f"WHERE status.code = 'ERROR' ORDER BY time DESC LIMIT 10"),

    ("Log severity distribution",
     f"SELECT severity_text, COUNT(*) as count "
     f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs GROUP BY severity_text ORDER BY count DESC"),

    ("Recent error logs",
     f"SELECT time, service_name, severity_text, CAST(body AS STRING) as body "
     f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs "
     f"WHERE severity_text IN ('ERROR','WARN') ORDER BY time DESC LIMIT 10"),

    ("Metrics by name",
     f"SELECT name, metric_type, COUNT(*) as data_points "
     f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics GROUP BY name, metric_type ORDER BY data_points DESC LIMIT 10"),

    ("Total ingested rows",
     f"SELECT 'spans' as signal, COUNT(*) as rows FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans "
     f"UNION ALL SELECT 'logs', COUNT(*) FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs "
     f"UNION ALL SELECT 'metrics', COUNT(*) FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"),
]

print(f"Querying OpenTelemetry data from {CATALOG}.{SCHEMA}.*")
for label, sql in QUERIES:
    run_query(label, sql)

print("\nDone.")
