# Databricks OpenTelemetry Live Dashboard

End-to-end demo of OpenTelemetry ingestion into Unity Catalog Delta tables via **Zerobus** (Databricks' native OTLP/gRPC streaming endpoint), with a live Streamlit dashboard deployed as a Databricks App.

---

## Live App

**URL:** `https://akash-s-otel-demo-1444828305810485.aws.databricksapps.com`

The dashboard auto-refreshes every 20 seconds and shows:
- Total row counts across spans, logs, and metrics tables
- Recent spans with latency and status
- Log severity breakdown (pie chart)
- Top endpoints by span count and average latency
- Recent errors and warnings
- Metric instrument summary

---

## Credentials Setup

The app requires three credentials set in `app.yaml`. None are committed to this repo — you must create them before deploying.

### 1. `DATABRICKS_EXPORT_TOKEN` — PAT for dashboard SQL reads

Used by the Streamlit dashboard to run `SELECT` queries via the SQL Statement API. Only needs `SELECT` on the three UC tables.

**How to create:**
1. Go to **Workspace UI → Settings → Developer → Access tokens**
2. Click **Generate new token**
3. Give it a name (e.g. `otel-dashboard-read`) and set a lifetime
4. Copy the token — it starts with `dapi...` and is shown only once
5. Paste it as the value for `DATABRICKS_EXPORT_TOKEN` in `app.yaml`

```bash
# Or via CLI
databricks tokens create --comment "otel-dashboard-read" --profile e2-demo-west
```

---

### 2. `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` — SP credentials for Zerobus writes

Used to obtain a Zerobus-scoped M2M JWT for writing telemetry data via OTLP/gRPC. Must be a service principal — PATs and user tokens are rejected by Zerobus.

**How to create:**

**Step 1 — Create the service principal:**
```bash
databricks service-principals create \
  --display-name "my-otel-ingest-sp" \
  --profile e2-demo-west --output json
# Note the "applicationId" → this is your DATABRICKS_CLIENT_ID
# Note the numeric "id"    → needed to grant UC privileges
```

**Step 2 — Generate an OAuth client secret:**

Via workspace UI (no account-admin needed):
1. Go to **Workspace UI → Settings → Service Principals**
2. Find your service principal by display name
3. Click **Generate secret** under the OAuth section
4. Copy the secret — shown only once → this is your `DATABRICKS_CLIENT_SECRET`

Via CLI (requires account-admin):
```bash
databricks service-principals create-secret <numeric-sp-id> --profile e2-demo-west
```

**Step 3 — Grant UC privileges to the SP:**
```sql
GRANT USE CATALOG ON CATALOG <catalog>           TO `<applicationId>`;
GRANT USE SCHEMA  ON SCHEMA  <catalog>.<schema>  TO `<applicationId>`;
GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_spans   TO `<applicationId>`;
GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_logs    TO `<applicationId>`;
GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_metrics TO `<applicationId>`;
```

> Run these in the Databricks SQL Editor or via the SQL Statement API. `ALL PRIVILEGES` is not sufficient — `MODIFY` and `SELECT` must be granted explicitly.

**Step 4 — Populate `app.yaml`:**
```yaml
env:
  - name: DATABRICKS_EXPORT_TOKEN
    value: "dapi..."                          # from Step 1 above
  - name: DATABRICKS_CLIENT_ID
    value: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"   # applicationId from SP
  - name: DATABRICKS_CLIENT_SECRET
    value: "dose..."                          # client secret from Step 2
```

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                  Databricks App Container                        │
│                  (akash-s-otel-demo)                             │
│                                                                  │
│  ┌───────────────────────┐    ┌──────────────────────────────┐  │
│  │   simulator.py        │    │   app.py (Streamlit UI)      │  │
│  │   (background proc)   │    │   port 8000                  │  │
│  │                       │    │                              │  │
│  │  Infinite loop        │    │  Reads UC tables via         │  │
│  │  ~3 requests/sec      │    │  SQL Statement API           │  │
│  │                       │    │  Displays live dashboard     │  │
│  │  OTel SDK:            │    │                              │  │
│  │  - TracerProvider     │    └──────────────────────────────┘  │
│  │  - MeterProvider      │                                      │
│  │  - LoggerProvider     │                                      │
│  └──────────┬────────────┘                                      │
│             │  OTLP/gRPC over TLS (:443)                        │
│             │  Authorization: Bearer <Zerobus M2M token>        │
│             │  x-databricks-zerobus-table-name: <table>         │
└─────────────┼────────────────────────────────────────────────────┘
              │
              ▼
┌─────────────────────────────────────────────────────────────────┐
│  Zerobus Endpoint                                               │
│  1444828305810485.zerobus.us-west-2.cloud.databricks.com:443   │
│                                                                 │
│  - Accepts OTLP/gRPC (spans, logs, metrics on separate streams) │
│  - Validates Zerobus-scoped M2M JWT                             │
│  - Writes to target Delta table specified in gRPC header        │
└────────────────────────┬────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│  Unity Catalog  —  akash_s_otel.otel                            │
│                                                                 │
│  akash_s_otel.otel.akash_s_otel_spans    ← trace data          │
│  akash_s_otel.otel.akash_s_otel_logs     ← log records         │
│  akash_s_otel.otel.akash_s_otel_metrics  ← metric data points  │
│                                                                 │
│  engineInfo = "Zerobus" on every Delta commit (provable via     │
│  DESCRIBE HISTORY)                                              │
└─────────────────────────────────────────────────────────────────┘
```

---

## How Data is Generated

The app does **not** receive real traffic. `simulator.py` runs as a background process inside the app container and generates synthetic HTTP request telemetry continuously.

### Simulator loop (~3 req/sec)

```python
# Each iteration picks random values and creates real OTel telemetry
endpoint = random.choice(["/api/users", "/api/orders", "/api/payments", ...])
method   = random.choice(["GET", "POST", "PUT", "DELETE", "PATCH"])
status   = random.choice([200]*60 + [400]*8 + [500]*6 + ...)   # realistic distribution
latency  = random.uniform(5, 900)  # ms

with tracer.start_as_current_span(f"{method} {endpoint}") as span:
    # child span for DB query
    with tracer.start_as_current_span("db.query") as db_span: ...
    # optional child span for cache
    with tracer.start_as_current_span("cache.get") as cache_span: ...

req_counter.add(1, {"method": method, "endpoint": endpoint})
lat_histogram.record(latency, {"endpoint": endpoint})
app_logger.warning(...)   # → OTel log record via LoggingInstrumentor
```

### OTel SDK flush intervals

| Signal | Flush interval | Batch size |
|---|---|---|
| Spans | 4 seconds | 50 |
| Logs | 4 seconds | 50 |
| Metrics | 15 seconds | — |

### Process layout inside the container

```
bash start.sh
├── .venv/bin/python3 simulator.py   ← background (PID ~735), never exits
└── streamlit run app.py             ← foreground, serves UI on port 8000
```

---

## Authentication Flow

Two separate tokens are used — one for writing (Zerobus), one for reading (SQL).

### Write token — Zerobus M2M JWT

Zerobus requires a narrowly-scoped JWT with audience `workspaces/1444828305810485/zerobusDirectWriteApi`. This cannot be a PAT or a U2M OAuth token — only M2M `client_credentials` tokens work.

```
POST https://e2-demo-field-eng.cloud.databricks.com/oidc/v1/token
  grant_type=client_credentials
  client_id=161c8e39-7614-4e77-a530-e21a9320ce94
  client_secret=<secret>
  scope=all-apis
  resource=api://databricks/workspaces/1444828305810485/zerobusDirectWriteApi
  authorization_details=[
    {type: unity_catalog_privileges, privileges: [USE CATALOG], object_type: CATALOG, ...},
    {type: unity_catalog_privileges, privileges: [USE SCHEMA],  object_type: SCHEMA, ...},
    {type: unity_catalog_privileges, privileges: [SELECT, MODIFY], object_type: TABLE, ...},
    ... (one entry per table)
  ]

→ Returns JWT with aud=workspaces/1444828305810485/zerobusDirectWriteApi
```

The resulting token is cached for 55 minutes (tokens expire at 60 min) in `otel_exporter.py`.

### Read token — SQL Statement API (dashboard queries)

The dashboard reads UC tables via `POST /api/2.0/sql/statements`. This uses a regular PAT (`DATABRICKS_EXPORT_TOKEN`) injected via `app.yaml`. The PAT only needs `SELECT` on the three tables.

---

## Proving Zerobus Provenance

Every write to the UC tables is stamped in the Delta transaction log. Running `DESCRIBE HISTORY` on any of the three tables shows:

```sql
DESCRIBE HISTORY akash_s_otel.otel.akash_s_otel_logs LIMIT 5;
```

```
version | timestamp            | operation | engineInfo | userName | clusterId
--------|----------------------|-----------|------------|----------|----------
271     | 2026-05-07T17:07:32Z | WRITE     | Zerobus    | null     | null
270     | 2026-05-07T17:07:27Z | WRITE     | Zerobus    | null     | null
269     | 2026-05-07T17:07:22Z | WRITE     | Zerobus    | null     | null
```

Key fields:

| Field | Value | Meaning |
|---|---|---|
| `engineInfo` | `Zerobus` | Written by the Zerobus OTLP gRPC ingestion engine |
| `userName` | `null` | M2M service principal — no human identity |
| `clusterId` | `null` | No Spark cluster — not a notebook or job write |
| `queryHistoryStatementId` | `null` | Never passed through the SQL Statement API |
| `isBlindAppend` | `true` | Append-only streaming write |

If data had been written via `POST /api/2.0/sql/statements`, `engineInfo` would show `SparkSQL` and `clusterId`/`userName` would be populated.

---

## Project Files

| File | Purpose |
|---|---|
| `app.py` | Streamlit dashboard — reads UC tables and renders live charts |
| `simulator.py` | Synthetic traffic generator — infinite loop, ~3 req/sec, real OTel telemetry |
| `otel_exporter.py` | OTel provider setup, Zerobus M2M token fetch, SQL read helper |
| `start.sh` | Container entrypoint — launches simulator (background) + Streamlit (foreground) |
| `app.yaml` | Databricks App config — command, env vars (SP credentials, export PAT) |
| `requirements.txt` | Python dependencies (streamlit, opentelemetry-*, plotly, pandas) |
| `collector.yaml` | OTel Collector config with OAuth2 auto-refresh (optional, for Collector-based setup) |
| `generate_tokens.py` | Manual Zerobus token generator using SP credentials |
| `telemetry_app.py` | Standalone OTel app using native OTLP gRPC exporters (reference) |
| `telemetry_app_direct.py` | Standalone OTel app with custom SQL exporters (reference, no SP needed) |
| `query_otel_data.py` | CLI script to query and summarize all three UC tables |

---

## Workspace & Resource Reference

| Resource | Value |
|---|---|
| Workspace | `https://e2-demo-field-eng.cloud.databricks.com` |
| CLI profile | `e2-demo-west` |
| Workspace ID | `1444828305810485` |
| Region | `us-west-2` |
| Zerobus endpoint | `1444828305810485.zerobus.us-west-2.cloud.databricks.com:443` |
| App name | `akash-s-otel-demo` |
| App URL | `https://akash-s-otel-demo-1444828305810485.aws.databricksapps.com` |
| Service principal (App ID) | `161c8e39-7614-4e77-a530-e21a9320ce94` |
| Catalog | `akash_s_otel` |
| Schema | `akash_s_otel.otel` |
| Spans table | `akash_s_otel.otel.akash_s_otel_spans` |
| Logs table | `akash_s_otel.otel.akash_s_otel_logs` |
| Metrics table | `akash_s_otel.otel.akash_s_otel_metrics` |
| SQL Warehouse | `TPCDS_L` (`01370556fad60fda`) |

---

## Deploying Changes

```bash
# 1. Edit files locally under ~/otel_demo/

# 2. Upload changed files to the workspace
databricks workspace import /Users/akash.s@databricks.com/otel_demo/<file> \
  --file /Users/akash.s/otel_demo/<file> \
  --overwrite --format RAW --profile e2-demo-west

# 3. Redeploy the app
databricks apps deploy akash-s-otel-demo \
  --source-code-path /Workspace/Users/akash.s@databricks.com/otel_demo \
  --profile e2-demo-west

# 4. Tail logs
databricks apps logs akash-s-otel-demo --profile e2-demo-west
```

---

## UC Table Schemas

<details>
<summary>akash_s_otel_spans DDL</summary>

```sql
CREATE TABLE IF NOT EXISTS akash_s_otel.otel.akash_s_otel_spans (
  record_id STRING, time TIMESTAMP, date DATE, service_name STRING,
  trace_id STRING, span_id STRING, trace_state STRING, parent_span_id STRING,
  flags INT, name STRING, kind STRING,
  start_time_unix_nano LONG, end_time_unix_nano LONG,
  attributes VARIANT, dropped_attributes_count INT,
  events ARRAY<STRUCT<time_unix_nano:LONG, name:STRING, attributes:VARIANT,
                      dropped_attributes_count:INT>>,
  dropped_events_count INT,
  links ARRAY<STRUCT<trace_id:STRING, span_id:STRING, trace_state:STRING,
                     attributes:VARIANT, dropped_attributes_count:INT, flags:INT>>,
  dropped_links_count INT,
  status STRUCT<message:STRING, code:STRING>,
  resource STRUCT<attributes:VARIANT, dropped_attributes_count:INT>,
  resource_schema_url STRING,
  instrumentation_scope STRUCT<name:STRING, version:STRING, attributes:VARIANT,
                               dropped_attributes_count:INT>,
  span_schema_url STRING
) USING DELTA
CLUSTER BY (time, service_name, trace_id)
TBLPROPERTIES (
  'otel.schemaVersion' = 'v2',
  'delta.checkpointPolicy' = 'classic',
  'delta.enableVariantShredding' = 'true',
  'delta.feature.variantShredding-preview' = 'supported',
  'delta.feature.variantType-preview' = 'supported'
);
```
</details>

<details>
<summary>akash_s_otel_logs DDL</summary>

```sql
CREATE TABLE IF NOT EXISTS akash_s_otel.otel.akash_s_otel_logs (
  record_id STRING, time TIMESTAMP, date DATE, service_name STRING,
  event_name STRING, trace_id STRING, span_id STRING,
  time_unix_nano LONG, observed_time_unix_nano LONG,
  severity_number STRING, severity_text STRING,
  body VARIANT, attributes VARIANT, dropped_attributes_count INT, flags INT,
  resource STRUCT<attributes:VARIANT, dropped_attributes_count:INT>,
  resource_schema_url STRING,
  instrumentation_scope STRUCT<name:STRING, version:STRING, attributes:VARIANT,
                               dropped_attributes_count:INT>,
  log_schema_url STRING
) USING DELTA
CLUSTER BY (time, service_name)
TBLPROPERTIES (
  'otel.schemaVersion' = 'v2',
  'delta.checkpointPolicy' = 'classic',
  'delta.enableVariantShredding' = 'true',
  'delta.feature.variantShredding-preview' = 'supported',
  'delta.feature.variantType-preview' = 'supported'
);
```
</details>

<details>
<summary>akash_s_otel_metrics DDL</summary>

```sql
CREATE TABLE IF NOT EXISTS akash_s_otel.otel.akash_s_otel_metrics (
  record_id STRING, time TIMESTAMP, date DATE, service_name STRING,
  start_time_unix_nano LONG, time_unix_nano LONG,
  name STRING, description STRING, unit STRING, metric_type STRING,
  gauge STRUCT<value:DOUBLE, exemplars:ARRAY<STRUCT<filtered_attributes:VARIANT,
               time_unix_nano:LONG, value:DOUBLE, span_id:STRING, trace_id:STRING>>,
               attributes:VARIANT, flags:INT>,
  sum   STRUCT<value:DOUBLE, exemplars:ARRAY<STRUCT<filtered_attributes:VARIANT,
               time_unix_nano:LONG, value:DOUBLE, span_id:STRING, trace_id:STRING>>,
               attributes:VARIANT, flags:INT,
               aggregation_temporality:STRING, is_monotonic:BOOLEAN>,
  histogram STRUCT<count:LONG, sum:DOUBLE, bucket_counts:ARRAY<LONG>,
                   explicit_bounds:ARRAY<DOUBLE>,
                   exemplars:ARRAY<STRUCT<filtered_attributes:VARIANT,
                   time_unix_nano:LONG, value:DOUBLE, span_id:STRING, trace_id:STRING>>,
                   attributes:VARIANT, flags:INT, min:DOUBLE, max:DOUBLE,
                   aggregation_temporality:STRING>,
  summary STRUCT<count:LONG, sum:DOUBLE,
                 quantile_values:ARRAY<STRUCT<quantile:DOUBLE, value:DOUBLE>>,
                 attributes:VARIANT, flags:INT>,
  metadata VARIANT,
  resource STRUCT<attributes:VARIANT, dropped_attributes_count:INT>,
  resource_schema_url STRING,
  instrumentation_scope STRUCT<name:STRING, version:STRING, attributes:VARIANT,
                               dropped_attributes_count:INT>,
  metric_schema_url STRING
) USING DELTA
CLUSTER BY (time, service_name)
TBLPROPERTIES (
  'otel.schemaVersion' = 'v2',
  'delta.checkpointPolicy' = 'classic',
  'delta.enableVariantShredding' = 'true',
  'delta.feature.variantShredding-preview' = 'supported',
  'delta.feature.variantType-preview' = 'supported'
);
```
</details>

---

## Useful Queries

```sql
-- Row counts
SELECT 'spans'   AS signal, COUNT(*) AS rows FROM akash_s_otel.otel.akash_s_otel_spans
UNION ALL
SELECT 'logs',   COUNT(*) FROM akash_s_otel.otel.akash_s_otel_logs
UNION ALL
SELECT 'metrics', COUNT(*) FROM akash_s_otel.otel.akash_s_otel_metrics;

-- Verify Zerobus provenance
DESCRIBE HISTORY akash_s_otel.otel.akash_s_otel_spans LIMIT 5;
-- engineInfo = "Zerobus" on every row

-- Recent error spans
SELECT time, service_name, name, status.code, status.message
FROM akash_s_otel.otel.akash_s_otel_spans
WHERE status.code = 'ERROR'
ORDER BY time DESC LIMIT 20;

-- Request latency percentiles
SELECT attributes::`http.route`::STRING AS endpoint,
       percentile((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.50) AS p50_ms,
       percentile((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.95) AS p95_ms,
       percentile((end_time_unix_nano - start_time_unix_nano) / 1e6, 0.99) AS p99_ms
FROM akash_s_otel.otel.akash_s_otel_spans
GROUP BY endpoint;

-- Correlate a log to its parent span
SELECT l.time, l.severity_text, CAST(l.body AS STRING) AS message, s.name AS span_name
FROM akash_s_otel.otel.akash_s_otel_logs  l
JOIN akash_s_otel.otel.akash_s_otel_spans s
  ON l.trace_id = s.trace_id AND l.span_id = s.span_id
ORDER BY l.time DESC LIMIT 20;

-- Log severity distribution
SELECT severity_text, COUNT(*) AS cnt
FROM akash_s_otel.otel.akash_s_otel_logs
GROUP BY severity_text ORDER BY cnt DESC;
```

---

## Using Zerobus with an Existing Production App

If you have an application already running in production, here is exactly what you need to do to route its telemetry into Databricks UC via Zerobus. No rewrite required — it is additive.

---

### Step 1 — Databricks side (one-time setup)

**Create the UC tables**

The three tables must exist before Zerobus will accept any data — it does not auto-create them. Run the DDLs from the [UC Table Schemas](#uc-table-schemas) section above, substituting your own catalog, schema, and prefix.

**Create a service principal**

```bash
databricks service-principals create \
  --display-name "my-app-otel-ingest" \
  --profile e2-demo-west --output json
# Note the applicationId (client_id) and numeric id (sp_id)
```

**Generate an OAuth client secret**

Either via the workspace UI (Settings → Service Principals → your SP → Generate secret), or via the account API if you have account-admin access. Copy the secret — it is shown only once.

**Grant UC privileges to the SP**

```sql
GRANT USE CATALOG ON CATALOG <catalog>           TO `<applicationId>`;
GRANT USE SCHEMA  ON SCHEMA  <catalog>.<schema>  TO `<applicationId>`;
GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_spans   TO `<applicationId>`;
GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_logs    TO `<applicationId>`;
GRANT MODIFY, SELECT ON TABLE <catalog>.<schema>.<prefix>_otel_metrics TO `<applicationId>`;
```

> `ALL PRIVILEGES` is not sufficient — `MODIFY` and `SELECT` must be granted explicitly.

---

### Step 2 — Token management

This is the only Databricks-specific complexity. Zerobus rejects PATs and regular workspace tokens. You need an M2M JWT with a specific audience, refreshed every ~55 minutes.

**Token request parameters:**

```
POST https://<workspace-host>/oidc/v1/token
Content-Type: application/x-www-form-urlencoded

grant_type=client_credentials
client_id=<applicationId>
client_secret=<secret>
scope=all-apis
resource=api://databricks/workspaces/<WORKSPACE_ID>/zerobusDirectWriteApi
authorization_details=[
  {"type":"unity_catalog_privileges","privileges":["USE CATALOG"],
   "object_type":"CATALOG","object_full_path":"<catalog>"},
  {"type":"unity_catalog_privileges","privileges":["USE SCHEMA"],
   "object_type":"SCHEMA","object_full_path":"<catalog>.<schema>"},
  {"type":"unity_catalog_privileges","privileges":["SELECT","MODIFY"],
   "object_type":"TABLE","object_full_path":"<catalog>.<schema>.<prefix>_otel_spans"},
  {"type":"unity_catalog_privileges","privileges":["SELECT","MODIFY"],
   "object_type":"TABLE","object_full_path":"<catalog>.<schema>.<prefix>_otel_logs"},
  {"type":"unity_catalog_privileges","privileges":["SELECT","MODIFY"],
   "object_type":"TABLE","object_full_path":"<catalog>.<schema>.<prefix>_otel_metrics"}
]
```

The response JWT will have `aud=workspaces/<WORKSPACE_ID>/zerobusDirectWriteApi`. This audience is accepted only by the Zerobus endpoint — it cannot be used for any other Databricks API call.

**For production, choose one of two approaches for token refresh:**

| Approach | How it works | Best for |
|---|---|---|
| **OTel Collector** (recommended) | Your app sends to `localhost:4317`; the Collector handles Zerobus auth and token refresh via `oauth2clientauthextension` | Any language; decouples app from Databricks auth entirely |
| **In-process token cache** | Fetch token at startup, refresh in a background thread every 55 min | Python apps; simpler deploy with no sidecar |

---

### Step 3 — Install OTel packages

```bash
pip install \
  opentelemetry-api \
  opentelemetry-sdk \
  opentelemetry-exporter-otlp-proto-grpc \
  opentelemetry-instrumentation-logging
```

Add any auto-instrumentation package for your framework:

```bash
# FastAPI
pip install opentelemetry-instrumentation-fastapi

# Django
pip install opentelemetry-instrumentation-django

# Flask
pip install opentelemetry-instrumentation-flask

# SQLAlchemy, requests, httpx, celery, etc.
pip install opentelemetry-instrumentation-sqlalchemy \
            opentelemetry-instrumentation-requests
```

---

### Step 4 — Wire up OTel providers at app startup

Add this once, before your app starts handling requests. The rest of your application code does not need to change.

```python
import os, json, time, urllib.request, urllib.parse
from threading import Lock
from opentelemetry import trace, metrics
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry._logs import set_logger_provider
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter  import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc._log_exporter   import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter

WORKSPACE_HOST = "https://<your-workspace>.cloud.databricks.com"
WORKSPACE_ID   = "<numeric-workspace-id>"
REGION         = "us-west-2"   # or us-east-1, eu-west-1, etc.
ZEROBUS_HOST   = f"{WORKSPACE_ID}.zerobus.{REGION}.cloud.databricks.com:443"
ZEROBUS_RESOURCE = f"api://databricks/workspaces/{WORKSPACE_ID}/zerobusDirectWriteApi"

CATALOG = "<catalog>"
SCHEMA  = "<schema>"
PREFIX  = "<prefix>"

_tok_cache = {"value": None, "expires": 0}
_tok_lock  = Lock()

def _get_zerobus_token() -> str:
    now = time.time()
    with _tok_lock:
        if _tok_cache["value"] and now < _tok_cache["expires"]:
            return _tok_cache["value"]
        auth_details = json.dumps([
            {"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"],
             "object_type": "CATALOG", "object_full_path": CATALOG},
            {"type": "unity_catalog_privileges", "privileges": ["USE SCHEMA"],
             "object_type": "SCHEMA",   "object_full_path": f"{CATALOG}.{SCHEMA}"},
            {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
             "object_type": "TABLE",    "object_full_path": f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_spans"},
            {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
             "object_type": "TABLE",    "object_full_path": f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_logs"},
            {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
             "object_type": "TABLE",    "object_full_path": f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"},
        ])
        params = urllib.parse.urlencode({
            "grant_type": "client_credentials",
            "client_id": os.environ["DATABRICKS_CLIENT_ID"],
            "client_secret": os.environ["DATABRICKS_CLIENT_SECRET"],
            "scope": "all-apis",
            "resource": ZEROBUS_RESOURCE,
            "authorization_details": auth_details,
        }).encode()
        req = urllib.request.Request(
            f"{WORKSPACE_HOST}/oidc/v1/token", data=params,
            headers={"Content-Type": "application/x-www-form-urlencoded"}, method="POST"
        )
        with urllib.request.urlopen(req, timeout=15) as r:
            tok = json.loads(r.read())["access_token"]
        _tok_cache["value"]   = tok
        _tok_cache["expires"] = now + 3300   # refresh 5 min before expiry
        return tok

def _headers(table: str) -> list:
    return [
        ("authorization", f"Bearer {_get_zerobus_token()}"),
        ("x-databricks-zerobus-table-name", table),
    ]

def setup_otel(service_name: str):
    resource = Resource.create({"service.name": service_name})
    spans_table   = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_spans"
    logs_table    = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_logs"
    metrics_table = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"

    # Traces
    tp = TracerProvider(resource=resource)
    tp.add_span_processor(BatchSpanProcessor(
        OTLPSpanExporter(endpoint=ZEROBUS_HOST, headers=_headers(spans_table), insecure=False),
        max_export_batch_size=50, schedule_delay_millis=4000
    ))
    trace.set_tracer_provider(tp)

    # Metrics
    mp = MeterProvider(resource=resource, metric_readers=[
        PeriodicExportingMetricReader(
            OTLPMetricExporter(endpoint=ZEROBUS_HOST, headers=_headers(metrics_table), insecure=False),
            export_interval_millis=15_000
        )
    ])
    metrics.set_meter_provider(mp)

    # Logs
    lp = LoggerProvider(resource=resource)
    lp.add_log_record_processor(BatchLogRecordProcessor(
        OTLPLogExporter(endpoint=ZEROBUS_HOST, headers=_headers(logs_table), insecure=False),
        max_export_batch_size=50, schedule_delay_millis=4000
    ))
    set_logger_provider(lp)
    LoggingInstrumentor().instrument(set_logging_format=True)

# Call once at app startup, before handling any requests
setup_otel("my-production-service")
```

Set the SP credentials as environment variables (never hardcode them):

```bash
export DATABRICKS_CLIENT_ID=<applicationId>
export DATABRICKS_CLIENT_SECRET=<secret>
```

---

### Step 5 — Auto-instrument your framework (no code changes to existing logic)

```python
# FastAPI
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
FastAPIInstrumentor.instrument_app(app)

# Django — add to settings.py or wsgi.py
from opentelemetry.instrumentation.django import DjangoInstrumentor
DjangoInstrumentor().instrument()

# Flask
from opentelemetry.instrumentation.flask import FlaskInstrumentor
FlaskInstrumentor().instrument_app(app)
```

All existing `logger.info(...)` / `logger.error(...)` calls in your code are automatically captured as OTel log records and routed to Zerobus by `LoggingInstrumentor`. No changes needed.

For custom business logic, add manual spans where needed:

```python
tracer = trace.get_tracer("my-service")

with tracer.start_as_current_span("process-order") as span:
    span.set_attribute("order.id", order_id)
    span.set_attribute("order.value_usd", total)
    # existing code here — no other changes needed
```

---

### Step 6 — Verify ingestion

```sql
-- Confirm rows are arriving
SELECT COUNT(*) FROM <catalog>.<schema>.<prefix>_otel_spans;

-- Confirm every write came from Zerobus, not SQL
DESCRIBE HISTORY <catalog>.<schema>.<prefix>_otel_spans LIMIT 5;
-- engineInfo = "Zerobus" on every row, userName = null, clusterId = null
```

---

### What you get without changing any existing code

| Capability | How |
|---|---|
| All HTTP request spans (start, end, status, latency) | Framework auto-instrumentation |
| DB query spans (table, duration) | `opentelemetry-instrumentation-sqlalchemy` / `psycopg2` |
| Outbound HTTP call spans | `opentelemetry-instrumentation-requests` / `httpx` |
| All existing log lines routed as OTel logs | `LoggingInstrumentor` wraps standard `logging` |
| Trace context propagated across service boundaries | Auto-injected into HTTP headers by instrumentation |
| Correlated logs ↔ spans via `trace_id` / `span_id` | Automatic when both providers are active |

---

### Option B — OTel Collector approach (recommended for production)

Instead of managing tokens in your app, run the OTel Collector as a sidecar. Your app sends plain OTLP to `localhost:4317` with no auth — the Collector handles Zerobus authentication and token refresh.

```yaml
# collector.yaml (excerpt)
extensions:
  oauth2client:
    client_id: ${DATABRICKS_CLIENT_ID}
    client_secret: ${DATABRICKS_CLIENT_SECRET}
    token_url: https://<workspace>/oidc/v1/token
    scopes: ["all-apis"]
    endpoint_params:
      resource: api://databricks/workspaces/<WORKSPACE_ID>/zerobusDirectWriteApi
      authorization_details: '[{"type":"unity_catalog_privileges",...}]'

exporters:
  otlp/zerobus_spans:
    endpoint: <WORKSPACE_ID>.zerobus.<REGION>.cloud.databricks.com:443
    auth:
      authenticator: oauth2client
    headers:
      x-databricks-zerobus-table-name: "<catalog>.<schema>.<prefix>_otel_spans"

receivers:
  otlp:
    protocols:
      grpc:
        endpoint: localhost:4317
```

Your app then only needs:

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
OTEL_SERVICE_NAME=my-production-service
```

No Databricks credentials in the app at all.

---

## Known Limitations

- Zerobus is gRPC-only — HTTP/Protobuf transport is not supported
- Each OTLP exporter targets exactly one table; separate exporter instances are required per signal (spans, logs, metrics)
- Tables must be pre-created with the exact OTLP schema — Zerobus does not auto-create tables
- M2M tokens expire after 1 hour; `otel_exporter.py` caches and refreshes at 55 min
- Only M2M `client_credentials` tokens work for Zerobus — PATs and U2M OAuth tokens are rejected with "Invalid token audience"
- Zerobus is currently AWS-only

---

## References

- [Databricks OpenTelemetry Ingestion Overview](https://docs.databricks.com/aws/en/ingestion/opentelemetry)
- [Configure Zerobus / OTLP Ingestion](https://docs.databricks.com/aws/en/ingestion/opentelemetry/configure)
- [OpenTelemetry Python SDK](https://opentelemetry-python.readthedocs.io)
- [Databricks Apps Documentation](https://docs.databricks.com/aws/en/dev-tools/databricks-apps)
