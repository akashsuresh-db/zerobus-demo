# Databricks OpenTelemetry Live Dashboard

End-to-end production demo of OpenTelemetry ingestion into Unity Catalog Delta tables via **Databricks Zerobus** (the native OTLP/gRPC streaming write endpoint), with a live Streamlit dashboard deployed as a Databricks App.

**Live URL:** `https://akash-s-otel-demo-1444828305810485.aws.databricksapps.com`

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Databricks App Container                      │
│                                                                 │
│  ┌─────────────┐   OTLP/gRPC     ┌──────────────────────────┐  │
│  │ simulator.py│ ──localhost:4317─▶│   OTel Collector         │  │
│  │             │                  │   (otelcol-contrib)       │  │
│  │ Generates:  │                  │                          │  │
│  │  - spans    │                  │  memory_limiter processor │  │
│  │  - logs     │                  │  batch processor          │  │
│  │  - metrics  │                  │  bearertokenauth ext      │  │
│  └─────────────┘                  └────────────┬─────────────┘  │
│                                                │                 │
│  ┌─────────────┐                               │ OTLP/gRPC      │
│  │   app.py    │   SQL Statement API           │ + Bearer token  │
│  │  Streamlit  │ ──────────────────────────┐   │                 │
│  │  Dashboard  │                           │   │                 │
│  └─────────────┘                           │   │                 │
└────────────────────────────────────────────┼───┼─────────────────┘
                                             │   │
                                             ▼   ▼
                        ┌────────────────────────────────────┐
                        │   e2-demo-field-eng.cloud.databricks.com  │
                        │                                    │
                        │   SQL Warehouse (reads)            │
                        │   Zerobus endpoint (writes)        │
                        │                                    │
                        │   akash_s_otel.otel               │
                        │   ├── akash_s_otel_spans           │
                        │   ├── akash_s_otel_logs            │
                        │   └── akash_s_otel_metrics         │
                        └────────────────────────────────────┘
```

### Process startup order (`start.sh`)

`start.sh` is the container entrypoint. It runs four steps in strict order before handing control to Streamlit.

**Step 1 — Acquire the OTel Collector binary**

`otelcol-contrib` is too large to bundle in the Databricks workspace (301 MB, 77 MB compressed — workspace limit is 50 MB). Instead, `start.sh` downloads the binary on first boot, pinned to a specific version, and verifies the SHA256 digest before extraction. On subsequent restarts of the same container, the binary is already present and the download is skipped.

```
OTELCOL_VERSION="0.120.0"
SHA256="81bf885bc9a86705feb3c113c5a356571390e3601eb651ffcf2b3428f6571adb"
Source: github.com/open-telemetry/opentelemetry-collector-releases
```

**Step 2 — Fetch the Zerobus M2M token**

Zerobus (the OTLP write endpoint) requires a short-lived JWT scoped with fine-grained Unity Catalog `MODIFY` privileges per table. This token is fetched from the Databricks OIDC token endpoint using the service principal credentials (`DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET`) and written to `/tmp/zerobus_token`.

The token request specifies `authorization_details` — a JSON array that grants UC privileges on the catalog, schema, and all three target tables in a single token:

```
POST /oidc/v1/token
  grant_type=client_credentials
  scope=all-apis
  resource=api://databricks/workspaces/.../zerobusDirectWriteApi
  authorization_details=[UC CATALOG + SCHEMA + 3x TABLE MODIFY]
```

The `bearertokenauth` extension in the collector reads the token from `/tmp/zerobus_token` and injects it as the `Authorization: Bearer` header on every OTLP export call.

**Step 3 — Start the OTel Collector and wait for health**

The collector starts as a background process. `start.sh` blocks on the health check endpoint (`http://localhost:13133/`) until it returns HTTP 200. This guarantees port `:4317` is ready before the simulator starts — without this gate, the first batches of spans are dropped.

**Step 4 — Start the supervised simulator**

`simulator.py` runs in a supervisor loop: if it exits for any reason, `start.sh` restarts it after 5 seconds. This ensures continuous telemetry generation for the lifetime of the container.

**Step 5 — Start Streamlit (foreground)**

`streamlit run app.py` takes over as PID 1's exec target. Streamlit running in the foreground keeps the container alive. The collector and supervisor loop continue as background processes.

---

### OTel Collector (`collector.yaml`)

The collector is the production core of the data pipeline. It handles everything between the SDK and Zerobus so that application code (`simulator.py`, `otel_exporter.py`) stays completely free of auth, retry, and queuing logic.

**Extensions**

| Extension | Purpose |
|---|---|
| `health_check` | Exposes `GET :13133/` — `start.sh` polls this to know when `:4317` is safe to use |
| `bearertokenauth` | Reads the pre-fetched M2M JWT from `/tmp/zerobus_token` and injects it as `Authorization: Bearer` on every outbound gRPC call |

**Processors** (applied in this order in every pipeline)

| Processor | Purpose |
|---|---|
| `memory_limiter` | First processor in every pipeline. Signals `RetryableError` to the SDK when memory exceeds 400 MiB, causing the SDK to back off instead of the process crashing. |
| `batch` | Aggregates spans/logs/metrics into batches of up to 512 items or a 5-second window before flushing to the exporter. Reduces per-request overhead on Zerobus. |

**Exporters**

Three separate `otlp` exporters — one per signal, one per Zerobus table — each with:

| Config | Value | Why |
|---|---|---|
| `endpoint` | `1444828305810485.zerobus.us-west-2.cloud.databricks.com:443` | Zerobus OTLP/gRPC endpoint for this workspace |
| `auth.authenticator` | `bearertokenauth` | Injects the M2M JWT |
| `x-databricks-zerobus-table-name` header | `akash_s_otel.otel.akash_s_otel_{spans\|logs\|metrics}` | Routes the write to the correct UC Delta table |
| `retry_on_failure` | 5s → 30s backoff, 5-minute cap | Handles transient Zerobus errors without data loss |
| `sending_queue` | 5000-item in-memory queue, 10 consumers | Absorbs bursts; decouples collection rate from export rate |

**Pipelines**

```
traces:  otlp receiver → [memory_limiter, batch] → otlp/spans exporter
logs:    otlp receiver → [memory_limiter, batch] → otlp/logs exporter
metrics: otlp receiver → [memory_limiter, batch] → otlp/metrics exporter
```

All three pipelines share the same receiver (`:4317`) and processors but route to independent exporters. There is no cross-signal contamination.

---

### Simulator (`simulator.py`)

The simulator uses the standard OpenTelemetry Python SDK to generate realistic web-traffic telemetry. It calls `setup_providers()` from `otel_exporter.py` which configures the SDK to export to `localhost:4317` with no auth — the collector handles everything beyond that.

It generates three signal types continuously at ~3 requests/second:

- **Spans**: parent request span + child DB query span per simulated request. Attributes include `http.route`, `http.method`, `http.status_code`, `db.system`, `db.name`, and `cloud.region`.
- **Logs**: one log record per request, severity correlated with HTTP status (INFO for 2xx/3xx, WARNING for 4xx, ERROR for 5xx).
- **Metrics**: four instruments updated per request — `http.requests.total` (counter), `http.errors.total` (counter), `http.request.duration` (histogram in ms), `active.users` (up-down counter).

---

### SDK → Collector transport (`otel_exporter.py`)

`setup_providers()` configures three SDK providers, each exporting to `localhost:4317` over plain gRPC (`insecure=True`). No credentials, no Zerobus config, no retry logic — all of that lives in the collector.

| Signal | Exporter | Batch config |
|---|---|---|
| Traces | `OTLPSpanExporter` | `BatchSpanProcessor`, max 256, flush every 2s |
| Metrics | `OTLPMetricExporter` | `PeriodicExportingMetricReader`, export every 15s |
| Logs | `OTLPLogExporter` | `BatchLogRecordProcessor`, max 256, flush every 2s |

`otel_exporter.py` also provides `get_token()` and `run_sql()` — used only by `app.py` for dashboard SELECT queries via the SQL Statement API. These use `DATABRICKS_EXPORT_TOKEN` (a PAT scoped to SELECT on the three UC tables), completely separate from the Zerobus write credentials.

---

### Dashboard (`app.py`)

The Streamlit app reads live from the three UC Delta tables using the Databricks SQL Statement API. It does not interact with the OTel SDK or the collector at all.

Query pattern:
```sql
-- Spans: last 1h counts, latency percentiles, error rates
SELECT service_name, COUNT(*) as requests,
       PERCENTILE(duration_ms, 0.95) as p95_ms, ...
FROM akash_s_otel.otel.akash_s_otel_spans
WHERE time > CURRENT_TIMESTAMP - INTERVAL 1 HOUR

-- Logs: severity breakdown, recent errors
SELECT severity_text, COUNT(*) FROM akash_s_otel.otel.akash_s_otel_logs ...

-- Metrics: instrument summary
SELECT name, COUNT(*) FROM akash_s_otel.otel.akash_s_otel_metrics ...
```

Duration is derived at query time: `(end_time_unix_nano - start_time_unix_nano) / 1e6 AS duration_ms`. Attributes stored as Zerobus variant columns are accessed with backtick syntax: `` attributes::`http.route`::STRING ``.

The dashboard auto-refreshes every 20 seconds via `st.rerun()`.

---

## Credentials

Three credentials are required, all injected as environment variables via `app.yaml`.

| Env var | Used by | What it is |
|---|---|---|
| `DATABRICKS_CLIENT_ID` | `start.sh` (token fetch), collector `bearertokenauth` | Service principal UUID for Zerobus write SP |
| `DATABRICKS_CLIENT_SECRET` | `start.sh` (token fetch) | SP OAuth secret |
| `DATABRICKS_EXPORT_TOKEN` | `app.py` (SQL reads) | PAT with SELECT on the three UC tables |

The write SP (`976c34bf-01da-4cff-96be-8c32e3b5c56e`) needs:
- `USE CATALOG` on `akash_s_otel`
- `USE SCHEMA` on `akash_s_otel.otel`
- `SELECT` + `MODIFY` on all three tables

---

## Unity Catalog tables

All three tables live in `akash_s_otel.otel` and are written by Zerobus automatically on first write.

| Table | Signal | Key columns |
|---|---|---|
| `akash_s_otel_spans` | Traces | `trace_id`, `span_id`, `name`, `start_time_unix_nano`, `end_time_unix_nano`, `status.code`, `attributes` |
| `akash_s_otel_logs` | Logs | `time`, `severity_text`, `body`, `attributes` |
| `akash_s_otel_metrics` | Metrics | `time`, `name`, `description`, `unit`, `attributes` |

`attributes` is a Databricks variant column. Access individual keys with:
```sql
attributes::`http.route`::STRING
attributes::`http.status_code`::INT
attributes::`cloud.region`::STRING
```

---

## Deployment

```bash
# Upload all source files to the workspace
databricks workspace import-dir . /Workspace/Users/akash.s@databricks.com/otel_demo \
  --overwrite -p e2-demo-west

# Deploy the app
databricks apps deploy akash-s-otel-demo \
  --source-code-path /Workspace/Users/akash.s@databricks.com/otel_demo \
  -p e2-demo-west
```

The first boot takes ~30 seconds longer than subsequent starts because `otelcol-contrib` must be downloaded. After the first boot, the binary is cached in the container filesystem and reused.

---

## Data volumes (live)

| Table | Total rows | Rate |
|---|---|---|
| spans | ~2.95M | ~40–50 rows/min |
| logs | ~673K | ~10–12 rows/min |
| metrics | ~1.14M | ~90–100 rows/min |
