"""
OTel exporters for Databricks Zerobus (OTLP gRPC ingestion endpoint).
Spans, logs, and metrics are sent via standard OTLP over gRPC to the
Zerobus endpoint, which streams them directly into UC Delta tables.

Zerobus auth requires M2M client_credentials with:
  resource  = api://databricks/workspaces/{WORKSPACE_ID}/zerobusDirectWriteApi
  authorization_details = [{type: unity_catalog_privileges, ...}] for each table
The resulting JWT has aud=workspaces/{WORKSPACE_ID}/zerobusDirectWriteApi.
Regular PATs and U2M/account tokens are rejected.
"""
import os, json, time, subprocess, urllib.request, urllib.error, urllib.parse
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

from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter

# ── Workspace / table config ───────────────────────────────────────────────────
WORKSPACE_ID     = "1444828305810485"
REGION           = "us-west-2"
ZEROBUS_HOST     = f"{WORKSPACE_ID}.zerobus.{REGION}.cloud.databricks.com:443"
ZEROBUS_RESOURCE = f"api://databricks/workspaces/{WORKSPACE_ID}/zerobusDirectWriteApi"

HOST         = "https://e2-demo-field-eng.cloud.databricks.com"
WAREHOUSE_ID = "01370556fad60fda"   # kept for dashboard SELECT queries
CATALOG      = "akash_s_otel"
SCHEMA       = "otel"
PREFIX       = "akash_s"

_token_cache        = {"value": None, "expires": 0}
_zerobus_tok_cache  = {"value": None, "expires": 0}
_token_lock         = Lock()
_zerobus_tok_lock   = Lock()


def _get_host() -> str:
    db_host = os.environ.get("DATABRICKS_HOST", "")
    if db_host:
        return f"https://{db_host}" if not db_host.startswith("http") else db_host
    return HOST


def _m2m_token(base: str, client_id: str, client_secret: str, **extra) -> str:
    """Request an M2M client_credentials token. Returns empty string on failure."""
    try:
        params = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "all-apis",
        }
        params.update(extra)
        payload = urllib.parse.urlencode(params).encode()
        req = urllib.request.Request(
            f"{base}/oidc/v1/token", data=payload,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            method="POST"
        )
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read()).get("access_token", "")
    except Exception as e:
        print(f"[otel_exporter] M2M token request failed: {e}", flush=True)
        return ""


def _zerobus_auth_details() -> str:
    """Build the authorization_details JSON for Zerobus token requests."""
    return json.dumps([
        {"type": "unity_catalog_privileges", "privileges": ["USE CATALOG"],
         "object_type": "CATALOG",  "object_full_path": CATALOG},
        {"type": "unity_catalog_privileges", "privileges": ["USE SCHEMA"],
         "object_type": "SCHEMA",   "object_full_path": f"{CATALOG}.{SCHEMA}"},
        {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
         "object_type": "TABLE",    "object_full_path": f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_spans"},
        {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
         "object_type": "TABLE",    "object_full_path": f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_logs"},
        {"type": "unity_catalog_privileges", "privileges": ["SELECT", "MODIFY"],
         "object_type": "TABLE",    "object_full_path": f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"},
    ])


def get_zerobus_token() -> str:
    """Return a Zerobus-scoped bearer token.

    Requires M2M client_credentials with:
      resource=api://databricks/workspaces/{id}/zerobusDirectWriteApi
      authorization_details=[{type: unity_catalog_privileges, ...}]
    Resulting token: aud=workspaces/{id}/zerobusDirectWriteApi.
    """
    now = time.time()
    with _zerobus_tok_lock:
        if _zerobus_tok_cache["value"] and now < _zerobus_tok_cache["expires"]:
            return _zerobus_tok_cache["value"]

        tok = ""
        client_id     = os.environ.get("DATABRICKS_CLIENT_ID", "")
        client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")

        if client_id and client_secret:
            base = _get_host()
            tok = _m2m_token(
                base, client_id, client_secret,
                resource=ZEROBUS_RESOURCE,
                authorization_details=_zerobus_auth_details(),
            )
            if tok:
                print(f"[otel_exporter] Zerobus token obtained (len={len(tok)})", flush=True)
            else:
                print("[otel_exporter] Zerobus token request failed", flush=True)
        else:
            print("[otel_exporter] No DATABRICKS_CLIENT_ID/SECRET — Zerobus exports will fail", flush=True)

        _zerobus_tok_cache["value"]   = tok or "MISSING"
        _zerobus_tok_cache["expires"] = now + 3300  # 55 min (tokens expire at 60 min)
        return tok


def get_token() -> str:
    """Return a bearer token for SQL / workspace API calls."""
    now = time.time()
    with _token_lock:
        if _token_cache["value"] and now < _token_cache["expires"]:
            return _token_cache["value"]
        tok = ""
        # 1a) Custom PAT injected via app.yaml env var (works for SQL, not Zerobus)
        tok = os.environ.get("DATABRICKS_EXPORT_TOKEN", "")
        if tok:
            print(f"[otel_exporter] Using DATABRICKS_EXPORT_TOKEN (len={len(tok)})", flush=True)
        # 1b) Standard DATABRICKS_TOKEN
        if not tok:
            tok = os.environ.get("DATABRICKS_TOKEN", "")
        # 2) M2M: DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET
        if not tok:
            client_id     = os.environ.get("DATABRICKS_CLIENT_ID", "")
            client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")
            if client_id and client_secret:
                base = _get_host()
                tok = _m2m_token(base, client_id, client_secret)
                if tok:
                    print(f"[otel_exporter] M2M token obtained (len={len(tok)})", flush=True)
        # 3) SDK fallback
        if not tok:
            try:
                from databricks.sdk import WorkspaceClient
                w = WorkspaceClient()
                auth = w.config.authenticate()
                tok = auth.get("Authorization", "").replace("Bearer ", "")
            except Exception:
                pass
        # 4) Local dev: CLI profile
        if not tok:
            try:
                r = subprocess.run(
                    ["databricks", "--profile", "e2-demo-west", "auth", "token"],
                    capture_output=True, text=True
                )
                tok = json.loads(r.stdout)["access_token"]
            except Exception:
                pass
        _token_cache["value"]   = tok
        _token_cache["expires"] = now + 3000
        return tok


def _zerobus_headers(table: str) -> list[tuple[str, str]]:
    """Return gRPC metadata headers for Zerobus authentication and table routing."""
    tok = get_zerobus_token()
    return [
        ("authorization", f"Bearer {tok}"),
        ("x-databricks-zerobus-table-name", table),
    ]


def setup_providers(service_name: str):
    resource = Resource.create({"service.name": service_name, "service.version": "1.0.0"})

    spans_table   = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_spans"
    logs_table    = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_logs"
    metrics_table = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"

    print(f"[otel_exporter] Zerobus endpoint: {ZEROBUS_HOST}", flush=True)
    print(f"[otel_exporter] Tables: {spans_table}, {logs_table}, {metrics_table}", flush=True)

    # ── Traces ────────────────────────────────────────────────────────────────
    span_exporter = OTLPSpanExporter(
        endpoint=ZEROBUS_HOST,
        headers=_zerobus_headers(spans_table),
        insecure=False,
    )
    tp = TracerProvider(resource=resource)
    tp.add_span_processor(BatchSpanProcessor(
        span_exporter, max_export_batch_size=50, schedule_delay_millis=4000
    ))
    trace.set_tracer_provider(tp)

    # ── Metrics ───────────────────────────────────────────────────────────────
    metric_exporter = OTLPMetricExporter(
        endpoint=ZEROBUS_HOST,
        headers=_zerobus_headers(metrics_table),
        insecure=False,
    )
    mp = MeterProvider(resource=resource, metric_readers=[
        PeriodicExportingMetricReader(metric_exporter, export_interval_millis=15_000)
    ])
    metrics.set_meter_provider(mp)

    # ── Logs ──────────────────────────────────────────────────────────────────
    log_exporter = OTLPLogExporter(
        endpoint=ZEROBUS_HOST,
        headers=_zerobus_headers(logs_table),
        insecure=False,
    )
    lp = LoggerProvider(resource=resource)
    lp.add_log_record_processor(BatchLogRecordProcessor(
        log_exporter, max_export_batch_size=50, schedule_delay_millis=4000
    ))
    set_logger_provider(lp)
    LoggingInstrumentor().instrument(set_logging_format=True)

    return tp, mp, lp


# ── SQL helper (used only for dashboard SELECT queries) ───────────────────────
def run_sql(sql: str):
    tok = get_token()
    if not tok:
        return "NO_TOKEN", {}
    effective_host = _get_host()
    payload = json.dumps({"warehouse_id": WAREHOUSE_ID, "statement": sql, "wait_timeout": "0s"}).encode()
    req = urllib.request.Request(
        f"{effective_host}/api/2.0/sql/statements", data=payload,
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            stmt_id = json.loads(r.read())["statement_id"]
    except urllib.error.HTTPError as e:
        return "SUBMIT_ERROR", {"message": f"HTTP {e.code}: {e.read().decode()[:200]}"}
    except Exception as e:
        return "SUBMIT_ERROR", {"message": str(e)}

    for _ in range(30):
        time.sleep(2)
        try:
            req2 = urllib.request.Request(
                f"{effective_host}/api/2.0/sql/statements/{stmt_id}",
                headers={"Authorization": f"Bearer {get_token()}"}
            )
            with urllib.request.urlopen(req2, timeout=15) as r2:
                d = json.loads(r2.read())
            state = d.get("status", {}).get("state", "?")
            if state in ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED"):
                return state, d.get("status", {}).get("error", {})
        except Exception:
            pass
    return "TIMEOUT", {}
