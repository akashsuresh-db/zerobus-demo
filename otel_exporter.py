"""
OTel provider setup — exports to the local OTel Collector at localhost:4317.

The Collector (otelcol-contrib + collector.yaml) owns all Zerobus concerns:
  - M2M token fetch and refresh (oauth2client extension, per-call)
  - Disk-backed export queues (file_storage, survives process crashes)
  - Retry with exponential backoff (retry_on_failure on each exporter)
  - Backpressure under memory pressure (memory_limiter processor)

This module is responsible only for:
  1. Configuring SDK providers to export plain OTLP to localhost:4317
  2. Providing a bearer token for dashboard SQL reads (SELECT queries only)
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

# ── Local collector endpoint ───────────────────────────────────────────────────
COLLECTOR_ENDPOINT = "localhost:4317"

# ── UC query config (dashboard SELECT reads — no write credentials here) ──────
HOST         = "https://e2-demo-field-eng.cloud.databricks.com"
WAREHOUSE_ID = "01370556fad60fda"
CATALOG      = "akash_s_otel"
SCHEMA       = "otel"
PREFIX       = "akash_s"

_token_cache = {"value": None, "expires": 0.0}
_token_lock  = Lock()


def _get_host() -> str:
    db_host = os.environ.get("DATABRICKS_HOST", "")
    if db_host:
        return f"https://{db_host}" if not db_host.startswith("http") else db_host
    return HOST


def get_token() -> str:
    """Return a bearer token for SQL Statement API calls (dashboard reads only)."""
    now = time.time()
    with _token_lock:
        if _token_cache["value"] and now < _token_cache["expires"]:
            return _token_cache["value"]
        tok = (
            os.environ.get("DATABRICKS_EXPORT_TOKEN")
            or os.environ.get("DATABRICKS_TOKEN")
            or ""
        )
        if not tok:
            try:
                from databricks.sdk import WorkspaceClient
                auth = WorkspaceClient().config.authenticate()
                tok = auth.get("Authorization", "").replace("Bearer ", "")
            except Exception:
                pass
        if not tok:
            try:
                r = subprocess.run(
                    ["databricks", "--profile", "e2-demo-west", "auth", "token"],
                    capture_output=True, text=True,
                )
                tok = json.loads(r.stdout).get("access_token", "")
            except Exception:
                pass
        _token_cache["value"]   = tok
        _token_cache["expires"] = now + 3000
        return tok


def setup_providers(service_name: str):
    """Configure OTel SDK to export plain OTLP to the local collector.

    No auth, no Zerobus config here. The collector handles everything beyond
    localhost:4317.
    """
    resource = Resource.create({"service.name": service_name, "service.version": "1.0.0"})
    print(f"[otel_exporter] Exporting to collector at {COLLECTOR_ENDPOINT}", flush=True)

    # ── Traces ────────────────────────────────────────────────────────────────
    tp = TracerProvider(resource=resource)
    tp.add_span_processor(BatchSpanProcessor(
        OTLPSpanExporter(endpoint=COLLECTOR_ENDPOINT, insecure=True),
        max_export_batch_size=256,
        schedule_delay_millis=2000,
    ))
    trace.set_tracer_provider(tp)

    # ── Metrics ───────────────────────────────────────────────────────────────
    mp = MeterProvider(resource=resource, metric_readers=[
        PeriodicExportingMetricReader(
            OTLPMetricExporter(endpoint=COLLECTOR_ENDPOINT, insecure=True),
            export_interval_millis=15_000,
        )
    ])
    metrics.set_meter_provider(mp)

    # ── Logs ──────────────────────────────────────────────────────────────────
    lp = LoggerProvider(resource=resource)
    lp.add_log_record_processor(BatchLogRecordProcessor(
        OTLPLogExporter(endpoint=COLLECTOR_ENDPOINT, insecure=True),
        max_export_batch_size=256,
        schedule_delay_millis=2000,
    ))
    set_logger_provider(lp)
    LoggingInstrumentor().instrument(set_logging_format=True)

    return tp, mp, lp


# ── SQL helper (dashboard SELECT queries only) ────────────────────────────────
def run_sql(sql: str):
    tok = get_token()
    if not tok:
        return "NO_TOKEN", {}
    effective_host = _get_host()
    payload = json.dumps({
        "warehouse_id": WAREHOUSE_ID,
        "statement": sql,
        "wait_timeout": "0s",
    }).encode()
    req = urllib.request.Request(
        f"{effective_host}/api/2.0/sql/statements", data=payload,
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
        method="POST",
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
                headers={"Authorization": f"Bearer {get_token()}"},
            )
            with urllib.request.urlopen(req2, timeout=15) as r2:
                d = json.loads(r2.read())
            state = d.get("status", {}).get("state", "?")
            if state in ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED"):
                return state, d.get("status", {}).get("error", {})
        except Exception:
            pass
    return "TIMEOUT", {}
