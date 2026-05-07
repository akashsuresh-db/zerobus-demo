#!/usr/bin/env python3
"""
Databricks Zerobus OpenTelemetry Demo
Generates spans, logs, and metrics and ingests them into Unity Catalog tables
via the Databricks Zerobus OTLP endpoint.
"""
import os
import time
import random
import logging

from opentelemetry import trace, metrics
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry._logs import set_logger_provider
from opentelemetry.instrumentation.logging import LoggingInstrumentor

# ---------------------------------------------------------------------------
# Configuration — loaded from environment or .env file
# ---------------------------------------------------------------------------
WORKSPACE_ID  = os.environ["WORKSPACE_ID"]
REGION        = os.environ.get("REGION", "us-west-2")
CATALOG       = os.environ["CATALOG"]
SCHEMA        = os.environ["SCHEMA"]
TABLE_PREFIX  = os.environ["TABLE_PREFIX"]

TOKEN_SPANS   = os.environ["TOKEN_SPANS"]
TOKEN_LOGS    = os.environ["TOKEN_LOGS"]
TOKEN_METRICS = os.environ["TOKEN_METRICS"]

ZEROBUS_HOST  = f"{WORKSPACE_ID}.zerobus.{REGION}.cloud.databricks.com:443"
SERVICE_NAME  = os.environ.get("OTEL_SERVICE_NAME", "akash-otel-demo")

# ---------------------------------------------------------------------------
# Exporters — each signal gets its own exporter targeting its own UC table
# ---------------------------------------------------------------------------
def _make_exporter(exporter_cls, token, table_suffix):
    return exporter_cls(
        endpoint=ZEROBUS_HOST,
        headers={
            "authorization": f"Bearer {token}",
            "x-databricks-zerobus-table-name": f"{CATALOG}.{SCHEMA}.{TABLE_PREFIX}_{table_suffix}",
        },
    )

spans_exporter   = _make_exporter(OTLPSpanExporter,   TOKEN_SPANS,   "otel_spans")
logs_exporter    = _make_exporter(OTLPLogExporter,     TOKEN_LOGS,    "otel_logs")
metrics_exporter = _make_exporter(OTLPMetricExporter,  TOKEN_METRICS, "otel_metrics")

# ---------------------------------------------------------------------------
# Providers
# ---------------------------------------------------------------------------
resource = Resource.create({"service.name": SERVICE_NAME, "service.version": "1.0.0"})

tracer_provider = TracerProvider(resource=resource)
tracer_provider.add_span_processor(BatchSpanProcessor(spans_exporter))
trace.set_tracer_provider(tracer_provider)

metric_reader   = PeriodicExportingMetricReader(metrics_exporter, export_interval_millis=10_000)
meter_provider  = MeterProvider(resource=resource, metric_readers=[metric_reader])
metrics.set_meter_provider(meter_provider)

logger_provider = LoggerProvider(resource=resource)
logger_provider.add_log_record_processor(BatchLogRecordProcessor(logs_exporter))
set_logger_provider(logger_provider)

# Bridge Python logging → OTel logs
LoggingInstrumentor().instrument(set_logging_format=True)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(SERVICE_NAME)

tracer = trace.get_tracer(SERVICE_NAME)
meter  = metrics.get_meter(SERVICE_NAME)

# ---------------------------------------------------------------------------
# Instruments
# ---------------------------------------------------------------------------
request_counter   = meter.create_counter("http.requests.total",       unit="1",   description="Total HTTP requests")
latency_histogram = meter.create_histogram("http.request.duration",   unit="ms",  description="Request latency")
error_counter     = meter.create_counter("http.errors.total",         unit="1",   description="Total HTTP errors")
active_gauge      = meter.create_up_down_counter("active.sessions",   unit="1",   description="Active user sessions")

ENDPOINTS = ["/api/users", "/api/orders", "/api/payments", "/api/inventory", "/api/reports"]
HTTP_METHODS = ["GET", "POST", "PUT", "DELETE"]
STATUS_CODES = [200] * 14 + [400] * 2 + [404] * 2 + [500] * 2  # ~20% errors

def simulate_db_query(span_ctx):
    """Nested span simulating a database call."""
    with tracer.start_as_current_span("db.query", context=span_ctx) as db_span:
        table = random.choice(["users", "orders", "payments"])
        query_time = random.uniform(2, 150)
        db_span.set_attribute("db.system", "postgresql")
        db_span.set_attribute("db.name", "commerce_db")
        db_span.set_attribute("db.statement", f"SELECT * FROM {table} WHERE id = ?")
        db_span.set_attribute("db.query_time_ms", round(query_time, 2))
        time.sleep(query_time / 1000)
        if random.random() < 0.05:
            db_span.set_status(trace.StatusCode.ERROR, "Connection timeout")
            logger.error("DB query timeout", extra={"table": table})
            return False
        return True

def simulate_http_request():
    endpoint  = random.choice(ENDPOINTS)
    method    = random.choice(HTTP_METHODS)
    status    = random.choice(STATUS_CODES)
    latency   = random.uniform(10, 800)
    user_id   = random.randint(1000, 9999)
    region_tag = random.choice(["us-west", "us-east", "eu-west"])

    attrs = {
        "http.method":       method,
        "http.route":        endpoint,
        "http.status_code":  status,
        "http.user_agent":   "otel-demo/1.0",
        "enduser.id":        str(user_id),
        "cloud.region":      region_tag,
    }

    with tracer.start_as_current_span(f"HTTP {method} {endpoint}") as span:
        span.set_attributes(attrs)

        ctx = trace.set_span_in_context(span)
        db_ok = simulate_db_query(ctx)

        total_latency = latency + (random.uniform(2, 150) if db_ok else 0)
        span.set_attribute("http.response_time_ms", round(total_latency, 2))

        # Metrics
        request_counter.add(1, {"method": method, "endpoint": endpoint, "region": region_tag})
        latency_histogram.record(total_latency, {"endpoint": endpoint})

        if status >= 400:
            error_counter.add(1, {"status": str(status), "endpoint": endpoint})
            span.set_status(trace.StatusCode.ERROR, f"HTTP {status}")
            logger.warning(
                "HTTP error response",
                extra={"status_code": status, "endpoint": endpoint, "user_id": user_id},
            )
        else:
            logger.info(
                "HTTP request handled",
                extra={"status_code": status, "endpoint": endpoint, "latency_ms": round(total_latency, 2)},
            )

    return status, total_latency


def main():
    print(f"Starting OTel demo — target: {ZEROBUS_HOST}")
    print(f"Tables: {CATALOG}.{SCHEMA}.{TABLE_PREFIX}_otel_{{spans,logs,metrics}}")
    print("Sending telemetry... Ctrl+C to stop\n")

    sessions = random.randint(5, 20)
    active_gauge.add(sessions)

    iteration = 0
    while True:
        iteration += 1
        batch_size = random.randint(3, 8)

        for _ in range(batch_size):
            status, latency = simulate_http_request()

        # Drift sessions
        delta = random.randint(-3, 3)
        sessions = max(1, sessions + delta)
        active_gauge.add(delta)

        print(f"[{iteration:04d}] Sent batch of {batch_size} requests | active sessions: {sessions}")
        time.sleep(2)


if __name__ == "__main__":
    main()
