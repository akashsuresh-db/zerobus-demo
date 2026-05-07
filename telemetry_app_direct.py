#!/usr/bin/env python3
"""
OTel demo with direct UC table ingestion via Databricks SQL API.
Generates real OTel spans, logs, and metrics using the OTel SDK, then
writes them to Unity Catalog Delta tables using the SQL Statement API.
Same schema as Zerobus — swap the exporter for Zerobus once SP credentials exist.
"""
import os, time, random, json, uuid, logging, subprocess
import urllib.request, urllib.error
from datetime import datetime, timezone
from collections import deque
from threading import Thread, Lock

from opentelemetry import trace, metrics
from opentelemetry.sdk.trace import TracerProvider, ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult, BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    MetricExporter, MetricExportResult, PeriodicExportingMetricReader
)
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import LogExporter, LogExportResult, BatchLogRecordProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry._logs import set_logger_provider, SeverityNumber
from opentelemetry.instrumentation.logging import LoggingInstrumentor
from opentelemetry.sdk.metrics.export import AggregationTemporality
from opentelemetry.sdk.metrics._internal.point import (
    Gauge, Sum, Histogram, MetricsData
)

# ── Config ────────────────────────────────────────────────────────────────────
HOST         = "https://e2-demo-field-eng.cloud.databricks.com"
WAREHOUSE_ID = "01370556fad60fda"
CATALOG      = "akash_s_otel"
SCHEMA       = "otel"
PREFIX       = "akash_s"
SERVICE_NAME = "akash-otel-demo"

# ── Auth ──────────────────────────────────────────────────────────────────────
def get_token():
    r = subprocess.run(["databricks","--profile","e2-demo-west","auth","token"],
                       capture_output=True, text=True)
    return json.loads(r.stdout)["access_token"]

_TOKEN = get_token()
_TOKEN_LOCK = Lock()

def token():
    return _TOKEN

# ── SQL helper ────────────────────────────────────────────────────────────────
def run_sql_async(sql: str):
    """Submit SQL statement and poll until done. Returns (state, error)."""
    payload = json.dumps({
        "warehouse_id": WAREHOUSE_ID,
        "statement": sql,
        "wait_timeout": "0s",
    }).encode()
    req = urllib.request.Request(f"{HOST}/api/2.0/sql/statements",
        data=payload, headers={"Authorization": f"Bearer {token()}",
                               "Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req) as r:
        stmt_id = json.loads(r.read())["statement_id"]
    for _ in range(40):
        time.sleep(2)
        req2 = urllib.request.Request(f"{HOST}/api/2.0/sql/statements/{stmt_id}",
            headers={"Authorization": f"Bearer {token()}"})
        with urllib.request.urlopen(req2) as r2:
            d = json.loads(r2.read())
        state = d.get("status", {}).get("state", "?")
        if state in ("SUCCEEDED", "FAILED", "CANCELED", "CLOSED"):
            return state, d.get("status", {}).get("error", {})
    return "TIMEOUT", {}

def _esc(s):
    """Escape string for SQL single-quote literal."""
    return str(s).replace("'", "''")

def _json(obj):
    """Render object as SQL PARSE_JSON literal."""
    return f"PARSE_JSON('{_esc(json.dumps(obj))}')"

def _ts(nano: int) -> str:
    """Convert nanosecond epoch to SQL TIMESTAMP literal."""
    sec = nano / 1e9
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")

# ── Spans Exporter ───────────────────────────────────────────────────────────
class DatabricksSpanExporter(SpanExporter):
    TABLE = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_spans"

    def export(self, spans):
        if not spans:
            return SpanExportResult.SUCCESS
        rows = []
        for s in spans:
            tid = format(s.context.trace_id, "032x") if s.context else "0"*32
            sid = format(s.context.span_id,  "016x") if s.context else "0"*16
            psid = format(s.parent.span_id,  "016x") if s.parent else ""
            svc  = s.resource.attributes.get("service.name", SERVICE_NAME)
            attrs = dict(s.attributes) if s.attributes else {}
            st_code = s.status.status_code.name if s.status else "UNSET"
            st_msg  = (s.status.description or "") if s.status else ""
            row = (
                f"('{uuid.uuid4()}', "
                f"TIMESTAMP '{_ts(s.end_time)}', "
                f"DATE '{_ts(s.end_time)[:10]}', "
                f"'{_esc(svc)}', "
                f"'{tid}', '{sid}', '{_esc(psid)}', 0, "
                f"'{_esc(s.name)}', "
                f"'{s.kind.name}', "
                f"{s.start_time}, {s.end_time}, "
                f"{_json(attrs)}, 0, "
                f"ARRAY(), 0, ARRAY(), 0, "
                f"named_struct('message', '{_esc(st_msg)}', 'code', '{st_code}'), "
                f"named_struct('attributes', {_json({'service.name':svc})}, 'dropped_attributes_count', 0), "
                f"'', named_struct('name','opentelemetry','version','1.0','attributes',{_json({})},'dropped_attributes_count',0), '')"
            )
            rows.append(row)
        sql = (f"INSERT INTO {self.TABLE} "
               f"(record_id,time,date,service_name,trace_id,span_id,parent_span_id,flags,name,kind,"
               f"start_time_unix_nano,end_time_unix_nano,attributes,dropped_attributes_count,"
               f"events,dropped_events_count,links,dropped_links_count,status,resource,"
               f"resource_schema_url,instrumentation_scope,span_schema_url) VALUES "
               + ",".join(rows))
        try:
            state, err = run_sql_async(sql)
            if state == "SUCCEEDED":
                print(f"  [spans] inserted {len(spans)} rows")
                return SpanExportResult.SUCCESS
            print(f"  [spans] FAILED: {err}")
            return SpanExportResult.FAILURE
        except Exception as e:
            print(f"  [spans] exception: {e}")
            return SpanExportResult.FAILURE

    def shutdown(self): pass

# ── Logs Exporter ─────────────────────────────────────────────────────────────
class DatabricksLogExporter(LogExporter):
    TABLE = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_logs"

    def export(self, records):
        if not records:
            return LogExportResult.SUCCESS
        rows = []
        for r in records:
            lr    = r.log_record  # inner LogRecord
            svc   = r.resource.attributes.get("service.name", SERVICE_NAME) if r.resource else SERVICE_NAME
            tid   = format(lr.trace_id, "032x") if lr.trace_id else "0"*32
            sid   = format(lr.span_id,  "016x") if lr.span_id  else "0"*16
            sev_t = lr.severity_text or "INFO"
            sev_n = lr.severity_number.name if lr.severity_number else "INFO"
            body  = lr.body or ""
            attrs = dict(lr.attributes) if lr.attributes else {}
            ts    = lr.timestamp or int(time.time() * 1e9)
            row = (
                f"('{uuid.uuid4()}', "
                f"TIMESTAMP '{_ts(ts)}', "
                f"DATE '{_ts(ts)[:10]}', "
                f"'{_esc(svc)}', '', "
                f"'{tid}', '{sid}', "
                f"{ts}, {ts}, "
                f"'{sev_n}', '{_esc(sev_t)}', "
                f"{_json(str(body))}, "
                f"{_json(attrs)}, 0, 0, "
                f"named_struct('attributes',{_json({'service.name':svc})},'dropped_attributes_count',0), "
                f"'', named_struct('name','opentelemetry','version','1.0','attributes',{_json({})},'dropped_attributes_count',0), '')"
            )
            rows.append(row)
        sql = (f"INSERT INTO {self.TABLE} "
               f"(record_id,time,date,service_name,event_name,trace_id,span_id,"
               f"time_unix_nano,observed_time_unix_nano,severity_number,severity_text,"
               f"body,attributes,dropped_attributes_count,flags,resource,"
               f"resource_schema_url,instrumentation_scope,log_schema_url) VALUES "
               + ",".join(rows))
        try:
            state, err = run_sql_async(sql)
            if state == "SUCCEEDED":
                print(f"  [logs]  inserted {len(records)} rows")
                return LogExportResult.SUCCESS
            print(f"  [logs]  FAILED: {err}")
            return LogExportResult.FAILURE
        except Exception as e:
            print(f"  [logs]  exception: {e}")
            return LogExportResult.FAILURE

    def shutdown(self): pass

# ── Metrics Exporter ──────────────────────────────────────────────────────────
class DatabricksMetricExporter(MetricExporter):
    TABLE = f"{CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"
    preferred_temporality = {
        metrics.Counter: AggregationTemporality.CUMULATIVE,
        metrics.Histogram: AggregationTemporality.CUMULATIVE,
        metrics.ObservableCounter: AggregationTemporality.CUMULATIVE,
        metrics.ObservableGauge: AggregationTemporality.CUMULATIVE,
        metrics.ObservableUpDownCounter: AggregationTemporality.CUMULATIVE,
        metrics.UpDownCounter: AggregationTemporality.CUMULATIVE,
    }
    preferred_aggregation = {}

    def export(self, metrics_data, **kwargs):
        rows = []
        for rm in metrics_data.resource_metrics:
            svc = rm.resource.attributes.get("service.name", SERVICE_NAME)
            for sm in rm.scope_metrics:
                for m in sm.metrics:
                    for dp in m.data.data_points:
                        ts = dp.time_unix_nano if hasattr(dp, "time_unix_nano") else int(time.time()*1e9)
                        st = dp.start_time_unix_nano if hasattr(dp, "start_time_unix_nano") else ts
                        attrs = dict(dp.attributes) if dp.attributes else {}
                        mtype = type(m.data).__name__.upper()

                        if isinstance(m.data, Gauge):
                            val = dp.value
                            metric_col = f"named_struct('value',CAST({val} AS DOUBLE),'exemplars',ARRAY(),'attributes',{_json(attrs)},'flags',0)"
                            cols_extra = f", {metric_col}, NULL, NULL, NULL, NULL"
                            ins = "gauge"
                        elif isinstance(m.data, Sum):
                            val = dp.value
                            metric_col = f"named_struct('value',CAST({val} AS DOUBLE),'exemplars',ARRAY(),'attributes',{_json(attrs)},'flags',0,'aggregation_temporality','CUMULATIVE','is_monotonic',{str(m.data.is_monotonic).upper()})"
                            cols_extra = f", NULL, {metric_col}, NULL, NULL, NULL"
                            ins = "sum"
                        elif isinstance(m.data, Histogram):
                            counts = list(dp.bucket_counts) if dp.bucket_counts else []
                            bounds = list(dp.explicit_bounds) if dp.explicit_bounds else []
                            metric_col = (
                                f"named_struct('count',{dp.count},'sum',CAST({dp.sum or 0} AS DOUBLE),"
                                f"'bucket_counts',ARRAY({','.join(str(x) for x in counts)}),"
                                f"'explicit_bounds',ARRAY({','.join(str(x) for x in bounds)}),"
                                f"'exemplars',ARRAY(),'attributes',{_json(attrs)},'flags',0,"
                                f"'min',CAST({dp.min if dp.min is not None else 0} AS DOUBLE),"
                                f"'max',CAST({dp.max if dp.max is not None else 0} AS DOUBLE),"
                                f"'aggregation_temporality','CUMULATIVE')"
                            )
                            cols_extra = f", NULL, NULL, {metric_col}, NULL, NULL"
                            ins = "histogram"
                        else:
                            continue

                        row = (
                            f"('{uuid.uuid4()}', "
                            f"TIMESTAMP '{_ts(ts)}', "
                            f"DATE '{_ts(ts)[:10]}', "
                            f"'{_esc(svc)}', "
                            f"{st}, {ts}, "
                            f"'{_esc(m.name)}', "
                            f"'{_esc(m.description or '')}', "
                            f"'{_esc(m.unit or '')}', "
                            f"'{mtype}'"
                            f"{cols_extra}, "
                            f"NULL, "
                            f"named_struct('attributes',{_json({'service.name':svc})},'dropped_attributes_count',0), "
                            f"'', named_struct('name','opentelemetry','version','1.0','attributes',{_json({})},'dropped_attributes_count',0), '')"
                        )
                        rows.append(row)

        if not rows:
            return MetricExportResult.SUCCESS

        sql = (f"INSERT INTO {self.TABLE} "
               f"(record_id,time,date,service_name,start_time_unix_nano,time_unix_nano,"
               f"name,description,unit,metric_type,gauge,sum,histogram,exponential_histogram,summary,"
               f"metadata,resource,resource_schema_url,instrumentation_scope,metric_schema_url) VALUES "
               + ",".join(rows))
        try:
            state, err = run_sql_async(sql)
            if state == "SUCCEEDED":
                print(f"  [metrics] inserted {len(rows)} rows")
                return MetricExportResult.SUCCESS
            print(f"  [metrics] FAILED: {err}")
            return MetricExportResult.FAILURE
        except Exception as e:
            print(f"  [metrics] exception: {e}")
            return MetricExportResult.FAILURE

    def force_flush(self, timeout_millis=10000): return True

    def shutdown(self, timeout_millis=30000, **kwargs): pass

# ── Providers ─────────────────────────────────────────────────────────────────
resource = Resource.create({"service.name": SERVICE_NAME, "service.version": "1.0.0"})

tracer_provider = TracerProvider(resource=resource)
tracer_provider.add_span_processor(BatchSpanProcessor(DatabricksSpanExporter(),
    max_export_batch_size=10, schedule_delay_millis=5000))
trace.set_tracer_provider(tracer_provider)

metric_reader = PeriodicExportingMetricReader(DatabricksMetricExporter(), export_interval_millis=15_000)
meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
metrics.set_meter_provider(meter_provider)

logger_provider = LoggerProvider(resource=resource)
logger_provider.add_log_record_processor(BatchLogRecordProcessor(DatabricksLogExporter(),
    max_export_batch_size=10, schedule_delay_millis=5000))
set_logger_provider(logger_provider)

LoggingInstrumentor().instrument(set_logging_format=True)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(SERVICE_NAME)

tracer = trace.get_tracer(SERVICE_NAME)
meter  = metrics.get_meter(SERVICE_NAME)

# ── Instruments ───────────────────────────────────────────────────────────────
request_counter   = meter.create_counter("http.requests.total", unit="1")
latency_histogram = meter.create_histogram("http.request.duration", unit="ms")
error_counter     = meter.create_counter("http.errors.total", unit="1")
active_sessions   = meter.create_up_down_counter("active.sessions", unit="1")

ENDPOINTS   = ["/api/users", "/api/orders", "/api/payments", "/api/inventory", "/api/reports"]
STATUS_CODES = [200]*14 + [400]*2 + [404]*2 + [500]*2

def simulate_db_query():
    with tracer.start_as_current_span("db.query") as span:
        table = random.choice(["users", "orders", "payments"])
        qt    = random.uniform(2, 120)
        span.set_attribute("db.system", "postgresql")
        span.set_attribute("db.name", "commerce_db")
        span.set_attribute("db.statement", f"SELECT * FROM {table} WHERE id = ?")
        time.sleep(qt / 1000)
        if random.random() < 0.05:
            span.set_status(trace.StatusCode.ERROR, "Connection timeout")
            logger.error("DB query timeout on table %s", table)
            return False
    return True

def handle_request():
    endpoint = random.choice(ENDPOINTS)
    status   = random.choice(STATUS_CODES)
    latency  = random.uniform(10, 600)
    user_id  = random.randint(1000, 9999)
    region   = random.choice(["us-west","us-east","eu-west"])

    with tracer.start_as_current_span(f"HTTP GET {endpoint}") as span:
        span.set_attribute("http.method", "GET")
        span.set_attribute("http.route", endpoint)
        span.set_attribute("http.status_code", status)
        span.set_attribute("enduser.id", str(user_id))
        span.set_attribute("cloud.region", region)
        simulate_db_query()
        time.sleep(latency / 1000)
        request_counter.add(1, {"endpoint": endpoint, "region": region})
        latency_histogram.record(latency, {"endpoint": endpoint})
        if status >= 400:
            error_counter.add(1, {"status": str(status), "endpoint": endpoint})
            span.set_status(trace.StatusCode.ERROR, f"HTTP {status}")
            logger.warning("HTTP error %d on %s user=%s", status, endpoint, user_id)
        else:
            logger.info("HTTP 200 %s latency=%.1fms user=%s", endpoint, latency, user_id)
    return status

def main():
    print(f"Databricks OTel Direct Ingest Demo")
    print(f"Tables: {CATALOG}.{SCHEMA}.{PREFIX}_otel_{{spans,logs,metrics}}")
    print("Generating telemetry and writing to UC tables...\n")

    active_sessions.add(random.randint(5, 15))
    iteration = 0

    while True:
        iteration += 1
        batch = random.randint(3, 6)
        for _ in range(batch):
            handle_request()
        print(f"[{iteration:04d}] batch={batch} — waiting for flush to UC tables...")
        time.sleep(5)

if __name__ == "__main__":
    main()
