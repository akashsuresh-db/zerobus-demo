"""
Databricks OTel Live Dashboard — powered by Zerobus
- Streamlit web app deployed on Databricks Apps
- Simulator runs as a supervised subprocess via start.sh
- Spans/logs/metrics flow via OTLP gRPC → Zerobus → UC Delta tables
- Dashboard reads live from UC tables via SQL Warehouse
"""
import streamlit as st
import time, json, urllib.request, os
from datetime import datetime, timezone

from otel_exporter import get_token, HOST, WAREHOUSE_ID, CATALOG, SCHEMA, PREFIX, _get_host

# ── Query helper ──────────────────────────────────────────────────────────────
def _query(sql: str, timeout_s: int = 40) -> list[dict]:
    tok = get_token()
    effective_host = _get_host()
    payload = json.dumps({"warehouse_id": WAREHOUSE_ID, "statement": sql, "wait_timeout": "0s"}).encode()
    req = urllib.request.Request(
        f"{effective_host}/api/2.0/sql/statements", data=payload,
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            stmt_id = json.loads(r.read())["statement_id"]
    except Exception as e:
        st.error(f"Query failed ({effective_host}): {e}")
        return []

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        time.sleep(2)
        try:
            req2 = urllib.request.Request(
                f"{effective_host}/api/2.0/sql/statements/{stmt_id}",
                headers={"Authorization": f"Bearer {get_token()}"}
            )
            with urllib.request.urlopen(req2, timeout=10) as r2:
                d = json.loads(r2.read())
            state = d.get("status", {}).get("state", "?")
            if state == "SUCCEEDED":
                cols = [c["name"] for c in d.get("manifest", {}).get("schema", {}).get("columns", [])]
                rows = d.get("result", {}).get("data_array", []) or []
                return [dict(zip(cols, row)) for row in rows]
            if state in ("FAILED", "CANCELED"):
                return []
        except Exception:
            pass
    return []


# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="OTel Live Dashboard",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── Header ────────────────────────────────────────────────────────────────────
st.title("📡 OpenTelemetry Live Dashboard — Zerobus")
st.caption(
    f"Tables: `{CATALOG}.{SCHEMA}.{PREFIX}_otel_{{spans,logs,metrics}}` · "
    f"Pipeline: OTel SDK → OTLP gRPC → Zerobus → UC Delta · "
    f"Auto-refresh every 20s"
)

# ── Auth / connection status ──────────────────────────────────────────────────
_tok = get_token()
_host_used = _get_host()
_db_export_tok = os.environ.get("DATABRICKS_EXPORT_TOKEN", "")
_client_id     = os.environ.get("DATABRICKS_CLIENT_ID", "")
_client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")

col_s1, col_s2, col_s3 = st.columns(3)
col_s1.caption(f"Host: `{_host_used}`")
col_s2.caption(f"SQL Token: `{'✅ SET' if _tok else '❌ MISSING'}`")
col_s3.caption(f"Zerobus M2M: `{'✅ SET' if (_client_id and _client_secret) else '❌ MISSING'}`")

st.divider()

# ── Live counts ───────────────────────────────────────────────────────────────
counts = _query(
    f"SELECT 'spans' AS s, COUNT(*) AS n FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans "
    f"UNION ALL SELECT 'logs', COUNT(*) FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs "
    f"UNION ALL SELECT 'metrics', COUNT(*) FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics"
)
count_map = {r["s"]: int(r["n"]) for r in counts}

c1, c2, c3, c4 = st.columns(4)
c1.metric("Total Spans",   f"{count_map.get('spans',   0):,}")
c2.metric("Total Logs",    f"{count_map.get('logs',    0):,}")
c3.metric("Total Metrics", f"{count_map.get('metrics', 0):,}")
c4.metric("Zerobus Writer", "🟢 Running", help="Simulator generates ~3 req/s; exported via OTLP gRPC to Zerobus")

st.divider()
col_left, col_right = st.columns(2)

# ── Recent spans ──────────────────────────────────────────────────────────────
with col_left:
    st.subheader("⚡ Recent Spans (last 20)")
    recent_spans = _query(
        f"SELECT time, service_name, name, "
        f"ROUND((end_time_unix_nano - start_time_unix_nano)/1e6, 1) AS duration_ms, "
        f"status.code AS status "
        f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans "
        f"ORDER BY time DESC LIMIT 20"
    )
    if recent_spans:
        import pandas as pd
        df = pd.DataFrame(recent_spans)
        df["status"] = df["status"].fillna("OK")
        st.dataframe(df, use_container_width=True, hide_index=True)
    else:
        st.info("No spans yet — Zerobus warming up...")

# ── Log severity breakdown ────────────────────────────────────────────────────
with col_right:
    st.subheader("📋 Log Severity Breakdown")
    sev_rows = _query(
        f"SELECT severity_text, COUNT(*) AS cnt "
        f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs "
        f"GROUP BY severity_text ORDER BY cnt DESC"
    )
    if sev_rows:
        import plotly.graph_objects as go
        labels = [r["severity_text"] for r in sev_rows]
        values = [int(r["cnt"]) for r in sev_rows]
        colors = {"ERROR":"#e74c3c","WARN":"#f39c12","WARNING":"#f39c12",
                  "INFO":"#3498db","DEBUG":"#95a5a6"}
        fig = go.Figure(go.Pie(
            labels=labels, values=values,
            marker_colors=[colors.get(l, "#bdc3c7") for l in labels],
            hole=0.4, textinfo="label+percent+value"
        ))
        fig.update_layout(margin=dict(t=0,b=0,l=0,r=0), height=300,
                          showlegend=False, paper_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No log data yet...")

st.divider()
col_a, col_b = st.columns(2)

# ── Top endpoints ─────────────────────────────────────────────────────────────
with col_a:
    st.subheader("🌐 Top Endpoints by Spans")
    ep_rows = _query(
        f"SELECT name AS endpoint, "
        f"COUNT(*) AS spans, "
        f"ROUND(AVG((end_time_unix_nano-start_time_unix_nano)/1e6),1) AS avg_ms "
        f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans "
        f"WHERE name LIKE 'GET %' OR name LIKE 'POST %' OR name LIKE 'PUT %' OR name LIKE 'DELETE %' OR name LIKE 'PATCH %' "
        f"GROUP BY endpoint ORDER BY spans DESC LIMIT 10"
    )
    if ep_rows:
        import pandas as pd, plotly.express as px
        df = pd.DataFrame(ep_rows)
        df["spans"] = df["spans"].astype(int)
        fig = px.bar(df, x="spans", y="endpoint", orientation="h",
                     color="avg_ms", color_continuous_scale="RdYlGn_r",
                     labels={"spans":"Span Count","avg_ms":"Avg Latency (ms)"})
        fig.update_layout(height=320, margin=dict(t=0,b=0,l=0,r=0),
                          paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
                          yaxis=dict(autorange="reversed"))
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No endpoint data yet...")

# ── Recent error logs ─────────────────────────────────────────────────────────
with col_b:
    st.subheader("🚨 Recent Errors & Warnings")
    err_logs = _query(
        f"SELECT time, severity_text, CAST(body AS STRING) AS message "
        f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs "
        f"WHERE severity_text IN ('ERROR','WARN','WARNING') "
        f"AND time > CURRENT_TIMESTAMP - INTERVAL 24 HOURS "
        f"ORDER BY time DESC LIMIT 15"
    )
    if err_logs:
        import pandas as pd
        df = pd.DataFrame(err_logs)
        df["message"] = df["message"].str.strip('"').str[:80]
        df["sev"] = df["severity_text"].map({"ERROR": "🔴 ERROR", "WARN": "🟡 WARN", "WARNING": "🟡 WARN"}).fillna(df["severity_text"])
        st.dataframe(
            df[["time", "sev", "message"]].rename(columns={"sev": "severity"}),
            use_container_width=True, hide_index=True
        )
    else:
        st.info("No errors yet — things are looking good!")

st.divider()

# ── Metrics summary ───────────────────────────────────────────────────────────
st.subheader("📊 Metric Instruments")
met_rows = _query(
    f"SELECT name, metric_type, COUNT(*) AS data_points "
    f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_metrics "
    f"GROUP BY name, metric_type ORDER BY data_points DESC LIMIT 12"
)
if met_rows:
    import pandas as pd
    df = pd.DataFrame(met_rows)
    df["data_points"] = df["data_points"].astype(int)
    st.dataframe(df, use_container_width=True, hide_index=True)
else:
    st.info("No metric data yet...")

# ── Zerobus pipeline health ───────────────────────────────────────────────────
st.divider()
st.subheader("🔌 Zerobus Pipeline Health")

zb_col1, zb_col2, zb_col3 = st.columns(3)
with zb_col1:
    rate_rows = _query(
        f"SELECT ROUND(COUNT(*) / 5.0, 1) AS rate "
        f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans "
        f"WHERE time > CURRENT_TIMESTAMP - INTERVAL 5 MINUTES"
    )
    rate = float(rate_rows[0]["rate"]) if rate_rows and rate_rows[0]["rate"] else 0
    st.metric("Spans/min (avg 5m)", f"{rate:,.1f}", help="Avg spans per minute over the last 5 minutes via Zerobus")

with zb_col2:
    log_rate_rows = _query(
        f"SELECT ROUND(COUNT(*) / 5.0, 1) AS rate "
        f"FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_logs "
        f"WHERE time > CURRENT_TIMESTAMP - INTERVAL 5 MINUTES"
    )
    log_rate = float(log_rate_rows[0]["rate"]) if log_rate_rows and log_rate_rows[0]["rate"] else 0
    st.metric("Logs/min (avg 5m)", f"{log_rate:,.1f}", help="Avg log records per minute over the last 5 minutes via Zerobus")

with zb_col3:
    newest_rows = _query(
        f"SELECT MAX(time) AS latest FROM {CATALOG}.{SCHEMA}.{PREFIX}_otel_spans"
    )
    latest_ts = newest_rows[0]["latest"] if newest_rows else "unknown"
    st.metric("Last Write", latest_ts[:19] if latest_ts else "—", help="Timestamp of the most recent span written by Zerobus")

# ── Footer ────────────────────────────────────────────────────────────────────
st.divider()
ts = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
st.caption(f"Last refreshed: **{ts}** · OTel SDK → OTLP gRPC → Zerobus → `{CATALOG}.{SCHEMA}` UC tables")

# ── Auto-refresh ──────────────────────────────────────────────────────────────
time.sleep(20)
st.rerun()
