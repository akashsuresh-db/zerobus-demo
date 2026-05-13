#!/bin/bash
# Container entrypoint — starts three processes in order:
#   1. OTel Collector  (handles all Zerobus auth, queuing, retry)
#   2. Simulator       (supervised, exports plain OTLP to localhost:4317)
#   3. Streamlit       (dashboard, reads UC tables via SQL API)

echo "[start.sh] CWD: $(pwd)"
echo "[start.sh] Python: $(which python3 2>/dev/null || which python 2>/dev/null || echo NOT_FOUND)"
echo "[start.sh] Files: $(ls *.py 2>/dev/null | tr '\n' ' ')"
echo "[start.sh] Env: CLIENT_ID=${DATABRICKS_CLIENT_ID:+SET} SECRET=${DATABRICKS_CLIENT_SECRET:+SET}"

# ── Find Python ───────────────────────────────────────────────────────────────
if [ -f ".venv/bin/python3" ]; then
    PYTHON=".venv/bin/python3"
elif [ -f ".venv/bin/python" ]; then
    PYTHON=".venv/bin/python"
else
    PYTHON=$(which python3 2>/dev/null || which python 2>/dev/null)
fi
echo "[start.sh] Using Python: $PYTHON"
if [ -z "$PYTHON" ]; then
    echo "[start.sh] ERROR: no python found"
    exit 1
fi

# ── Acquire otelcol-contrib binary ────────────────────────────────────────────
OTELCOL_VERSION="0.120.0"
OTELCOL_SHA256="81bf885bc9a86705feb3c113c5a356571390e3601eb651ffcf2b3428f6571adb"
OTELCOL_URL="https://github.com/open-telemetry/opentelemetry-collector-releases/releases/download/v${OTELCOL_VERSION}/otelcol-contrib_${OTELCOL_VERSION}_linux_amd64.tar.gz"

if [ ! -f "./otelcol-contrib" ]; then
    echo "[start.sh] otelcol-contrib not found — downloading v${OTELCOL_VERSION}..."
    DOWNLOAD_OK=0
    for attempt in 1 2 3; do
        echo "[start.sh] Download attempt $attempt of 3..."
        if $PYTHON -c "
import urllib.request, sys
try:
    urllib.request.urlretrieve(sys.argv[1], './otelcol-contrib.tar.gz')
    print('[start.sh] Download complete', flush=True)
    sys.exit(0)
except Exception as e:
    print(f'[start.sh] Download failed: {e}', flush=True)
    sys.exit(1)
" "$OTELCOL_URL"; then
            DOWNLOAD_OK=1
            break
        fi
        echo "[start.sh] Attempt $attempt failed — waiting 10s before retry"
        sleep 10
    done

    if [ $DOWNLOAD_OK -eq 0 ]; then
        echo "[start.sh] ERROR: all download attempts failed — cannot start collector"
        exit 1
    fi

    ACTUAL_SHA=$($PYTHON -c "
import hashlib
with open('./otelcol-contrib.tar.gz', 'rb') as f:
    print(hashlib.sha256(f.read()).hexdigest())
")
    if [ "$ACTUAL_SHA" != "$OTELCOL_SHA256" ]; then
        echo "[start.sh] ERROR: SHA256 mismatch — expected $OTELCOL_SHA256 got $ACTUAL_SHA"
        rm -f ./otelcol-contrib.tar.gz
        exit 1
    fi
    echo "[start.sh] SHA256 verified OK"

    tar xzf otelcol-contrib.tar.gz otelcol-contrib
    chmod +x ./otelcol-contrib
    rm -f otelcol-contrib.tar.gz
    echo "[start.sh] otelcol-contrib ready"
else
    echo "[start.sh] otelcol-contrib already present — skipping download"
fi

# ── Fetch Zerobus M2M token and write to /tmp/zerobus_token ──────────────────
# bearertokenauth extension reads from this file. Token is valid ~1h which
# covers the full container lifecycle for normal usage.
echo "[start.sh] Fetching Zerobus M2M token..."
$PYTHON -c "
import urllib.request, urllib.parse, json, os, sys

auth_details = json.dumps([
    {'type':'unity_catalog_privileges','privileges':['USE CATALOG'],
     'object_type':'CATALOG','object_full_path':'akash_s_otel'},
    {'type':'unity_catalog_privileges','privileges':['USE SCHEMA'],
     'object_type':'SCHEMA','object_full_path':'akash_s_otel.otel'},
    {'type':'unity_catalog_privileges','privileges':['SELECT','MODIFY'],
     'object_type':'TABLE','object_full_path':'akash_s_otel.otel.akash_s_otel_spans'},
    {'type':'unity_catalog_privileges','privileges':['SELECT','MODIFY'],
     'object_type':'TABLE','object_full_path':'akash_s_otel.otel.akash_s_otel_logs'},
    {'type':'unity_catalog_privileges','privileges':['SELECT','MODIFY'],
     'object_type':'TABLE','object_full_path':'akash_s_otel.otel.akash_s_otel_metrics'},
])

data = urllib.parse.urlencode({
    'grant_type': 'client_credentials',
    'client_id': os.environ['DATABRICKS_CLIENT_ID'],
    'client_secret': os.environ['DATABRICKS_CLIENT_SECRET'],
    'scope': 'all-apis',
    'resource': 'api://databricks/workspaces/1444828305810485/zerobusDirectWriteApi',
    'authorization_details': auth_details,
}).encode()

req = urllib.request.Request(
    'https://e2-demo-field-eng.cloud.databricks.com/oidc/v1/token',
    data=data,
    headers={'Content-Type': 'application/x-www-form-urlencoded'},
)
try:
    with urllib.request.urlopen(req, timeout=30) as r:
        token = json.loads(r.read())['access_token']
    with open('/tmp/zerobus_token', 'w') as f:
        f.write(token)
    print('[start.sh] Zerobus token fetched OK', flush=True)
except Exception as e:
    print(f'[start.sh] ERROR: could not fetch Zerobus token: {e}', flush=True)
    sys.exit(1)
"
if [ $? -ne 0 ]; then
    echo "[start.sh] ERROR: Zerobus token fetch failed — cannot start collector"
    exit 1
fi

# ── Start OTel Collector ──────────────────────────────────────────────────────
echo "[start.sh] Starting OTel Collector..."
./otelcol-contrib --config collector.yaml 2>&1 | sed 's/^/[collector] /' &
COLLECTOR_PID=$!
echo "[start.sh] Collector PID: $COLLECTOR_PID"

echo "[start.sh] Waiting for collector health check at :13133..."
WAIT=0
until $PYTHON -c "
import urllib.request, sys
try:
    with urllib.request.urlopen('http://localhost:13133/', timeout=2) as r:
        sys.exit(0 if r.status == 200 else 1)
except Exception:
    sys.exit(1)
" 2>/dev/null; do
    if [ $WAIT -ge 60 ]; then
        echo "[start.sh] ERROR: collector health check did not pass within 30s — aborting"
        exit 1
    fi
    sleep 0.5
    WAIT=$((WAIT + 1))
done
echo "[start.sh] Collector healthy (waited $((WAIT / 2))s)"

# ── Start supervised simulator ────────────────────────────────────────────────
echo "[start.sh] Starting supervised simulator..."
(
    while true; do
        echo "[supervisor] Starting simulator.py at $(date -u +%H:%M:%SZ)"
        $PYTHON simulator.py
        EXIT_CODE=$?
        echo "[supervisor] simulator.py exited with code $EXIT_CODE at $(date -u +%H:%M:%SZ) — restarting in 5s"
        sleep 5
    done
) &
echo "[start.sh] Supervisor PID: $!"

# ── Start Streamlit (foreground — keeps container alive) ──────────────────────
echo "[start.sh] Starting Streamlit..."
exec streamlit run app.py \
  --server.port=8000 \
  --server.address=0.0.0.0 \
  --server.headless=true \
  --server.enableCORS=false \
  --server.enableXsrfProtection=false \
  --server.enableWebsocketCompression=false
