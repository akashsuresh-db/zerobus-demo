#!/bin/bash
# Start the OTel simulator as a background process, then launch Streamlit
echo "[start.sh] CWD: $(pwd)"
echo "[start.sh] Python: $(which python3 2>/dev/null || which python 2>/dev/null || echo NOT_FOUND)"
echo "[start.sh] Files: $(ls *.py 2>/dev/null | tr '\n' ' ')"
echo "[start.sh] Env: CLIENT_ID=${DATABRICKS_CLIENT_ID:+SET} SECRET=${DATABRICKS_CLIENT_SECRET:+SET}"

# Prefer the venv python (has all installed packages), fall back to system python
if [ -f ".venv/bin/python3" ]; then
    PYTHON=".venv/bin/python3"
elif [ -f ".venv/bin/python" ]; then
    PYTHON=".venv/bin/python"
else
    PYTHON=$(which python3 2>/dev/null || which python 2>/dev/null)
fi
echo "[start.sh] Using Python: $PYTHON"

if [ -z "$PYTHON" ]; then
    echo "[start.sh] ERROR: no python found!"
else
    echo "[start.sh] Starting simulator with $PYTHON..."
    $PYTHON simulator.py &
    echo "[start.sh] Simulator PID: $!"
fi

echo "[start.sh] Starting Streamlit..."
exec streamlit run app.py \
  --server.port=8000 \
  --server.address=0.0.0.0 \
  --server.headless=true \
  --server.enableCORS=false \
  --server.enableXsrfProtection=false \
  --server.enableWebsocketCompression=false
