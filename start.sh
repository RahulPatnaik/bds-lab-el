#!/usr/bin/env bash
# ============================================================================
# DistCF-SOFA Showcase — one-command launcher
# ----------------------------------------------------------------------------
# Starts the Flask backend and the React frontend for the pipeline dashboard.
#
#   ./start.sh          Production: build the frontend, serve it from Flask
#                       at http://127.0.0.1:8777  (one process, one URL)
#
#   ./start.sh --dev    Development: Flask on :8777 + Vite hot-reload dev
#                       server on :5173. Open the 5173 URL; it proxies /api
#                       to Flask. Edits to src/ reload live.
#
# Ctrl+C stops everything it started.
# ============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SHOWCASE="${HERE}/showcase"
FRONTEND="${SHOWCASE}/frontend"
SERVER="${SHOWCASE}/server"
PORT_BACKEND=8777
PORT_DEV=5173

DEV=0
[[ "${1:-}" == "--dev" ]] && DEV=1

# ---- preflight -------------------------------------------------------------
need() { command -v "$1" >/dev/null 2>&1 || { echo "ERROR: '$1' not found on PATH."; exit 1; }; }
need python3
need node
need npm
command -v spark-submit >/dev/null 2>&1 || \
  echo "WARNING: spark-submit not on PATH — the Run button will fail until it is."
python3 -c "import flask" 2>/dev/null || { echo "ERROR: Flask not installed. Run: pip install flask openpyxl"; exit 1; }

# ---- free the backend port if something is already listening ---------------
if ss -ltn 2>/dev/null | grep -q ":${PORT_BACKEND}\b"; then
  echo "Port ${PORT_BACKEND} is in use — stopping the existing server."
  pkill -f "showcase/server/app.py" 2>/dev/null || true
  sleep 1
fi

# ---- frontend deps (install once) ------------------------------------------
if [[ ! -d "${FRONTEND}/node_modules" ]]; then
  echo "[setup] installing frontend dependencies (first run)…"
  ( cd "${FRONTEND}" && npm install )
fi

# ---- track children so we can clean up on exit -----------------------------
PIDS=()
cleanup() {
  echo ""
  echo "[stop] shutting down…"
  for pid in "${PIDS[@]:-}"; do
    [[ -n "${pid}" ]] && kill "${pid}" 2>/dev/null || true
  done
  exit 0
}
trap cleanup INT TERM

echo "============================================================"
echo "  DistCF-SOFA Showcase"
echo "============================================================"

if [[ "${DEV}" -eq 1 ]]; then
  # ---- DEV MODE: Flask API + Vite dev server -------------------------------
  echo "[backend] Flask API on  http://127.0.0.1:${PORT_BACKEND}"
  ( cd "${SERVER}" && python3 app.py ) &
  PIDS+=("$!")

  echo "[frontend] Vite dev on  http://127.0.0.1:${PORT_DEV}  (open this one)"
  ( cd "${FRONTEND}" && npm run dev ) &
  PIDS+=("$!")

  echo ""
  echo ">> Open  http://127.0.0.1:${PORT_DEV}   (Ctrl+C to stop)"
  wait
else
  # ---- PROD MODE: build once, Flask serves everything ----------------------
  echo "[build] building the frontend…"
  ( cd "${FRONTEND}" && npm run build )

  echo ""
  echo ">> Open  http://127.0.0.1:${PORT_BACKEND}   (Ctrl+C to stop)"
  echo ""
  ( cd "${SERVER}" && exec python3 app.py )
fi
