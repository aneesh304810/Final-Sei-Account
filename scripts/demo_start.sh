#!/usr/bin/env bash
# ============================================================
# demo_start.sh — Launch SEI demo end-to-end
# Run this inside your ODH code-server terminal
# ============================================================
set -e
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info()  { echo -e "${GREEN}[INFO]${NC}  $1"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $1"; }
error() { echo -e "${RED}[ERROR]${NC} $1"; }

# ── 1. Install deps ───────────────────────────────────────────────────────────
info "Installing Python deps..."
pip install flask requests --quiet 2>&1 | tail -1

# ── 2. Start mock SEI API ─────────────────────────────────────────────────────
info "Starting Mock SEI API on :5001..."
pkill -f "mock_sei_api/app.py" 2>/dev/null || true
sleep 1
python mock_sei_api/app.py > /tmp/sei_api.log 2>&1 &
SEI_PID=$!
sleep 2

# Health check
if curl -sf http://localhost:5001/health > /dev/null; then
    info "✅ Mock SEI API is UP (PID $SEI_PID)"
else
    error "Mock SEI API failed to start. Check /tmp/sei_api.log"
    cat /tmp/sei_api.log
    exit 1
fi

# ── 3. Copy DAG to Airflow ────────────────────────────────────────────────────
info "Deploying DAG to Airflow..."
AIRFLOW_DAGS="${AIRFLOW_HOME:-/opt/airflow}/dags"
mkdir -p "$AIRFLOW_DAGS/sei_demo"

cp -r sei_client "$AIRFLOW_DAGS/sei_demo/"
cp dags/sei_accounting_transform.py "$AIRFLOW_DAGS/"
info "✅ DAG deployed to $AIRFLOW_DAGS"

# ── 4. Wait for Airflow to parse ──────────────────────────────────────────────
info "Waiting for Airflow to parse DAG (15s)..."
sleep 15

# ── 5. Trigger DAG ────────────────────────────────────────────────────────────
info "Triggering sei_accounting_transform..."
airflow dags trigger sei_accounting_transform \
    --conf '{"demo_mode": true, "triggered_by": "demo_start.sh"}' 2>/dev/null || \
airflow dags trigger sei_accounting_transform 2>/dev/null || \
warn "Could not trigger via CLI — trigger manually in Airflow UI"

echo ""
info "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
info "🚀 Demo is running!"
info ""
info "  Mock SEI API:  http://localhost:5001"
info "  Airflow UI:    http://localhost:8080  (via proxy)"
info "  DAG:           sei_accounting_transform"
info ""
info "  API endpoints to demo manually:"
info "    curl -H 'X-API-Key: demo-key-bbh-001' http://localhost:5001/v1/accounts"
info "    curl -H 'X-API-Key: demo-key-bbh-001' http://localhost:5001/v1/accounts/ACC001/transactions"
info "    curl -H 'X-API-Key: demo-key-bbh-001' http://localhost:5001/v1/accounts/ACC003/nav"
info "    curl -H 'X-API-Key: demo-key-bbh-001' http://localhost:5001/v1/errors/PRICE_STALE"
info "    curl -X POST -H 'X-API-Key: demo-key-bbh-001' http://localhost:5001/v1/errors/PRICE_STALE/fix"
info "    curl -X POST -H 'X-API-Key: demo-key-bbh-001' http://localhost:5001/v1/errors/ACCOUNT_SUSPENDED/fix"
info ""
info "  SEI API logs:  tail -f /tmp/sei_api.log"
info "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
