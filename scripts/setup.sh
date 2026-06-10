#!/usr/bin/env bash
# scripts/setup.sh
# ─────────────────────────────────────────────────────────────────────────────
# One-shot setup for the SEI Accounting Demo inside the ODH VSCode workbench
# (Airflow 3.2.1 + dbt image)
#
# Usage:
#   cd sei-accounting-demo
#   bash scripts/setup.sh
#
# What it does:
#   1. Installs flask + requests into the workbench Python env
#   2. Configures .env from .env.example if not present
#   3. Creates the Airflow DB (sqlite) and admin user if not initialised
#   4. Deploys DAGs + sei_client package to AIRFLOW_HOME/dags
#   5. Starts the mock SEI API in the background
#   6. Verifies everything is healthy
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; BOLD='\033[1m'; NC='\033[0m'
ok()   { echo -e "${GREEN}[OK]${NC}    $1"; }
warn() { echo -e "${YELLOW}[WARN]${NC}  $1"; }
err()  { echo -e "${RED}[ERROR]${NC} $1"; exit 1; }
hdr()  { echo -e "\n${BOLD}── $1 ──${NC}"; }

echo -e "${BOLD}"
echo "╔══════════════════════════════════════════════════════╗"
echo "║   SEI Accounting Demo — ODH Setup                   ║"
echo "╚══════════════════════════════════════════════════════╝"
echo -e "${NC}"

# ── 0. Detect environment ─────────────────────────────────────────────────────
hdr "Environment detection"
PYTHON=${PYTHON:-python3}
PIP=${PIP:-pip3}
AIRFLOW_HOME=${AIRFLOW_HOME:-/opt/airflow}
DAGS_DIR=${AIRFLOW__CORE__DAGS_FOLDER:-${AIRFLOW_HOME}/dags}

echo "  Python     : $($PYTHON --version 2>&1)"
echo "  Airflow    : $(airflow version 2>/dev/null || echo 'not found in PATH')"
echo "  AIRFLOW_HOME: $AIRFLOW_HOME"
echo "  DAGS_DIR   : $DAGS_DIR"
echo "  dbt        : $(dbt --version 2>/dev/null | head -1 || echo 'not found in PATH')"

# ── 1. .env ───────────────────────────────────────────────────────────────────
hdr "Environment file"
if [ ! -f .env ]; then
    cp .env.example .env
    ok "Created .env from .env.example"
    warn "Review .env and update SEI_FILE_DROP_DIR if needed"
else
    ok ".env already exists"
fi
set -a; source .env 2>/dev/null || true; set +a

# ── 2. Python deps ────────────────────────────────────────────────────────────
hdr "Python dependencies"
$PIP install flask requests --quiet 2>&1 | grep -v "^Requirement already"
ok "flask + requests installed"

# ── 3. File drop directory ────────────────────────────────────────────────────
hdr "File drop directory"
SEI_FILE_DROP_DIR=${SEI_FILE_DROP_DIR:-/opt/airflow/file_drop}
mkdir -p "$SEI_FILE_DROP_DIR"
ok "File drop: $SEI_FILE_DROP_DIR"

# ── 4. Airflow DB init ────────────────────────────────────────────────────────
hdr "Airflow database"
if [ ! -f "${AIRFLOW_HOME}/airflow.db" ]; then
    echo "  Initialising Airflow DB (first run)..."
    airflow db migrate 2>&1 | tail -3
    airflow users create \
        --username admin --password admin \
        --firstname BBH --lastname Demo \
        --role Admin --email admin@bbh.demo 2>/dev/null || true
    ok "Airflow DB initialised — admin / admin"
else
    ok "Airflow DB already exists"
fi

# ── 5. Deploy DAGs ────────────────────────────────────────────────────────────
hdr "DAG deployment → $DAGS_DIR"
mkdir -p "$DAGS_DIR/sei_accounting_demo/sei_client"

cp dags/sei_accounting_transform.py         "$DAGS_DIR/"
cp dags/sei_file_ingestion_with_backfill.py "$DAGS_DIR/"
cp sei_client/client.py                     "$DAGS_DIR/sei_accounting_demo/sei_client/"

touch "$DAGS_DIR/sei_accounting_demo/__init__.py"
touch "$DAGS_DIR/sei_accounting_demo/sei_client/__init__.py"

ok "sei_accounting_transform.py deployed"
ok "sei_file_ingestion_with_backfill.py deployed"
ok "sei_client package deployed to $DAGS_DIR/sei_accounting_demo/"

# ── 6. dbt profile ────────────────────────────────────────────────────────────
hdr "dbt profile"
DBT_DIR=${DBT_PROJECT_DIR:-${REPO_ROOT}/dbt_project}
if [ ! -f "$DBT_DIR/profiles.yml" ]; then
    cp "$DBT_DIR/profiles.yml.example" "$DBT_DIR/profiles.yml"
    warn "profiles.yml copied from example — using duckdb dev target"
    warn "Edit dbt_project/profiles.yml to switch to oracle or snowflake target"
else
    ok "profiles.yml already exists"
fi

# ── 7. Start mock SEI API ─────────────────────────────────────────────────────
hdr "Mock SEI API"
pkill -f "mock_sei_api/app.py" 2>/dev/null || true
sleep 1

MOCK_PORT=${MOCK_SEI_API_PORT:-5001}
$PYTHON mock_sei_api/app.py > /tmp/sei_api.log 2>&1 &
API_PID=$!
sleep 2

if curl -sf "http://localhost:${MOCK_PORT}/health" > /dev/null 2>&1; then
    ok "Mock SEI API running on :${MOCK_PORT} (PID $API_PID)"
else
    err "Mock SEI API failed to start — check /tmp/sei_api.log"
fi

# ── 8. Smoke test ─────────────────────────────────────────────────────────────
hdr "Smoke tests"
HEALTH=$(curl -sf "http://localhost:${MOCK_PORT}/health")
ok "GET /health → $(echo $HEALTH | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d[\"status\"])')"

ACCTS=$(curl -sf -H "X-API-Key: ${SEI_API_KEY:-demo-key-bbh-001}" "http://localhost:${MOCK_PORT}/v1/accounts")
COUNT=$(echo $ACCTS | python3 -c 'import sys,json; print(json.load(sys.stdin)["total"])')
ok "GET /v1/accounts → $COUNT accounts returned"

# ── 9. Summary ────────────────────────────────────────────────────────────────
echo -e "\n${BOLD}${GREEN}"
echo "╔══════════════════════════════════════════════════════╗"
echo "║   Setup complete!                                    ║"
echo "╠══════════════════════════════════════════════════════╣"
printf "║  Mock SEI API  → http://localhost:%-4s              ║\n" "${MOCK_PORT}"
echo "║  Airflow UI    → http://localhost:8080               ║"
echo "║                  (start: airflow webserver &)        ║"
echo "║                  (login: admin / admin)              ║"
echo "╠══════════════════════════════════════════════════════╣"
echo "║  Quick start:                                        ║"
echo "║    make demo            # API error scenarios        ║"
echo "║    make demo-file       # file arrival/correction    ║"
echo "║    make demo-errors     # all curl commands          ║"
echo "║    make trigger-dag1    # trigger Airflow DAG 1      ║"
echo "║    make trigger-dag2    # trigger Airflow DAG 2      ║"
echo "╚══════════════════════════════════════════════════════╝"
echo -e "${NC}"
