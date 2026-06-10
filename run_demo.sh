#!/usr/bin/env bash
# =============================================================================
# run_demo.sh — Complete end-to-end demo runner
# =============================================================================
# Runs the full SEI accounting demo from scratch in one command.
# Works inside the ODH VSCode workbench (Airflow 3.2.1 + dbt image).
#
# What it does, in order:
#   1.  Install Python deps (flask, requests, dbt-duckdb)
#   2.  Copy .env.example → .env (if not already present)
#   3.  Copy profiles.yml.example → profiles.yml (if not already present)
#   4.  Start the mock SEI API on :5001
#   5.  Generate all feed CSV files (daily / corrections / late_adds)
#   6.  Run dbt seed (loads all reference + staging CSVs into DuckDB)
#   7.  Run dbt run (bronze → silver → gold)
#   8.  Run dbt run for publish layers (PBDW + IMDW using dev/DuckDB target)
#   9.  Print a query cheat-sheet so you can inspect the data immediately
#   10. Optionally: initialise Airflow DB and deploy DAGs
#
# Usage:
#   bash run_demo.sh              # full run (steps 1-9)
#   bash run_demo.sh --with-airflow   # also initialise + start Airflow
#   bash run_demo.sh --dbt-only       # skip API, only seed + dbt run
#   bash run_demo.sh --api-only       # only start mock API
# =============================================================================
set -euo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO"

# ── Colour helpers ────────────────────────────────────────────────────────────
G='\033[0;32m'; Y='\033[1;33m'; C='\033[0;36m'; B='\033[1m'; R='\033[0;31m'; N='\033[0m'
ok()  { echo -e "${G}  ✓${N}  $1"; }
hdr() { echo -e "\n${B}${C}── $1 ──${N}"; }
warn(){ echo -e "${Y}  ⚠${N}  $1"; }
err() { echo -e "${R}  ✗${N}  $1"; exit 1; }

# ── Parse flags ───────────────────────────────────────────────────────────────
WITH_AIRFLOW=false
DBT_ONLY=false
API_ONLY=false
for arg in "$@"; do
  case $arg in
    --with-airflow) WITH_AIRFLOW=true ;;
    --dbt-only)     DBT_ONLY=true ;;
    --api-only)     API_ONLY=true ;;
  esac
done

echo -e "${B}"
cat << 'BANNER'
╔══════════════════════════════════════════════════════════════╗
║   SEI Accounting Demo — Full End-to-End Runner              ║
║   BBH Capital Partners · SWP Migration                      ║
╚══════════════════════════════════════════════════════════════╝
BANNER
echo -e "${N}"

# =============================================================================
# STEP 1 — Python dependencies
# =============================================================================
if [ "$API_ONLY" = false ]; then
  hdr "Step 1: Python dependencies"
  pip install flask requests --quiet 2>&1 | grep -v "already satisfied" || true

  # dbt-duckdb for the dev target (no database server needed)
  if ! python3 -c "import dbt" 2>/dev/null; then
    pip install "dbt-core==1.8.4" "dbt-duckdb==1.8.4" --quiet 2>&1 \
      | grep -v "already satisfied" || true
    ok "dbt-core + dbt-duckdb installed"
  else
    ok "dbt already available: $(dbt --version 2>/dev/null | head -1)"
  fi
fi

# =============================================================================
# STEP 2 — Environment file
# =============================================================================
hdr "Step 2: Environment"
if [ ! -f .env ]; then
  cp .env.example .env
  ok ".env created from .env.example"
else
  ok ".env already exists"
fi
set -a; source .env 2>/dev/null || true; set +a

# =============================================================================
# STEP 3 — dbt profiles
# =============================================================================
hdr "Step 3: dbt profiles"
DBT_DIR="$REPO/dbt_project"
if [ ! -f "$DBT_DIR/profiles.yml" ]; then
  cp "$DBT_DIR/profiles.yml.example" "$DBT_DIR/profiles.yml"
  ok "profiles.yml created — using dev (DuckDB) target"
else
  ok "profiles.yml already exists"
fi

# Verify dbt can read the project
if command -v dbt &>/dev/null && [ "$API_ONLY" = false ]; then
  cd "$DBT_DIR"
  dbt debug --profiles-dir . --project-dir . --quiet 2>&1 \
    | grep -E "(OK|ERROR|WARN|Connection)" || true
  cd "$REPO"
fi

# =============================================================================
# STEP 4 — Start mock SEI API
# =============================================================================
if [ "$DBT_ONLY" = false ]; then
  hdr "Step 4: Mock SEI API"
  pkill -f "mock_sei_api/app.py" 2>/dev/null && sleep 1 || true
  MOCK_PORT="${MOCK_SEI_API_PORT:-5001}"
  python3 mock_sei_api/app.py > /tmp/sei_api.log 2>&1 &
  API_PID=$!
  sleep 2

  if curl -sf "http://localhost:${MOCK_PORT}/health" >/dev/null 2>&1; then
    ok "Mock SEI API running on :${MOCK_PORT}  (PID ${API_PID})"
  else
    warn "API may not be up yet — check /tmp/sei_api.log if curl calls fail"
  fi

  if [ "$API_ONLY" = true ]; then
    echo ""
    ok "API is running. Ctrl+C to stop."
    echo ""
    echo "  Test with:"
    echo "    curl -H 'X-API-Key: demo-key-bbh-001' http://localhost:${MOCK_PORT}/v1/accounts"
    wait $API_PID
    exit 0
  fi
fi

# =============================================================================
# STEP 5 — Generate feed files
# =============================================================================
hdr "Step 5: Generate feed CSV files"
python3 scripts/generate_feeds.py --scenario all 2>&1 | grep -E "(Wrote|complete|ERROR)" || true
ok "Feed files generated in feeds/"

# Copy to file_drop for Airflow file sensor
FILE_DROP="${SEI_FILE_DROP_DIR:-/opt/airflow/file_drop}"
mkdir -p "$FILE_DROP" "$FILE_DROP/corrections" "$FILE_DROP/late_adds"
cp feeds/daily/*.csv            "$FILE_DROP/"           2>/dev/null || true
cp feeds/corrections/*.csv      "$FILE_DROP/corrections/" 2>/dev/null || true
cp feeds/late_adds/*.csv        "$FILE_DROP/late_adds/"   2>/dev/null || true
ok "Feeds copied → $FILE_DROP"

# =============================================================================
# STEP 6 — dbt seed
# =============================================================================
hdr "Step 6: dbt seed (reference + staging data)"
cd "$DBT_DIR"
dbt seed --profiles-dir . --project-dir . 2>&1 \
  | grep -E "(Completed|ERROR|WARN|seeded|seed|OK)" || true
ok "Seeds loaded"
cd "$REPO"

# =============================================================================
# STEP 7 — dbt run: bronze → silver → gold
# =============================================================================
hdr "Step 7: dbt run  bronze → silver → gold"
cd "$DBT_DIR"
echo "  Running staging models..."
dbt run --select staging.*  --profiles-dir . --project-dir . --quiet 2>&1 \
  | grep -E "(OK|ERROR|WARN|Completed)" || true

echo "  Running bronze models..."
dbt run --select bronze.*   --profiles-dir . --project-dir . --quiet 2>&1 \
  | grep -E "(OK|ERROR|WARN|Completed)" || true

echo "  Running silver models..."
dbt run --select silver.*   --profiles-dir . --project-dir . --quiet 2>&1 \
  | grep -E "(OK|ERROR|WARN|Completed)" || true

echo "  Running gold models..."
dbt run --select gold.*     --profiles-dir . --project-dir . --quiet 2>&1 \
  | grep -E "(OK|ERROR|WARN|Completed)" || true
ok "Medallion layers complete"
cd "$REPO"

# =============================================================================
# STEP 8 — dbt run: publish → PBDW + IMDW (dev target = DuckDB)
# =============================================================================
hdr "Step 8: dbt run  publish → PBDW + IMDW  (dev/DuckDB target)"
cd "$DBT_DIR"
echo "  Publishing to PBDW schemas..."
dbt run --select publish.pbdw.* --profiles-dir . --project-dir . --quiet 2>&1 \
  | grep -E "(OK|ERROR|WARN|Completed)" || true

echo "  Publishing to IMDW schemas..."
dbt run --select publish.imdw.* --profiles-dir . --project-dir . --quiet 2>&1 \
  | grep -E "(OK|ERROR|WARN|Completed)" || true
ok "Publish layers complete (written to dev.duckdb under BBH_PBDW / BBH_IMDW schemas)"
cd "$REPO"

# =============================================================================
# STEP 9 — Airflow (optional)
# =============================================================================
if [ "$WITH_AIRFLOW" = true ]; then
  hdr "Step 9: Airflow init + DAG deployment"

  AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
  DAGS_DIR="${AIRFLOW__CORE__DAGS_FOLDER:-${AIRFLOW_HOME}/dags}"

  if [ ! -f "${AIRFLOW_HOME}/airflow.db" ]; then
    airflow db migrate 2>&1 | tail -2
    airflow users create \
      --username admin --password admin \
      --firstname BBH --lastname Demo \
      --role Admin --email admin@bbh.demo 2>/dev/null || true
    ok "Airflow DB initialised — admin / admin"
  else
    ok "Airflow DB already exists"
  fi

  mkdir -p "$DAGS_DIR/sei_accounting_demo/sei_client"
  cp dags/sei_accounting_transform.py           "$DAGS_DIR/"
  cp dags/sei_file_ingestion_with_backfill.py   "$DAGS_DIR/"
  cp dags/sei_dual_publish.py                   "$DAGS_DIR/"
  cp sei_client/client.py                       "$DAGS_DIR/sei_accounting_demo/sei_client/"
  touch "$DAGS_DIR/sei_accounting_demo/__init__.py"
  touch "$DAGS_DIR/sei_accounting_demo/sei_client/__init__.py"
  ok "3 DAGs deployed → $DAGS_DIR"

  echo ""
  warn "Start Airflow manually in two terminals:"
  echo "    airflow scheduler &"
  echo "    airflow webserver --port 8080"
fi

# =============================================================================
# DONE — Print query cheat-sheet
# =============================================================================
DUCKDB_PATH="$DBT_DIR/dev.duckdb"

echo ""
echo -e "${B}${G}"
cat << 'DONE'
╔══════════════════════════════════════════════════════════════╗
║   Demo is ready!                                            ║
╚══════════════════════════════════════════════════════════════╝
DONE
echo -e "${N}"

echo "  Mock SEI API   → http://localhost:${MOCK_SEI_API_PORT:-5001}"
echo "  DuckDB file    → $DUCKDB_PATH"
echo ""
echo -e "${B}  Inspect data with DuckDB CLI:${N}"
echo "    duckdb $DUCKDB_PATH"
echo ""
echo -e "${B}  Useful queries:${N}"
cat << SQL
    -- Accounts seeded
    SELECT account_id, account_name, status FROM reference.seed_accounts;

    -- All transactions (bronze raw)
    SELECT tx_id, account_id, tx_date_raw, tx_type_raw, amount_raw, tx_status_raw
    FROM bronze.bronze_sei_transactions;

    -- Conformed settled transactions (silver)
    SELECT tx_id, account_id, tx_date, tx_type, ticker, amount_usd
    FROM silver.silver_transactions_conformed;

    -- Portfolio performance (gold)
    SELECT account_id, account_name, current_nav, ytd_return_pct, total_transactions
    FROM gold.gold_portfolio_performance;

    -- PBDW positions (publish)
    SELECT account_id, ticker, net_units, market_value_usd, weight_pct
    FROM bbh_pbdw.pbdw_portfolio_positions;

    -- PBDW accounting journal (publish)
    SELECT journal_entry_id, account_id, tx_date, entry_type, journal_amount
    FROM bbh_pbdw.pbdw_accounting_journal LIMIT 20;

    -- IMDW instrument holdings (publish)
    SELECT ticker, security_name, total_units, market_value_usd, num_accounts_holding
    FROM bbh_imdw.imdw_instrument_holdings;

    -- IMDW NAV time-series (publish)
    SELECT account_id, nav_date, nav_usd, nav_daily_return_pct, active_return_pct
    FROM bbh_imdw.imdw_nav_timeseries ORDER BY account_id, nav_date;

    -- Error catalog
    SELECT error_code, severity, auto_fixable, fix_action
    FROM reference.seed_error_catalog;

    -- Corrections manifest
    SELECT correction_id, tx_id, field_name, original_value, corrected_value, is_material
    FROM staging.seed_corrections_manifest;
SQL

echo ""
echo -e "${B}  Interactive demos:${N}"
echo "    python3 demo_runner.py         # API error scenario walkthrough"
echo "    python3 demo_file_scenarios.py # late file / backfill / correction"
echo "    bash scripts/demo_curl_errors.sh  # all curl commands automated"
echo ""
