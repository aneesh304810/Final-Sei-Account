#!/usr/bin/env bash
# scripts/setup_sei_folder.sh
# ─────────────────────────────────────────────────────────────────────────────
# Creates the SEI folder structure and populates incoming/ with sample feeds
# in one step — no intermediate feeds/ directory needed.
#
# Usage:
#   bash scripts/setup_sei_folder.sh
#   bash scripts/setup_sei_folder.sh --base /custom/path
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"

G='\033[0;32m'; C='\033[0;36m'; B='\033[1m'; N='\033[0m'
ok()  { echo -e "${G}  ✓${N}  $1"; }
hdr() { echo -e "\n${B}${C}── $1 ──${N}"; }

SEI_BASE="${SEI_FILE_BASE:-/opt/app_root/webfs/SEI}"
for arg in "$@"; do
  case $arg in --base) shift; SEI_BASE="$1" ;; esac
done

echo -e "${B}"
echo "╔══════════════════════════════════════════════════════╗"
echo "║   SEI File Drop Folder Setup                        ║"
echo "╚══════════════════════════════════════════════════════╝"
echo -e "${N}"
echo "  SEI base : $SEI_BASE"

# ── 1. Create folder structure ────────────────────────────────────────────────
hdr "Step 1: Folder structure"
mkdir -p "$SEI_BASE/incoming"
mkdir -p "$SEI_BASE/processing"
mkdir -p "$SEI_BASE/processed"
mkdir -p "$SEI_BASE/failed"
ok "Created:"
echo "    $SEI_BASE/incoming/    ← SEI drops files here"
echo "    $SEI_BASE/processing/  ← in-flight (moved by sensor atomically)"
echo "    $SEI_BASE/processed/   ← archived by date after success"
echo "    $SEI_BASE/failed/      ← moved here on pipeline failure"

# ── 2. Generate feeds directly into incoming/ ─────────────────────────────────
hdr "Step 2: Generate and place feed files into incoming/"
python3 scripts/generate_feeds.py \
  --scenario all \
  --incoming "$SEI_BASE/incoming"
ok "All feed files generated directly in $SEI_BASE/incoming/"

# ── 3. Update .env ────────────────────────────────────────────────────────────
hdr "Step 3: Environment"
if [ -f .env ]; then
  if grep -q "SEI_FILE_BASE" .env; then
    sed -i "s|SEI_FILE_BASE=.*|SEI_FILE_BASE=$SEI_BASE|" .env
  else
    echo "SEI_FILE_BASE=$SEI_BASE" >> .env
  fi
else
  cp .env.example .env
  echo "SEI_FILE_BASE=$SEI_BASE" >> .env
fi
ok "SEI_FILE_BASE=$SEI_BASE in .env"

# ── 4. Deploy DAG + sensors ───────────────────────────────────────────────────
hdr "Step 4: Deploy sei_file_watcher DAG"
DAGS="${AIRFLOW__CORE__DAGS_FOLDER:-${AIRFLOW_HOME:-/opt/airflow}/dags}"
mkdir -p "$DAGS/sensors" "$DAGS/sei_accounting_demo/sei_client"

cp dags/sei_file_watcher.py              "$DAGS/"
cp dags/sensors/sei_folder_sensor.py    "$DAGS/sensors/"
cp dags/sensors/sei_file_parser.py      "$DAGS/sensors/"
cp sei_client/client.py                 "$DAGS/sei_accounting_demo/sei_client/"
touch "$DAGS/sensors/__init__.py"
touch "$DAGS/sei_accounting_demo/__init__.py"
touch "$DAGS/sei_accounting_demo/sei_client/__init__.py"

ok "sei_file_watcher.py      → $DAGS/"
ok "sensors/                 → $DAGS/sensors/"
ok "sei_client/              → $DAGS/sei_accounting_demo/"

# ── Done ─────────────────────────────────────────────────────────────────────
echo ""
echo -e "${B}${G}"
cat << 'DONE'
╔══════════════════════════════════════════════════════════╗
║   Ready — Airflow will start processing immediately     ║
╚══════════════════════════════════════════════════════════╝
DONE
echo -e "${N}"
echo "  DAG            : sei_file_watcher"
echo "  Polls every    : 30 seconds"
echo "  Order          : oldest filename first (YYYYMMDD sort)"
echo "  After success  : processed/YYYY-MM-DD/"
echo "  After failure  : failed/"
echo ""
echo "  Watch live:"
echo "    make watch-folder"
echo ""
echo "  Drop a single file mid-demo:"
echo "    make drop-daily        # NORMAL + LATE_ADD + AMENDED"
echo "    make drop-correction   # AMENDED only"
echo "    make drop-late-add     # LATE_ADD only"
echo ""
echo "  Generate a custom date feed:"
echo "    python3 scripts/generate_feeds.py --date 2025-06-10 --incoming $SEI_BASE/incoming"
echo ""
