#!/usr/bin/env bash
# scripts/load_seeds.sh
# ─────────────────────────────────────────────────────────────────────────────
# Load all seeds and feeds into the demo environment.
# Run this once before the demo to pre-populate all data.
#
# Usage:
#   bash scripts/load_seeds.sh              # full load
#   bash scripts/load_seeds.sh --seeds-only # dbt seed only, skip file copy
#   bash scripts/load_seeds.sh --feeds-only # copy feeds only, skip dbt seed
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'
ok()  { echo -e "${GREEN}[OK]${NC}   $1"; }
hdr() { echo -e "\n${BOLD}${CYAN}── $1 ──${NC}"; }
info(){ echo -e "  $1"; }

SEEDS_ONLY=false
FEEDS_ONLY=false
for arg in "$@"; do
  [ "$arg" = "--seeds-only" ] && SEEDS_ONLY=true
  [ "$arg" = "--feeds-only" ] && FEEDS_ONLY=true
done

DBT_DIR="${DBT_PROJECT_DIR:-${REPO_ROOT}/dbt_project}"
FILE_DROP="${SEI_FILE_DROP_DIR:-/opt/airflow/file_drop}"

echo -e "${BOLD}"
echo "╔══════════════════════════════════════════════════════╗"
echo "║   SEI Demo — Seed & Feed Loader                     ║"
echo "╚══════════════════════════════════════════════════════╝"
echo -e "${NC}"

# ── 1. Generate feed files ────────────────────────────────────────────────────
if [ "$SEEDS_ONLY" = false ]; then
  hdr "Step 1: Generate feed CSV files"
  python3 scripts/generate_feeds.py --scenario all
  ok "Feed files generated in feeds/"
fi

# ── 2. Copy feeds to Airflow file drop ───────────────────────────────────────
if [ "$SEEDS_ONLY" = false ]; then
  hdr "Step 2: Copy feeds → Airflow file drop (${FILE_DROP})"
  mkdir -p "$FILE_DROP"

  # Copy daily feeds
  if ls feeds/daily/*.csv 1>/dev/null 2>&1; then
    cp feeds/daily/*.csv "$FILE_DROP/"
    COUNT=$(ls feeds/daily/*.csv | wc -l)
    ok "Copied $COUNT daily feed files → $FILE_DROP"
  fi

  # Copy corrections
  if ls feeds/corrections/*.csv 1>/dev/null 2>&1; then
    mkdir -p "$FILE_DROP/corrections"
    cp feeds/corrections/*.csv "$FILE_DROP/corrections/"
    ok "Copied correction feeds → $FILE_DROP/corrections/"
  fi

  # Copy late adds
  if ls feeds/late_adds/*.csv 1>/dev/null 2>&1; then
    mkdir -p "$FILE_DROP/late_adds"
    cp feeds/late_adds/*.csv "$FILE_DROP/late_adds/"
    ok "Copied late-add feeds → $FILE_DROP/late_adds/"
  fi

  echo ""
  info "File drop contents:"
  ls -lh "$FILE_DROP/" | head -20
fi

# ── 3. Run dbt seed ───────────────────────────────────────────────────────────
if [ "$FEEDS_ONLY" = false ]; then
  hdr "Step 3: dbt seed — load reference and staging data"

  if ! command -v dbt &>/dev/null; then
    echo -e "${YELLOW}[WARN]${NC} dbt not found in PATH — skipping dbt seed"
    echo "  Run manually: cd dbt_project && dbt seed --profiles-dir ."
  else
    cd "$DBT_DIR"

    # Ensure profiles.yml exists
    if [ ! -f profiles.yml ]; then
      cp profiles.yml.example profiles.yml
      echo -e "${YELLOW}[WARN]${NC} profiles.yml copied from example — using dev/duckdb target"
    fi

    echo "  Running: dbt seed --profiles-dir . --project-dir ."
    dbt seed --profiles-dir . --project-dir . 2>&1 | grep -E "(Completed|ERROR|WARN|seeded|seed)"

    ok "dbt seed complete"
    cd "$REPO_ROOT"
  fi
fi

# ── 4. Summary ────────────────────────────────────────────────────────────────
hdr "Summary"
echo ""
info "Seeds loaded (dbt_project/seeds/):"
info "  reference/seed_accounts.csv           → 5 accounts"
info "  reference/seed_security_master.csv    → 12 securities"
info "  reference/seed_transaction_type_map.csv → 13 type mappings"
info "  reference/seed_error_catalog.csv      → 15 error codes"
info "  reference/seed_nav_history.csv        → 20 NAV records"
info "  staging/seed_stg_transactions.csv     → 17 transactions"
info "  staging/seed_corrections_manifest.csv → 5 corrections"
info "  staging/seed_late_adds.csv            → 4 late-add records"
info "  staging/seed_audit_trail.csv          → 4 audit entries"
echo ""
info "Feeds copied (${FILE_DROP}/):"
info "  daily/       → daily feeds May 1–15 + late variant"
info "  corrections/ → sei_corrective_feed_20250516.csv"
info "  late_adds/   → sei_late_add_feed_20250516.csv"
echo ""
info "Next steps:"
info "  dbt run       → run all models against seeded data"
info "  make demo     → interactive API + error scenario demo"
info "  make demo-file → file arrival / backfill / correction demo"
echo ""
