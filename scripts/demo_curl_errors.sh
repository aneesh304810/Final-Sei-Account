#!/usr/bin/env bash
# scripts/demo_curl_errors.sh
# Run every error scenario curl command with annotated output
# Usage: bash scripts/demo_curl_errors.sh
# Assumes mock SEI API is running on :5001

BASE="http://localhost:5001"
KEY="demo-key-bbh-001"
H="X-API-Key: $KEY"
CT="Content-Type: application/json"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; CYAN='\033[0;36m'; NC='\033[0m'

section() { echo -e "\n${CYAN}══ $1 ══${NC}"; }
run()     { echo -e "${YELLOW}$ $1${NC}"; eval "$1"; echo; }

section "HEALTH CHECK"
run "curl -sf $BASE/health | python3 -m json.tool"

section "ACCOUNT LIST"
run "curl -sf -H '$H' $BASE/v1/accounts | python3 -m json.tool"

section "SUSPENDED ACCOUNT (ACC003 → warnings[])"
run "curl -sf -H '$H' $BASE/v1/accounts/ACC003 | python3 -m json.tool"

section "TRANSIENT 429 — Run 3x to trigger rate limit on ACC001"
for i in 1 2 3; do
  echo -e "${YELLOW}Call #$i:${NC}"
  curl -s -H "$H" $BASE/v1/accounts/ACC001/transactions | python3 -m json.tool
  echo
done

section "ACC002 TRANSACTIONS — PRICE_STALE error on TX20003"
run "curl -sf -H '$H' $BASE/v1/accounts/ACC002/transactions | python3 -m json.tool"

section "NAV 422 — ACC003 suspended, no NAV available"
run "curl -s -H '$H' $BASE/v1/accounts/ACC003/nav | python3 -m json.tool"

section "ERROR CATALOG LOOKUP"
for code in PRICE_STALE ACCOUNT_SUSPENDED RATE_LIMIT MATERIAL_AMENDMENT SLA_BREACH; do
  echo -e "${YELLOW}GET /v1/errors/$code${NC}"
  curl -sf -H "$H" $BASE/v1/errors/$code | python3 -c \
    "import sys,json; d=json.load(sys.stdin); print(f\"  severity={d.get('severity')} auto_fixable={d.get('auto_fixable')} category={d.get('category')}\")"
done

section "AUTO-FIX — PRICE_STALE (fixable → 200 + fix_applied=true)"
run "curl -sf -X POST -H '$H' $BASE/v1/errors/PRICE_STALE/fix | python3 -m json.tool"

section "AUTO-FIX — ACCOUNT_SUSPENDED (not fixable → 409 + escalation_required=true)"
run "curl -s -X POST -H '$H' $BASE/v1/errors/ACCOUNT_SUSPENDED/fix | python3 -m json.tool"

section "PRE-TRANSFORM VALIDATION GATE"
run "curl -sf -X POST -H '$H' -H '$CT' \
  -d '{\"account_ids\":[\"ACC001\",\"ACC002\",\"ACC003\"]}' \
  $BASE/v1/pipeline/validate | python3 -m json.tool"

section "FEED STATUS (Scenario A — late file check)"
run "curl -sf -H '$H' '$BASE/v1/feeds/status?date=2025-05-15' | python3 -m json.tool"

section "CORRECTION MANIFEST (Scenario C — bad data)"
run "curl -sf -H '$H' $BASE/v1/feeds/corrections/2025-05-15 | python3 -m json.tool"

section "AUDIT TRAIL"
run "curl -sf -H '$H' $BASE/v1/audit/corrections | python3 -m json.tool"

section "POST ALERT (manual escalation demo)"
run "curl -sf -X POST -H '$H' -H '$CT' \
  -d '{\"error_code\":\"MATERIAL_AMENDMENT\",\"context\":{\"tx_id\":\"TX10003\",\"delta_pct\":50},\"severity\":\"HIGH\",\"pipeline\":\"SEI_DEMO\"}' \
  $BASE/v1/alerts | python3 -m json.tool"

echo -e "\n${GREEN}All error scenario curl commands complete.${NC}"
