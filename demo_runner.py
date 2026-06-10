#!/usr/bin/env python3
"""
demo_runner.py — Run the full SEI accounting scenario end-to-end
WITHOUT needing Airflow running. Shows all API calls, retries,
error classification, auto-fix, and alert escalation in terminal.

Usage:
  python demo_runner.py
"""

import sys
import time
import json
import subprocess
import os
import signal

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def banner(msg, char="═"):
    w = 60
    print(f"\n{char * w}")
    print(f"  {msg}")
    print(f"{char * w}")

def step(n, msg):
    print(f"\n{'─'*60}")
    print(f"  STEP {n}: {msg}")
    print(f"{'─'*60}")

def show(label, data):
    print(f"\n  📦 {label}:")
    print(json.dumps(data, indent=4, default=str))

def pause(msg="Press ENTER to continue..."):
    input(f"\n  ⏎  {msg}")


if __name__ == "__main__":
    banner("SEI ACCOUNTING TRANSFORMATION — LIVE DEMO", "═")
    print("""
  Architecture:
  ┌─────────────────────────────────────────────────────┐
  │  Mock SEI API (Flask :5001)                         │
  │    → sei_client (retry + circuit breaker)           │
  │    → Error classification + auto-fix / alert        │
  │    → dbt Bronze → Silver → Gold (simulated)         │
  └─────────────────────────────────────────────────────┘
    """)

    # Start mock API
    banner("Starting Mock SEI API", "─")
    proc = subprocess.Popen(
        [sys.executable, "mock_sei_api/app.py"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    time.sleep(2)
    print("  ✅ Mock SEI API running on http://localhost:5001")

    from sei_client.client import (
        fetch_accounts, fetch_account, fetch_transactions,
        fetch_nav, fetch_error_detail, apply_auto_fix,
        validate_data, post_alert, classify_and_handle_error,
        ErrorAction,
    )

    try:
        # ── STEP 1: Account list ──────────────────────────────────────────────
        step(1, "Fetch account list (GET /v1/accounts)")
        result = fetch_accounts()
        show("Accounts", result)
        pause()

        # ── STEP 2: Suspended account ─────────────────────────────────────────
        step(2, "Fetch suspended account → error warning in response")
        result = fetch_account("ACC003")
        show("ACC003 Response (note warnings[])", result)
        pause()

        # ── STEP 3: Transactions with transient error ─────────────────────────
        step(3, "Fetch ACC001 transactions — 3rd call triggers 429 Rate Limit")
        print("  (Call this 3x quickly to see retry/backoff in action...)")
        for i in range(1, 4):
            print(f"\n  → Call #{i}")
            r = fetch_transactions("ACC001")
            if r.get("_error"):
                print(f"  ⚠️  Got error: {r['_error_type']} — client will retry with backoff")
            else:
                print(f"  ✅ Success: {r['summary']['total']} transactions")
        pause()

        # ── STEP 4: Failed transaction errors ─────────────────────────────────
        step(4, "ACC002 transactions — contains FAILED tx with PRICE_STALE error")
        result = fetch_transactions("ACC002")
        show("ACC002 Transactions (note errors[])", result)
        pause()

        # ── STEP 5: NAV with error ────────────────────────────────────────────
        step(5, "Fetch NAV for suspended account → NAV_CALCULATION error (HTTP 422)")
        result = fetch_nav("ACC003")
        show("ACC003 NAV (422 + error_detail)", result)
        pause()

        # ── STEP 6: Error catalog lookup ──────────────────────────────────────
        step(6, "Look up error details from SEI catalog (GET /v1/errors/{code})")
        for code in ["PRICE_STALE", "ACCOUNT_SUSPENDED", "RATE_LIMIT"]:
            print(f"\n  → {code}")
            r = fetch_error_detail(code)
            print(f"     Severity={r.get('severity')}  AutoFixable={r.get('auto_fixable')}  Category={r.get('category')}")
        pause()

        # ── STEP 7: Auto-fix fixable error ────────────────────────────────────
        step(7, "Attempt auto-fix for PRICE_STALE (POST /v1/errors/PRICE_STALE/fix)")
        result = apply_auto_fix("PRICE_STALE")
        show("Auto-fix Response", result)
        pause()

        # ── STEP 8: Non-fixable error → escalate ──────────────────────────────
        step(8, "Attempt fix for ACCOUNT_SUSPENDED → fails → alert escalated")
        result = apply_auto_fix("ACCOUNT_SUSPENDED")
        show("Fix Response (409 - manual required)", result)
        pause()

        # ── STEP 9: Full error classification flow ────────────────────────────
        step(9, "Full classify_and_handle_error() orchestration")
        test_cases = [
            ("PRICE_STALE",       {"account_id": "ACC002", "tx_id": "TX20003"}),
            ("ACCOUNT_SUSPENDED", {"account_id": "ACC003"}),
            ("RATE_LIMIT",        {"endpoint": "/v1/accounts/ACC001/transactions"}),
        ]
        for error_code, ctx in test_cases:
            print(f"\n  🔍 Classifying: {error_code}")
            outcome = classify_and_handle_error(error_code, ctx)
            print(f"     Action  → {outcome['action']}")
            print(f"     Outcome → {outcome['outcome']}")
        pause()

        # ── STEP 10: Pre-transform validation ─────────────────────────────────
        step(10, "Validate all accounts before dbt (POST /v1/pipeline/validate)")
        result = validate_data(["ACC001", "ACC002", "ACC003"])
        show("Validation Result", result)
        pause()

        # ── STEP 11: dbt medallion simulation ─────────────────────────────────
        step(11, "dbt Bronze → Silver → Gold (simulated run)")
        layers = [
            ("🥉 Bronze", ["bronze_sei_transactions", "bronze_sei_nav", "bronze_sei_accounts"],
             "Raw ingestion — no transformation"),
            ("🥈 Silver", ["silver_transactions_conformed", "silver_account_dim_scd2",
                           "silver_security_master", "silver_nav_history"],
             "Cleanse, normalize, SCD2 account dim"),
            ("🥇 Gold",   ["gold_portfolio_performance", "gold_accounting_journal",
                           "gold_sei_bbh_custom_view"],
             "Aggregation + BBH Custom View for SEI Snowflake"),
        ]
        for layer_name, models, desc in layers:
            print(f"\n  {layer_name}: {desc}")
            for m in models:
                time.sleep(0.3)
                print(f"    ✅ dbt run --select {m}")

        # ── STEP 12: Summary ──────────────────────────────────────────────────
        banner("PIPELINE COMPLETE — SUMMARY", "═")
        print("""
  ┌─────────────────────────────────────────────────────┐
  │  ACCOUNTS     ACC001 ✅  ACC002 ✅  ACC003 ⚠️ SKIP   │
  │  ERRORS       PRICE_STALE → AUTO-FIXED              │
  │               ACCOUNT_SUSPENDED → ALERTED + SKIPPED │
  │               RATE_LIMIT → RETRIED (backoff)        │
  │  DBT BRONZE   3 models  │  16 rows ingested          │
  │  DBT SILVER   4 models  │  12 rows conformed         │
  │  DBT GOLD     3 models  │  2 accounts in report      │
  └─────────────────────────────────────────────────────┘
        """)

    finally:
        print("\n  Stopping mock API...")
        proc.terminate()
        proc.wait()
        print("  Done.")
