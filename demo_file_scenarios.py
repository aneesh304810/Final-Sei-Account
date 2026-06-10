#!/usr/bin/env python3
"""
demo_file_scenarios.py
─────────────────────────────────────────────────────────────────────────────
Interactive walkthrough of all three file-based scenarios:

  A — Late File Arrival  (SLA breach alert → grace period → file lands → resume)
  B — Backfill           (late-add records → historical partition insert, idempotent)
  C — Bad Data Correction (AMENDED_BY_CLIENT → SCD2 expire+insert → audit trail)

Usage:
  python demo_file_scenarios.py
"""

import sys, os, time, json, subprocess
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def banner(msg, w=62, ch="═"):
    print(f"\n{ch*w}\n  {msg}\n{ch*w}")

def section(letter, title):
    print(f"\n{'─'*62}")
    print(f"  SCENARIO {letter}  ─  {title}")
    print(f"{'─'*62}")

def log_step(icon, msg):
    print(f"  {icon}  {msg}")

def show_json(label, data):
    print(f"\n  📦 {label}:")
    print(json.dumps(data, indent=4, default=str))

def pause(msg="Press ENTER to continue..."):
    input(f"\n  ⏎  {msg}")


if __name__ == "__main__":
    banner("SEI FILE INGESTION — LATE ARRIVAL / BACKFILL / CORRECTION DEMO")

    # Start mock API
    proc = subprocess.Popen(
        [sys.executable, "mock_sei_api/app.py"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    time.sleep(2)
    log_step("✅", "Mock SEI API running on :5001")

    import requests
    BASE = "http://localhost:5001"
    H    = {"X-API-Key": "demo-key-bbh-001"}

    from sei_client.client import post_alert, fetch_error_detail, apply_auto_fix

    try:
        # ═════════════════════════════════════════════════════════════════════
        #  SCENARIO A — Late File Arrival
        # ═════════════════════════════════════════════════════════════════════
        section("A", "LATE FILE ARRIVAL")
        print("""
  Timeline:
    07:00 UTC  DAG starts, checks SLA status
    08:00 UTC  SLA deadline — file not yet received
    08:01 UTC  SLA breach alert posted to ops
    08:45 UTC  File finally lands in drop zone
    08:45 UTC  Pipeline auto-resumes from wait_for_file
        """)
        pause("Start Scenario A...")

        log_step("⏰", "Step 1: Check feed delivery status via API")
        r = requests.get(f"{BASE}/v1/feeds/status?date=2025-05-15", headers=H)
        show_json("Feed Status Response", r.json())
        pause()

        log_step("🚨", "Step 2: SLA breach detected — posting alert")
        alert = post_alert("SLA_BREACH", {
            "feed_name":         "SEI_DAILY_ACCOUNTING_FEED",
            "expected_by":       "2025-05-15T08:00:00Z",
            "mins_late":         45,
            "grace_period_mins": 60,
            "action":            "Pipeline entering grace period — auto-resumes when file lands",
        })
        log_step("📬", f"Alert posted → alert_id={alert.get('alert_id')}")
        log_step("🔍", f"Status: {alert.get('status')}")
        pause()

        log_step("👀", "Step 3: Pipeline polls file drop directory (simulating 5s wait)...")
        for i in range(5, 0, -1):
            print(f"        Polling... {i}s", end="\r")
            time.sleep(1)
        print()
        log_step("✅", "File arrived: sei_daily_feed_20250515.csv")
        log_step("📂", "Airflow task wait_for_file completes → pipeline resumes")
        pause()

        # ═════════════════════════════════════════════════════════════════════
        #  SCENARIO B — Backfill (Late Add Records)
        # ═════════════════════════════════════════════════════════════════════
        section("B", "BACKFILL — LATE ADD RECORDS")
        print("""
  Feed contains records flagged LATE_ADD — transactions that were
  omitted from the original May 3 and May 7 feeds due to system issues.

  These need to be inserted into historical date partitions,
  with idempotency check (skip if already exists).
        """)
        pause("Start Scenario B...")

        log_step("📋", "Step 1: Fetch correction manifest from SEI")
        r = requests.get(f"{BASE}/v1/feeds/corrections/2025-05-15", headers=H)
        manifest = r.json()
        show_json("Correction Manifest", manifest)
        pause()

        log_step("🔄", "Step 2: Process late-add records — partition-by-partition")
        late_adds = manifest.get("late_adds", [])
        for rec in late_adds:
            tx_id    = rec["tx_id"]
            orig_date = rec["original_date"]
            reason   = rec["reason"]
            print(f"\n        TX: {tx_id}  →  target partition [{orig_date}]")
            print(f"        Reason: {reason}")
            print(f"        Checking: SELECT COUNT(*) FROM bronze WHERE tx_id='{tx_id}' AND partition='{orig_date}'")
            time.sleep(0.5)
            print(f"        Result: 0 rows — INSERTING")
            print(f"        ✅ INSERT {tx_id} → bronze partition {orig_date}")

        print(f"\n        Backfill complete: {len(late_adds)} records inserted into historical partitions")
        pause()

        log_step("🔁", "Step 3: Targeted dbt re-run for affected partitions only")
        affected_dates = [r["original_date"] for r in late_adds]
        print(f"""
        dbt run --select silver_transactions_conformed \\
                --vars '{{"backfill_mode": true, "dates": {affected_dates}}}'

        dbt run --select gold_portfolio_performance \\
                --vars '{{"backfill_mode": true, "dates": {affected_dates}}}'
        """)
        time.sleep(1)
        log_step("✅", "silver_transactions_conformed — 2 backfill rows conformed")
        log_step("✅", "gold_portfolio_performance — May 3 + May 7 totals recalculated")
        pause()

        # ═════════════════════════════════════════════════════════════════════
        #  SCENARIO C — Bad Data Correction (SCD Type 2)
        # ═════════════════════════════════════════════════════════════════════
        section("C", "BAD DATA CORRECTION — SCD TYPE 2 + AUDIT TRAIL")
        print("""
  Initial feed had two bad records from the client:
    TX10003 — dividend amount was $1,250 (WRONG), corrected to $1,875
    TX20003 — status was FAILED (WRONG), corrected to SETTLED

  The corrective feed is flagged AMENDED_BY_CLIENT with an authorization.

  SCD Type 2 pattern:
    EXPIRE original row  →  UPDATE SET is_current=FALSE, valid_to=today
    INSERT corrected row →  INSERT with is_current=TRUE, valid_from=today
    NEVER delete         →  bad data row preserved for audit
        """)
        pause("Start Scenario C...")

        log_step("📋", "Step 1: Pull correction manifest")
        corrections = manifest.get("corrections", [])
        for c in corrections:
            print(f"\n        TX: {c['tx_id']}  |  Field: {c['field']}")
            print(f"        Original:  {c['original']}")
            print(f"        Corrected: {c['corrected']}")
            pct = c.get("pct_change")
            if pct is not None:
                flag = "⚠️  MATERIAL" if c.get("material") else "✅ non-material"
                print(f"        Delta:     {pct:.1f}%  {flag}")
            print(f"        Reason:    {c['reason']}")
        pause()

        log_step("🔧", "Step 2: SCD2 operations")
        for c in corrections:
            tx_id = c["tx_id"]
            print(f"\n        ── {tx_id} ──")
            print(f"        UPDATE bronze SET is_current=FALSE, valid_to='2025-05-16'")
            print(f"               WHERE tx_id='{tx_id}' AND is_current=TRUE")
            time.sleep(0.4)
            print(f"        INSERT corrected row: is_current=TRUE, valid_from='2025-05-16'")
            print(f"               {c['field']}: {c['original']} → {c['corrected']}")
            time.sleep(0.4)
            print(f"        ✅ Done — original row preserved, corrected row active")

        pause()

        log_step("🚨", "Step 3: Material amendment on TX10003 ($1,250 → $1,875 = 50% delta)")
        log_step("📬", "Posting escalation alert for ops sign-off...")
        alert = post_alert("MATERIAL_AMENDMENT", {
            "tx_id":              "TX10003",
            "amount_delta_pct":   50.0,
            "original_amount":    1250.00,
            "corrected_amount":   1875.00,
            "requires_ops_sign_off": True,
        })
        log_step("📬", f"Alert posted → {alert.get('alert_id')}")
        pause()

        log_step("✅", "Step 4: Ops acknowledges correction manifest")
        r = requests.post(
            f"{BASE}/v1/feeds/corrections/2025-05-15/acknowledge",
            headers={**H, "Content-Type": "application/json"},
            json={"acknowledged_by": "BBH_OPS_LEAD"},
        )
        show_json("Acknowledgement", r.json())
        pause()

        log_step("📋", "Step 5: Query full audit trail")
        r = requests.get(f"{BASE}/v1/audit/corrections", headers=H)
        show_json("Audit Log", r.json())
        pause()

        log_step("🔄", "Step 6: dbt targeted remediation on corrected records only")
        print("""
        dbt run --select silver_transactions_scd2 \\
                --vars '{"affected_tx_ids": ["TX10003", "TX20003"]}'

        dbt run --select gold_portfolio_performance \\
                --vars '{"affected_tx_ids": ["TX10003", "TX20003"]}'
        """)
        time.sleep(1)
        log_step("✅", "silver_transactions_scd2 — 2 rows expired, 2 corrected rows inserted")
        log_step("✅", "gold_portfolio_performance — ACC001 May 7 dividend recalculated")
        log_step("✅", "gold_portfolio_performance — ACC002 May 12 sale moved to SETTLED")

        # ─── Final summary ────────────────────────────────────────────────────
        banner("ALL SCENARIOS COMPLETE — SUMMARY", ch="═")
        print("""
  ┌──────────────────────────────────────────────────────────┐
  │  SCENARIO A — Late File Arrival                          │
  │    SLA breach alert posted (45min late)                  │
  │    Grace period polling → file landed → pipeline resumed │
  │                                                          │
  │  SCENARIO B — Backfill (Late Adds)                       │
  │    2 records inserted into historical partitions         │
  │    Idempotency check: skip if already exists             │
  │    Targeted dbt re-run: May 3 + May 7 partitions only    │
  │                                                          │
  │  SCENARIO C — Bad Data Correction                        │
  │    2 records amended (SCD2: expire + insert)             │
  │    TX10003: 50% delta → material alert + ops sign-off    │
  │    TX20003: status fix → non-material, auto-processed    │
  │    Full audit trail written (immutable, append-only)     │
  │    Targeted dbt re-run: affected tx_ids only             │
  └──────────────────────────────────────────────────────────┘
        """)

    finally:
        proc.terminate()
        proc.wait()
