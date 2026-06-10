#!/usr/bin/env python3
"""
scripts/generate_feeds.py
─────────────────────────────────────────────────────────────────────────────
Generates SEI demo feed CSV files and places them directly into the
incoming/ folder so the Airflow sensor can pick them up immediately.

Usage:
  # Generate all feeds → straight into incoming/ (default)
  python scripts/generate_feeds.py

  # Generate and copy to custom incoming folder
  python scripts/generate_feeds.py --incoming /opt/app_root/webfs/SEI/incoming

  # Specific scenarios only
  python scripts/generate_feeds.py --scenario A   # late file arrival
  python scripts/generate_feeds.py --scenario B   # backfill (late adds)
  python scripts/generate_feeds.py --scenario C   # bad data corrections
  python scripts/generate_feeds.py --scenario all # all of the above (default)

  # Custom date (for generating "today's" feed)
  python scripts/generate_feeds.py --date 2025-06-10

  # Keep a copy in feeds/ as well as writing to incoming/
  python scripts/generate_feeds.py --keep-local

How files get into the sensor:
  generate_feeds.py ──writes──► /opt/app_root/webfs/SEI/incoming/
                                           │
                                  SEIFolderSensor polls
                                           │
                              picks oldest by filename date
                                           │
                           moves to processing/ atomically
                                           │
                            Airflow tasks run in parallel
                                           │
                            moves to processed/YYYY-MM-DD/
"""

import argparse
import csv
import os
import random
import shutil
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional

REPO_ROOT   = Path(__file__).resolve().parent.parent
FEEDS_ROOT  = REPO_ROOT / "feeds"            # local archive (optional)

# Default incoming folder — matches SEI_FILE_BASE env var
_DEFAULT_INCOMING = Path(
    os.environ.get("SEI_FILE_BASE", "/opt/app_root/webfs/SEI")
) / "incoming"

# ── Reference data ────────────────────────────────────────────────────────────

ACCOUNTS = {
    "ACC001": {"status": "ACTIVE"},
    "ACC002": {"status": "ACTIVE"},
    "ACC003": {"status": "SUSPENDED"},
    "ACC004": {"status": "ACTIVE"},
    "ACC005": {"status": "ACTIVE"},
}

SECURITIES = {
    "AAPL":       {"typical_price": 182.0},
    "MSFT":       {"typical_price": 418.0},
    "GOOGL":      {"typical_price": 178.0},
    "JNJ":        {"typical_price": 155.0},
    "BRK.B":      {"typical_price": 400.0},
    "NVDA":       {"typical_price": 878.0},
    "VTI":        {"typical_price": 247.0},
    "SPY":        {"typical_price": 522.0},
    "AGG":        {"typical_price": 97.0},
    "IEF":        {"typical_price": 93.0},
    "CASH":       {"typical_price": 1.0},
    "T912810RW9": {"typical_price": 98.50},
}

ACCOUNT_TX_TEMPLATES = {
    "ACC001": [
        ("BUY",  "NVDA",  50,  "SETTLED"),
        ("SELL", "MSFT",  100, "SETTLED"),
        ("DIV",  "AAPL",  0,   "SETTLED"),
        ("FEE",  "CASH",  0,   "SETTLED"),
    ],
    "ACC002": [
        ("BUY",  "VTI",   200, "SETTLED"),
        ("SELL", "BRK.B", 50,  "SETTLED"),
        ("DIV",  "VTI",   0,   "SETTLED"),
    ],
    "ACC003": [
        ("BUY",  "SPY",   100, "BLOCKED"),
    ],
    "ACC004": [
        ("BUY",  "NVDA",  30,  "SETTLED"),
        ("SELL", "AAPL",  150, "SETTLED"),
        ("DIV",  "NVDA",  0,   "SETTLED"),
    ],
    "ACC005": [
        ("BUY",  "AGG",   100, "SETTLED"),
        ("INT",  "T912810RW9", 0, "SETTLED"),
    ],
}

FIELDNAMES_DAILY = [
    "tx_id", "account_id", "tx_date", "tx_type", "security",
    "units", "price", "amount_usd", "status", "error_code",
    "record_type", "amendment_reason", "authorized_by", "feed_version",
]

FIELDNAMES_LATE_ADD = [
    "tx_id", "account_id", "original_tx_date", "submitted_feed_date",
    "tx_type", "security", "units", "price", "amount_usd", "status",
    "record_type", "omission_reason", "authorized_by", "days_late",
    "target_partition",
]

FIELDNAMES_CORRECTION = [
    "tx_id", "account_id", "tx_date", "tx_type", "security",
    "units", "price", "amount_usd", "status", "error_code",
    "record_type", "amendment_reason", "authorized_by", "feed_version",
    "original_amount", "original_status", "delta_pct", "is_material",
]

# ── Helpers ───────────────────────────────────────────────────────────────────

def _price(ticker: str, jitter: float = 0.02) -> float:
    base = SECURITIES.get(ticker, {}).get("typical_price", 100.0)
    return round(base * (1 + random.uniform(-jitter, jitter)), 2)

def _amount(tx_type: str, ticker: str, units: int) -> float:
    if tx_type in ("DIV", "INT", "FEE", "ACRL"):
        return {
            "DIV":  lambda: round(random.uniform(400, 2000), 2),
            "INT":  lambda: round(random.uniform(1000, 5000), 2),
            "FEE":  lambda: round(-random.uniform(200, 600), 2),
            "ACRL": lambda: round(random.uniform(500, 2000), 2),
        }[tx_type]()
    return round(_price(ticker) * units, 2)

def _tx_id(account_num: str, seq: int) -> str:
    return f"TX{account_num}{seq:04d}"

def _write(
    incoming_dir: Path,
    filename: str,
    fieldnames: List[str],
    rows: List[Dict],
    local_dir: Optional[Path] = None,
) -> Path:
    """
    Write CSV directly to incoming_dir.
    Optionally also write a copy to local_dir (feeds/ archive).
    """
    incoming_dir.mkdir(parents=True, exist_ok=True)
    dest = incoming_dir / filename

    with open(dest, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"  → {dest}  ({len(rows)} records)")

    # Optional local archive copy
    if local_dir:
        local_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy(dest, local_dir / filename)

    return dest


# ─────────────────────────────────────────────────────────────────────────────
# Daily feeds (NORMAL records — one file per business day)
# ─────────────────────────────────────────────────────────────────────────────

def generate_daily_feed(
    feed_date: date,
    incoming_dir: Path,
    seq_start: int = 1,
    local_dir: Optional[Path] = None,
) -> Path:
    rows = []
    seq  = seq_start
    date_str = feed_date.strftime("%Y%m%d")

    for acct_id, templates in ACCOUNT_TX_TEMPLATES.items():
        status_override = ACCOUNTS[acct_id]["status"] == "SUSPENDED"
        for tx_type, ticker, units, default_status in templates:
            if status_override and random.random() < 0.7:
                continue
            status = "BLOCKED" if status_override else default_status
            rows.append({
                "tx_id":            _tx_id(acct_id.replace("ACC", ""), seq),
                "account_id":       acct_id,
                "tx_date":          feed_date.isoformat(),
                "tx_type":          tx_type,
                "security":         ticker,
                "units":            units,
                "price":            _price(ticker) if units > 0 else 0.0,
                "amount_usd":       _amount(tx_type, ticker, units),
                "status":           status,
                "error_code":       "ACCOUNT_SUSPENDED" if status == "BLOCKED" else "",
                "record_type":      "NORMAL",
                "amendment_reason": "",
                "authorized_by":    "",
                "feed_version":     "1.0",
            })
            seq += 1

    fname = f"sei_daily_feed_{date_str}.csv"
    return _write(incoming_dir, fname, FIELDNAMES_DAILY, rows, local_dir)


def generate_daily_feeds(
    start: date,
    end: date,
    incoming_dir: Path,
    local_dir: Optional[Path] = None,
) -> None:
    print(f"\n[DAILY] Generating feeds {start} → {end}")
    current = start
    seq     = 10000
    while current <= end:
        if current.weekday() < 5:
            generate_daily_feed(current, incoming_dir, seq, local_dir)
            seq += 100
        current += timedelta(days=1)


# ─────────────────────────────────────────────────────────────────────────────
# Mixed file — NORMAL + LATE_ADD + AMENDED in one file (main demo file)
# This is what SEI would realistically drop: everything for the day together.
# ─────────────────────────────────────────────────────────────────────────────

def generate_mixed_feed(
    feed_date: date,
    incoming_dir: Path,
    local_dir: Optional[Path] = None,
) -> Path:
    """
    Single file containing all three record types.
    The SEIFolderSensor will classify this as 'full_mixed' and
    activate all three handlers simultaneously.
    """
    date_str = feed_date.strftime("%Y%m%d")
    rows = [
        # ── NORMAL records ──────────────────────────────────────
        {"tx_id":"TX10010","account_id":"ACC001","tx_date":feed_date.isoformat(),
         "tx_type":"BUY","security":"NVDA","units":"100","price":"875.50",
         "amount_usd":"87550.00","status":"SETTLED","error_code":"",
         "record_type":"NORMAL","amendment_reason":"","authorized_by":"","feed_version":"1.0"},
        {"tx_id":"TX10011","account_id":"ACC001","tx_date":feed_date.isoformat(),
         "tx_type":"DIV","security":"AAPL","units":"0","price":"0",
         "amount_usd":"625.00","status":"SETTLED","error_code":"",
         "record_type":"NORMAL","amendment_reason":"","authorized_by":"","feed_version":"1.0"},
        {"tx_id":"TX20010","account_id":"ACC002","tx_date":feed_date.isoformat(),
         "tx_type":"SELL","security":"VTI","units":"50","price":"248.00",
         "amount_usd":"12400.00","status":"SETTLED","error_code":"",
         "record_type":"NORMAL","amendment_reason":"","authorized_by":"","feed_version":"1.0"},
        {"tx_id":"TX40004","account_id":"ACC004","tx_date":feed_date.isoformat(),
         "tx_type":"BUY","security":"NVDA","units":"50","price":"880.20",
         "amount_usd":"44010.00","status":"SETTLED","error_code":"",
         "record_type":"NORMAL","amendment_reason":"","authorized_by":"","feed_version":"1.0"},
        # ── LATE_ADD records (backfill into historical partitions) ─
        {"tx_id":"TX10003B","account_id":"ACC001","tx_date":"2025-05-03",
         "tx_type":"FEE","security":"CASH","units":"0","price":"0",
         "amount_usd":"-175.00","status":"SETTLED","error_code":"",
         "record_type":"LATE_ADD",
         "amendment_reason":"OMITTED_FROM_ORIGINAL_FEED",
         "authorized_by":"SEI_OPS","feed_version":"1.0"},
        {"tx_id":"TX20005B","account_id":"ACC002","tx_date":"2025-05-07",
         "tx_type":"INT","security":"CASH","units":"0","price":"0",
         "amount_usd":"520.00","status":"SETTLED","error_code":"",
         "record_type":"LATE_ADD",
         "amendment_reason":"SYSTEM_ERROR_IN_ORIGINAL_RUN",
         "authorized_by":"SEI_OPS","feed_version":"1.0"},
        # ── AMENDED_BY_CLIENT records (bad data correction + SCD2) ─
        {"tx_id":"TX10003","account_id":"ACC001","tx_date":"2025-05-07",
         "tx_type":"DIV","security":"JNJ","units":"0","price":"0",
         "amount_usd":"1875.00","status":"SETTLED","error_code":"",
         "record_type":"AMENDED_BY_CLIENT",
         "amendment_reason":"INCORRECT_DIVIDEND_AMOUNT",
         "authorized_by":"BBH_OPS_LEAD","feed_version":"2.0"},
        {"tx_id":"TX20003","account_id":"ACC002","tx_date":"2025-05-12",
         "tx_type":"SELL","security":"BRK.B","units":"100","price":"398.00",
         "amount_usd":"39800.00","status":"SETTLED","error_code":"",
         "record_type":"AMENDED_BY_CLIENT",
         "amendment_reason":"PRICE_CORRECTED_BY_COUNTERPARTY",
         "authorized_by":"BBH_OPS_LEAD","feed_version":"2.0"},
    ]
    fname = f"sei_daily_feed_{date_str}.csv"
    return _write(incoming_dir, fname, FIELDNAMES_DAILY, rows, local_dir)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario A — Late file (same content, arrives after SLA)
# ─────────────────────────────────────────────────────────────────────────────

def generate_late_feed(
    feed_date: date,
    incoming_dir: Path,
    local_dir: Optional[Path] = None,
) -> Path:
    """
    Identical to a normal daily feed — the sensor detects lateness
    by comparing file arrival time to SLA_HOUR, not by filename.
    Named with _LATE suffix so it sorts after the on-time file.
    """
    print(f"\n[SCENARIO A] Late feed for {feed_date}")
    date_str = feed_date.strftime("%Y%m%d")
    rows = []
    seq  = 99000
    for acct_id, templates in ACCOUNT_TX_TEMPLATES.items():
        if ACCOUNTS[acct_id]["status"] == "SUSPENDED":
            continue
        for tx_type, ticker, units, status in templates:
            rows.append({
                "tx_id":            _tx_id(acct_id.replace("ACC",""), seq),
                "account_id":       acct_id,
                "tx_date":          feed_date.isoformat(),
                "tx_type":          tx_type,
                "security":         ticker,
                "units":            units,
                "price":            _price(ticker) if units > 0 else 0.0,
                "amount_usd":       _amount(tx_type, ticker, units),
                "status":           status,
                "error_code":       "",
                "record_type":      "NORMAL",
                "amendment_reason": "",
                "authorized_by":    "",
                "feed_version":     "1.0",
            })
            seq += 1
    fname = f"sei_daily_feed_{date_str}_LATE.csv"
    dest = _write(incoming_dir, fname, FIELDNAMES_DAILY, rows, local_dir)
    print(f"  Note: drop this after 08:00 UTC to trigger SLA breach alert")
    return dest


# ─────────────────────────────────────────────────────────────────────────────
# Scenario B — Late add (backfill only file)
# ─────────────────────────────────────────────────────────────────────────────

def generate_late_add_feed(
    submission_date: date,
    incoming_dir: Path,
    local_dir: Optional[Path] = None,
) -> Path:
    print(f"\n[SCENARIO B] Late-add backfill feed for {submission_date}")
    date_str = submission_date.strftime("%Y%m%d")
    rows = [
        {"tx_id":"TX10003B","account_id":"ACC001",
         "original_tx_date":"2025-05-03",
         "submitted_feed_date":submission_date.isoformat(),
         "tx_type":"FEE","security":"CASH","units":0,"price":0.0,
         "amount_usd":-175.00,"status":"SETTLED","record_type":"LATE_ADD",
         "omission_reason":"OMITTED_FROM_ORIGINAL_FEED","authorized_by":"SEI_OPS",
         "days_late":(submission_date - date(2025,5,3)).days,
         "target_partition":"2025-05-03"},
        {"tx_id":"TX20005B","account_id":"ACC002",
         "original_tx_date":"2025-05-07",
         "submitted_feed_date":submission_date.isoformat(),
         "tx_type":"INT","security":"CASH","units":0,"price":0.0,
         "amount_usd":520.00,"status":"SETTLED","record_type":"LATE_ADD",
         "omission_reason":"SYSTEM_ERROR_IN_ORIGINAL_RUN","authorized_by":"SEI_OPS",
         "days_late":(submission_date - date(2025,5,7)).days,
         "target_partition":"2025-05-07"},
        {"tx_id":"TX40003B","account_id":"ACC004",
         "original_tx_date":"2025-05-06",
         "submitted_feed_date":submission_date.isoformat(),
         "tx_type":"DIV","security":"NVDA","units":0,"price":0.0,
         "amount_usd":340.00,"status":"SETTLED","record_type":"LATE_ADD",
         "omission_reason":"OMITTED_FROM_ORIGINAL_FEED","authorized_by":"SEI_OPS",
         "days_late":(submission_date - date(2025,5,6)).days,
         "target_partition":"2025-05-06"},
        {"tx_id":"TX50004B","account_id":"ACC005",
         "original_tx_date":"2025-05-02",
         "submitted_feed_date":submission_date.isoformat(),
         "tx_type":"ACRL","security":"T912810RW9","units":0,"price":0.0,
         "amount_usd":1062.50,"status":"SETTLED","record_type":"LATE_ADD",
         "omission_reason":"ACCRUAL_PROCESSING_DELAY","authorized_by":"SEI_OPS",
         "days_late":(submission_date - date(2025,5,2)).days,
         "target_partition":"2025-05-02"},
    ]
    for r in rows:
        print(f"  {r['tx_id']} → partition {r['target_partition']}  ({r['days_late']}d late)")

    fname = f"sei_late_add_feed_{date_str}.csv"
    return _write(incoming_dir, fname, FIELDNAMES_LATE_ADD, rows, local_dir)


# ─────────────────────────────────────────────────────────────────────────────
# Scenario C — Corrective feed (amended only)
# ─────────────────────────────────────────────────────────────────────────────

def generate_corrective_feed(
    correction_date: date,
    incoming_dir: Path,
    local_dir: Optional[Path] = None,
) -> Path:
    print(f"\n[SCENARIO C] Corrective feed for {correction_date}")
    date_str = correction_date.strftime("%Y%m%d")
    rows = [
        # Material: 50% delta → escalates to ops
        {"tx_id":"TX10003","account_id":"ACC001","tx_date":"2025-05-07",
         "tx_type":"DIV","security":"JNJ","units":0,"price":0.0,
         "amount_usd":1875.00,"status":"SETTLED","error_code":"",
         "record_type":"AMENDED_BY_CLIENT",
         "amendment_reason":"INCORRECT_DIVIDEND_AMOUNT",
         "authorized_by":"BBH_OPS_LEAD","feed_version":"2.0",
         "original_amount":1250.00,"original_status":"PENDING",
         "delta_pct":50.0,"is_material":1},
        # Non-material: status fix, no alert needed
        {"tx_id":"TX20003","account_id":"ACC002","tx_date":"2025-05-12",
         "tx_type":"SELL","security":"BRK.B","units":100,"price":398.00,
         "amount_usd":39800.00,"status":"SETTLED","error_code":"",
         "record_type":"AMENDED_BY_CLIENT",
         "amendment_reason":"PRICE_CORRECTED_BY_COUNTERPARTY",
         "authorized_by":"BBH_OPS_LEAD","feed_version":"2.0",
         "original_amount":39800.00,"original_status":"FAILED",
         "delta_pct":0.0,"is_material":0},
    ]
    for r in rows:
        flag = "⚠ MATERIAL" if r["is_material"] else "✓ non-material"
        print(f"  {r['tx_id']}: {r['original_amount']} → {r['amount_usd']}  {flag}")

    fname = f"sei_corrective_feed_{date_str}.csv"
    return _write(incoming_dir, fname, FIELDNAMES_CORRECTION, rows, local_dir)


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Generate SEI demo feeds directly into incoming/ folder",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--scenario", choices=["A", "B", "C", "all"], default="all",
        help="Which scenario feeds to generate (default: all)",
    )
    parser.add_argument(
        "--date", default="2025-05-16",
        help="Reference date for scenario files (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--incoming",
        default=str(_DEFAULT_INCOMING),
        help=f"Target incoming/ folder (default: {_DEFAULT_INCOMING})",
    )
    parser.add_argument(
        "--keep-local", action="store_true",
        help="Also keep a copy in feeds/ subdirectory",
    )
    args = parser.parse_args()

    incoming_dir = Path(args.incoming)
    ref_date     = date.fromisoformat(args.date)
    scenario     = args.scenario
    local_dir    = FEEDS_ROOT if args.keep_local else None

    print("=" * 60)
    print("  SEI Feed Generator")
    print(f"  Scenario     : {scenario}")
    print(f"  Ref date     : {ref_date}")
    print(f"  Incoming dir : {incoming_dir}")
    print(f"  Keep local   : {bool(local_dir)}")
    print("=" * 60)

    incoming_dir.mkdir(parents=True, exist_ok=True)

    if scenario == "all":
        # Historical daily feeds — sensor picks these up oldest-first
        print("\n[DAILY] Historical feeds May 1 → May 14 (NORMAL records)")
        generate_daily_feeds(
            date(2025, 5, 1), date(2025, 5, 14),
            incoming_dir, local_dir / "daily" if local_dir else None,
        )

        # The main mixed demo file — covers all three record types at once
        print("\n[MIXED] May 15 — NORMAL + LATE_ADD + AMENDED (full demo file)")
        generate_mixed_feed(
            date(2025, 5, 15),
            incoming_dir,
            local_dir / "daily" if local_dir else None,
        )

    if scenario in ("all", "A"):
        generate_late_feed(
            ref_date, incoming_dir,
            local_dir / "daily" if local_dir else None,
        )

    if scenario in ("all", "B"):
        generate_late_add_feed(
            ref_date, incoming_dir,
            local_dir / "late_adds" if local_dir else None,
        )

    if scenario in ("all", "C"):
        generate_corrective_feed(
            ref_date, incoming_dir,
            local_dir / "corrections" if local_dir else None,
        )

    # Show what's now in incoming/
    files = sorted(incoming_dir.iterdir()) if incoming_dir.exists() else []
    print(f"\n{'=' * 60}")
    print(f"  Files now in {incoming_dir}  ({len(files)} total):")
    for f in files:
        size = f.stat().st_size
        print(f"    {f.name:<50s}  {size:>6} bytes")
    print(f"{'=' * 60}")
    print("  Airflow sensor will pick these up oldest-first.")
    print("  Run: make watch-folder  to see processing in real time.")


if __name__ == "__main__":
    main()
