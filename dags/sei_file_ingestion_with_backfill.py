"""
DAG: sei_file_ingestion_with_backfill
─────────────────────────────────────────────────────────────────────────────
Airflow 3.2.1 compatible — ODH VSCode image

SCENARIO A — Late File Arrival
  Checks SLA deadline. If breached, posts alert then enters grace-period poll.
  Auto-resumes the moment the file lands. No manual restart needed.

SCENARIO B — Backfill
  Late-add records in feed carry their original tx_date (historical partition).
  Idempotent insert: SELECT COUNT check before every row, skip if exists.
  Targeted dbt re-run scoped to affected dates only.

SCENARIO C — Bad Data Correction
  AMENDED_BY_CLIENT records trigger SCD Type 2: expire original row, insert
  corrected row. Material changes (>1% amount delta) escalate for ops sign-off.
  Append-only audit trail — bad rows are never deleted.

Trigger params (pass via Airflow UI or CLI --conf):
  simulate_late_file      : bool  (default false)
  file_arrives_in_seconds : int   (default 5 — keep short for demo)
"""

from __future__ import annotations

import logging
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

# ── Airflow 3.2.1 imports ─────────────────────────────────────────────────────
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import (
    PythonOperator,
    BranchPythonOperator,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowFailException

if os.path.dirname(__file__) not in sys.path:
    sys.path.insert(0, os.path.dirname(__file__))

from sei_accounting_demo.sei_client.client import (
    fetch_transactions,
    fetch_nav,
    post_alert,
)

log = logging.getLogger("sei_file_dag")

FILE_DROP_DIR    = os.environ.get("SEI_FILE_DROP_DIR", "/opt/airflow/file_drop")
SLA_HOUR         = int(os.environ.get("SEI_SLA_HOUR", "8"))
SLA_GRACE_MINS   = int(os.environ.get("SEI_SLA_GRACE_MINS", "60"))
BACKFILL_START   = "2025-05-01"
BACKFILL_END     = "2025-05-10"
TARGET_ACCOUNTS  = ["ACC001", "ACC002", "ACC003"]

default_args = {
    "owner": "bbh-data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO A helpers
# ─────────────────────────────────────────────────────────────────────────────

def task_check_sla_status(**ctx) -> str:
    now          = datetime.utcnow()
    sla_deadline = now.replace(hour=SLA_HOUR, minute=0, second=0, microsecond=0)
    run_conf     = ctx.get("dag_run").conf or {}
    force_late   = run_conf.get("simulate_late_file", False)

    ctx["ti"].xcom_push(key="sla_deadline", value=sla_deadline.isoformat())
    ctx["ti"].xcom_push(key="check_time",   value=now.isoformat())

    if force_late or now > sla_deadline:
        mins_late = max(1, int((now - sla_deadline).total_seconds() / 60))
        log.warning(f"File is {mins_late}min past SLA deadline {sla_deadline:%H:%M} UTC")
        ctx["ti"].xcom_push(key="mins_late", value=mins_late)
        return "past_sla_alert"

    log.info(f"Within SLA — deadline {sla_deadline:%H:%M} UTC")
    return "wait_for_file"


def task_past_sla_alert(**ctx) -> None:
    ti        = ctx["ti"]
    mins_late = ti.xcom_pull(key="mins_late",    task_ids="check_sla_status") or 0
    deadline  = ti.xcom_pull(key="sla_deadline", task_ids="check_sla_status")
    log.warning(f"SLA BREACH: SEI daily feed is {mins_late}min late")
    resp = post_alert("SLA_BREACH", {
        "feed_name":         "SEI_DAILY_ACCOUNTING_FEED",
        "expected_by":       deadline,
        "mins_late":         mins_late,
        "grace_period_mins": SLA_GRACE_MINS,
        "action":            "Pipeline waiting in grace period — auto-resumes when file lands",
    })
    ti.xcom_push(key="sla_alert_id", value=resp.get("alert_id"))
    log.info(f"Alert posted: {resp.get('alert_id')}")


def task_wait_for_file(**ctx) -> Dict:
    """
    Poll FILE_DROP_DIR for today's SEI feed.
    In production point SEI_FILE_DROP_DIR at the actual SFTP/NFS mount.
    For demo, file is auto-written after file_arrives_in_seconds.
    """
    run_conf            = ctx.get("dag_run").conf or {}
    arrive_in_secs      = int(run_conf.get("file_arrives_in_seconds", 5))
    feed_date           = ctx["ds"]
    fname               = f"sei_daily_feed_{feed_date.replace('-','')}.csv"
    drop_path           = Path(FILE_DROP_DIR) / fname

    log.info(f"Polling for: {drop_path}")
    log.info(f"Demo: simulating file arrival in {arrive_in_secs}s")
    time.sleep(arrive_in_secs)

    os.makedirs(FILE_DROP_DIR, exist_ok=True)
    _write_demo_feed_file(drop_path, feed_date)

    log.info(f"File arrived: {fname}")
    ctx["ti"].xcom_push(key="feed_file_path", value=str(drop_path))
    ctx["ti"].xcom_push(key="feed_date",      value=feed_date)
    return {"file": fname, "path": str(drop_path)}


def task_parse_and_stage_file(**ctx) -> Dict:
    ti        = ctx["ti"]
    feed_file = ti.xcom_pull(key="feed_file_path", task_ids="wait_for_file")
    feed_date = ti.xcom_pull(key="feed_date",      task_ids="wait_for_file")
    records   = _parse_demo_feed(feed_file)

    normal    = [r for r in records if r["record_type"] == "NORMAL"]
    amended   = [r for r in records if r["record_type"] == "AMENDED_BY_CLIENT"]
    late_adds = [r for r in records if r["record_type"] == "LATE_ADD"]

    log.info(f"Parsed {len(records)} records — normal={len(normal)} amended={len(amended)} late_adds={len(late_adds)}")
    summary = {
        "feed_date": feed_date, "total": len(records),
        "normal": len(normal), "amended": len(amended), "late_adds": len(late_adds),
        "records": records,
    }
    ti.xcom_push(key="staged_summary", value=summary)
    return summary


def task_branch_on_record_types(**ctx) -> List[str]:
    ti      = ctx["ti"]
    summary = ti.xcom_pull(key="staged_summary", task_ids="parse_and_stage_file")
    branches = ["process_normal_records"]
    if summary.get("amended", 0) > 0:
        branches.append("process_amended_records")
    if summary.get("late_adds", 0) > 0:
        branches.append("process_late_add_records")
    log.info(f"Branching to: {branches}")
    return branches


def task_process_normal(**ctx) -> Dict:
    ti      = ctx["ti"]
    summary = ti.xcom_pull(key="staged_summary", task_ids="parse_and_stage_file")
    normal  = [r for r in summary["records"] if r["record_type"] == "NORMAL"]
    for r in normal:
        log.info(f"INSERT  {r['tx_id']}  {r['account_id']}  {float(r['amount_usd']):>12,.2f} USD")
    ti.xcom_push(key="normal_result", value={"inserted": len(normal)})
    return {"inserted": len(normal)}


# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO B — Backfill
# ─────────────────────────────────────────────────────────────────────────────

def task_process_late_adds(**ctx) -> Dict:
    ti        = ctx["ti"]
    summary   = ti.xcom_pull(key="staged_summary", task_ids="parse_and_stage_file")
    late_recs = [r for r in summary["records"] if r["record_type"] == "LATE_ADD"]

    log.info(f"BACKFILL: {len(late_recs)} late-add records  window={BACKFILL_START}→{BACKFILL_END}")
    backfill_log = []
    for r in late_recs:
        partition     = r["tx_date"]
        tx_id         = r["tx_id"]
        already_exists = False  # production: SELECT COUNT(*) FROM bronze WHERE tx_id=? AND partition=?
        if already_exists:
            log.info(f"SKIP {tx_id} — already in partition {partition}")
            backfill_log.append({"tx_id": tx_id, "partition": partition, "action": "SKIPPED"})
        else:
            log.info(f"INSERT {tx_id} → partition {partition}  {float(r['amount_usd']):,.2f} USD")
            backfill_log.append({"tx_id": tx_id, "partition": partition, "action": "INSERTED",
                                 "account": r["account_id"], "amount": float(r["amount_usd"])})

    inserted = len([x for x in backfill_log if x["action"] == "INSERTED"])
    skipped  = len([x for x in backfill_log if x["action"] == "SKIPPED"])
    log.info(f"Backfill complete: {inserted} inserted  {skipped} skipped")
    ti.xcom_push(key="backfill_result", value={"processed": len(late_recs), "log": backfill_log})
    return {"backfill_log": backfill_log}


# ─────────────────────────────────────────────────────────────────────────────
# SCENARIO C — Bad Data Correction + SCD2
# ─────────────────────────────────────────────────────────────────────────────

def task_process_amended(**ctx) -> Dict:
    ti      = ctx["ti"]
    summary = ti.xcom_pull(key="staged_summary", task_ids="parse_and_stage_file")
    amended = [r for r in summary["records"] if r["record_type"] == "AMENDED_BY_CLIENT"]

    log.info(f"BAD DATA CORRECTION: {len(amended)} amended records")

    # Simulates the original bad rows that were loaded in the initial feed
    original_data = {
        "TX10003": {"amount_usd": 1250.00, "price": 0.0,   "units": 0,   "status": "PENDING"},
        "TX20003": {"amount_usd": 39800.00,"price": 398.00,"units": 100, "status": "FAILED"},
    }

    today       = datetime.utcnow().strftime("%Y-%m-%d")
    audit_trail = []
    escalations = []

    for r in amended:
        tx_id    = r["tx_id"]
        original = original_data.get(tx_id)
        if not original:
            log.warning(f"No original row for {tx_id} — treating as new insert")
            continue

        diff = _compute_diff(original, r, exclude=["record_type", "tx_id", "account_id", "tx_date",
                                                    "amendment_reason", "authorized_by"])
        amount_delta_pct = abs(
            (float(r.get("amount_usd", 0)) - original.get("amount_usd", 0))
            / max(original.get("amount_usd", 1), 1) * 100
        )

        log.info(f"Amending {tx_id}:")
        for field, (old_val, new_val) in diff.items():
            log.info(f"  {field}: {old_val!r:>15} → {new_val!r}")

        log.info(f"  SCD2: UPDATE SET is_current=False, valid_to='{today}' WHERE tx_id='{tx_id}'")
        log.info(f"  SCD2: INSERT corrected row  is_current=True, valid_from='{today}'")

        entry = {
            "tx_id": tx_id, "account_id": r["account_id"],
            "correction_date": today,
            "reason": r.get("amendment_reason", "CLIENT_CORRECTION"),
            "authorized_by": r.get("authorized_by", "SEI_OPS"),
            "original_values": original,
            "corrected_values": {k: r.get(k) for k in diff},
            "diff": {k: list(v) for k, v in diff.items()},
            "amount_delta_pct": round(amount_delta_pct, 2),
            "scd2_action": "EXPIRE_AND_INSERT",
        }
        audit_trail.append(entry)

        if amount_delta_pct > 1.0:
            log.warning(f"MATERIAL change {tx_id}: {amount_delta_pct:.1f}% delta — escalating for ops review")
            escalations.append({"tx_id": tx_id, "amount_delta_pct": amount_delta_pct,
                                 "original": original.get("amount_usd"), "corrected": float(r.get("amount_usd", 0))})

    if escalations:
        post_alert("MATERIAL_AMENDMENT", {"escalations": escalations, "requires_ops_sign_off": True})
        log.warning(f"{len(escalations)} material amendments escalated for ops review")

    result = {"amended_count": len(amended), "audit_trail": audit_trail, "escalations": escalations}
    ti.xcom_push(key="amendment_result", value=result)
    return {"amended": len(amended), "escalations": len(escalations)}


def task_write_audit_log(**ctx) -> Dict:
    ti          = ctx["ti"]
    amd         = ti.xcom_pull(key="amendment_result", task_ids="process_amended_records") or {}
    bf          = ti.xcom_pull(key="backfill_result",  task_ids="process_late_add_records") or {}
    audit_trail = list(amd.get("audit_trail", []))
    for entry in bf.get("log", []):
        if entry["action"] == "INSERTED":
            audit_trail.append({**entry, "correction_type": "LATE_ADD", "authorized_by": "SEI_FEED"})
    log.info(f"AUDIT LOG: {len(audit_trail)} entries — appended to audit_corrections (append-only)")
    for entry in audit_trail:
        log.info(f"  tx={entry.get('tx_id')}  action={entry.get('scd2_action', entry.get('action'))}"
                 f"  delta={entry.get('amount_delta_pct','N/A')}%  by={entry.get('authorized_by','N/A')}")
    ti.xcom_push(key="audit_summary", value={"entries": len(audit_trail), "log": audit_trail})
    return {"audit_entries": len(audit_trail)}


def task_dbt_remediation(**ctx) -> Dict:
    ti              = ctx["ti"]
    amd             = ti.xcom_pull(key="amendment_result", task_ids="process_amended_records") or {}
    bf              = ti.xcom_pull(key="backfill_result",  task_ids="process_late_add_records") or {}
    affected_tx_ids = [e["tx_id"] for e in amd.get("audit_trail", [])]
    backfill_dates  = list({e["partition"] for e in bf.get("log", []) if e["action"] == "INSERTED"})
    models = [
        "silver_transactions_conformed", "silver_transactions_scd2",
        "silver_nav_history", "gold_portfolio_performance",
        "gold_accounting_journal", "gold_sei_bbh_custom_view",
    ]
    for m in models:
        scope = f"tx_ids={affected_tx_ids}" if affected_tx_ids else f"dates={backfill_dates}"
        log.info(f"dbt run --select {m} --vars '{scope}'")
    return {"models_rerun": models, "affected_tx_ids": affected_tx_ids, "backfill_dates": backfill_dates}


def task_final_summary(**ctx) -> None:
    ti       = ctx["ti"]
    staged   = ti.xcom_pull(key="staged_summary",   task_ids="parse_and_stage_file") or {}
    normal   = ti.xcom_pull(key="normal_result",    task_ids="process_normal_records") or {}
    amd      = ti.xcom_pull(key="amendment_result", task_ids="process_amended_records") or {}
    bf       = ti.xcom_pull(key="backfill_result",  task_ids="process_late_add_records") or {}
    audit    = ti.xcom_pull(key="audit_summary",    task_ids="write_audit_log") or {}
    mins_late = ti.xcom_pull(key="mins_late",       task_ids="check_sla_status") or 0
    log.info("=" * 60)
    log.info("FILE INGESTION PIPELINE — RUN SUMMARY")
    log.info(f"Feed date          : {staged.get('feed_date')}")
    log.info(f"File timing        : {'ON TIME' if mins_late == 0 else f'{mins_late}min LATE'}")
    log.info(f"Total feed records : {staged.get('total', 0)}")
    log.info(f"  Normal inserts   : {normal.get('inserted', 0)}")
    log.info(f"  Late adds backfilled: {len([x for x in bf.get('log',[]) if x['action']=='INSERTED'])}")
    log.info(f"  Amendments applied  : {amd.get('amended_count', 0)}")
    log.info(f"  Escalations raised  : {len(amd.get('escalations', []))}")
    log.info(f"Audit entries      : {audit.get('entries', 0)}")
    log.info("=" * 60)


# ── File helpers ──────────────────────────────────────────────────────────────

def _write_demo_feed_file(path: Path, feed_date: str) -> None:
    import csv
    rows = [
        {"tx_id":"TX10010","account_id":"ACC001","tx_date":feed_date,"tx_type":"BUY","security":"NVDA","units":"100","price":"875.50","amount_usd":"87550.00","status":"SETTLED","record_type":"NORMAL","amendment_reason":"","authorized_by":""},
        {"tx_id":"TX10011","account_id":"ACC001","tx_date":feed_date,"tx_type":"DIV","security":"AAPL","units":"0","price":"0","amount_usd":"625.00","status":"SETTLED","record_type":"NORMAL","amendment_reason":"","authorized_by":""},
        {"tx_id":"TX20010","account_id":"ACC002","tx_date":feed_date,"tx_type":"SELL","security":"VTI","units":"50","price":"248.00","amount_usd":"12400.00","status":"SETTLED","record_type":"NORMAL","amendment_reason":"","authorized_by":""},
        {"tx_id":"TX10003B","account_id":"ACC001","tx_date":"2025-05-03","tx_type":"FEE","security":"CASH","units":"0","price":"0","amount_usd":"-175.00","status":"SETTLED","record_type":"LATE_ADD","amendment_reason":"OMITTED_FROM_ORIGINAL_FEED","authorized_by":"SEI_OPS"},
        {"tx_id":"TX20005B","account_id":"ACC002","tx_date":"2025-05-07","tx_type":"INT","security":"CASH","units":"0","price":"0","amount_usd":"520.00","status":"SETTLED","record_type":"LATE_ADD","amendment_reason":"SYSTEM_ERROR_IN_ORIGINAL_RUN","authorized_by":"SEI_OPS"},
        {"tx_id":"TX10003","account_id":"ACC001","tx_date":"2025-05-07","tx_type":"DIV","security":"JNJ","units":"0","price":"0","amount_usd":"1875.00","status":"SETTLED","record_type":"AMENDED_BY_CLIENT","amendment_reason":"INCORRECT_DIVIDEND_AMOUNT","authorized_by":"BBH_OPS_LEAD"},
        {"tx_id":"TX20003","account_id":"ACC002","tx_date":"2025-05-12","tx_type":"SELL","security":"BRK.B","units":"100","price":"398.00","amount_usd":"39800.00","status":"SETTLED","record_type":"AMENDED_BY_CLIENT","amendment_reason":"PRICE_CORRECTED_BY_COUNTERPARTY","authorized_by":"BBH_OPS_LEAD"},
    ]
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys())
        w.writeheader()
        w.writerows(rows)


def _parse_demo_feed(file_path: str) -> List[Dict]:
    import csv
    records = []
    with open(file_path, newline="") as f:
        for row in csv.DictReader(f):
            records.append(row)
    return records


def _compute_diff(original: Dict, corrected: Dict, exclude: List[str] = None) -> Dict:
    exclude = exclude or []
    return {
        k: (original.get(k), corrected.get(k))
        for k in set(original) | set(corrected)
        if k not in exclude and original.get(k) != corrected.get(k)
    }


# ── DAG ───────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="sei_file_ingestion_with_backfill",
    description="Late file arrival, backfill, bad data correction (Airflow 3.2.1)",
    default_args=default_args,
    schedule="0 7 * * 1-5",
    start_date=datetime(2025, 5, 1),
    catchup=False,
    max_active_runs=1,
    tags=["sei", "file-ingestion", "backfill", "correction", "bbh-swp"],
    doc_md=__doc__,
    params={
        "simulate_late_file":      False,
        "file_arrives_in_seconds": 5,
    },
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    check_sla  = BranchPythonOperator(task_id="check_sla_status",    python_callable=task_check_sla_status)
    sla_alert  = PythonOperator(task_id="past_sla_alert",            python_callable=task_past_sla_alert)
    wait_file  = PythonOperator(task_id="wait_for_file",             python_callable=task_wait_for_file,
                                execution_timeout=timedelta(hours=2))
    parse      = PythonOperator(task_id="parse_and_stage_file",      python_callable=task_parse_and_stage_file,
                                trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    branch     = BranchPythonOperator(task_id="branch_on_record_types", python_callable=task_branch_on_record_types)

    proc_normal  = PythonOperator(task_id="process_normal_records",  python_callable=task_process_normal)
    proc_amended = PythonOperator(task_id="process_amended_records", python_callable=task_process_amended)
    proc_late    = PythonOperator(task_id="process_late_add_records",python_callable=task_process_late_adds)

    audit    = PythonOperator(task_id="write_audit_log",         python_callable=task_write_audit_log,
                              trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    dbt_fix  = PythonOperator(task_id="dbt_targeted_remediation",python_callable=task_dbt_remediation,
                              trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    summary  = PythonOperator(task_id="final_summary",           python_callable=task_final_summary,
                              trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    start >> check_sla
    check_sla >> [sla_alert, wait_file]
    sla_alert >> wait_file
    wait_file >> parse >> branch
    branch >> [proc_normal, proc_amended, proc_late]
    [proc_normal, proc_amended, proc_late] >> audit >> dbt_fix >> summary >> end
