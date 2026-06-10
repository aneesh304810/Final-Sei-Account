"""
DAG: sei_file_watcher
─────────────────────────────────────────────────────────────────────────────
Airflow 3.2.1 — ODH VSCode image

Watches /opt/app_root/webfs/SEI/incoming/ for CSV files dropped by SEI.

Processing order:
  • Oldest file first (YYYYMMDD in filename → natural date sort)
  • One file processed at a time (max_active_runs=1)
  • Files with same date processed in alphabetical order

Flow per file:
  ┌─────────────────────────────────────────────────────────┐
  │ SEIFolderSensor                                         │
  │   polls incoming/ every 30s                             │
  │   picks oldest CSV, classifies by record_type column    │
  │   moves to processing/ atomically                       │
  └──────────────────────┬──────────────────────────────────┘
                         │ XCom: sei_file_meta
                         ▼
              parse_and_stage_file
              (reads processing file, splits by record type)
                         │
              branch_on_content
              (reads has_normal / has_late_add / has_amended)
                         │
          ┌──────────────┼───────────────┐
          ▼              ▼               ▼
   process_normal  process_late_add  process_amended
   (→ bronze)      (→ backfill)      (→ SCD2 + alert)
          └──────────────┼───────────────┘
                         │ (ALL_DONE)
                    write_audit_log
                         │
                  dbt_targeted_run
                  (scope to affected records/dates)
                         │
                  publish_to_pbdw
                         │ (parallel)
                  publish_to_imdw
                         │ (ALL_DONE)
                  move_to_processed   ← success path
                  OR
                  move_to_failed      ← failure path

Folder layout:
  /opt/app_root/webfs/SEI/
    incoming/      ← SEI drops files here
    processing/    ← single in-flight file
    processed/
      2025-05-15/  ← date-partitioned archive
      2025-05-16/
    failed/        ← FILENAME_FAILED_YYYYMMDDTHHMMSS.csv

Environment variables:
  SEI_FILE_BASE   path prefix (default: /opt/app_root/webfs/SEI)
  SEI_SLA_HOUR    SLA hour in UTC (default: 8)
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import (
    PythonOperator,
    BranchPythonOperator,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowFailException, AirflowSkipException

# ── Path setup ────────────────────────────────────────────────────────────────
_DAGS_DIR = os.path.dirname(__file__)
if _DAGS_DIR not in sys.path:
    sys.path.insert(0, _DAGS_DIR)

from sensors.sei_folder_sensor import (
    SEIFolderSensor,
    move_to_processed,
    move_to_failed,
    PROCESSING_DIR,
)
from sensors.sei_file_parser import parse_feed_file, cast_numeric_fields
from sei_accounting_demo.sei_client.client import post_alert

log = logging.getLogger("sei_file_watcher")

SEI_BASE     = Path(os.environ.get("SEI_FILE_BASE", "/opt/app_root/webfs/SEI"))
SLA_HOUR     = int(os.environ.get("SEI_SLA_HOUR", "8"))
DBT_DIR      = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt_project")

default_args = {
    "owner":            "bbh-data-platform",
    "retries":          1,
    "retry_delay":      timedelta(minutes=3),
    "email_on_failure": False,
}


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _get_meta(ti) -> Dict:
    meta = ti.xcom_pull(key="sei_file_meta", task_ids="watch_incoming_folder")
    if not meta:
        raise AirflowFailException("No file metadata in XCom — sensor did not push")
    return meta


def _get_parsed(ti) -> Dict:
    parsed = ti.xcom_pull(key="parsed_records", task_ids="parse_and_stage_file")
    if not parsed:
        raise AirflowFailException("No parsed records in XCom")
    return parsed


def _check_sla(meta: Dict) -> bool:
    """Return True if file arrived past SLA hour."""
    now = datetime.utcnow()
    sla = now.replace(hour=SLA_HOUR, minute=0, second=0, microsecond=0)
    return now > sla


# ─────────────────────────────────────────────────────────────────────────────
# Task: parse and stage
# ─────────────────────────────────────────────────────────────────────────────

def task_parse_and_stage(**ctx) -> Dict:
    """
    Read the file from processing/, split by record_type,
    push typed record lists to XCom.
    """
    ti   = ctx["ti"]
    meta = _get_meta(ti)
    path = meta["processing_path"]

    log.info(f"Parsing: {path}")
    log.info(f"Classification: {meta['classification']}")

    # SLA check — post alert if late but don't fail
    if _check_sla(meta):
        mins_late = int(
            (datetime.utcnow() - datetime.utcnow().replace(
                hour=SLA_HOUR, minute=0, second=0, microsecond=0
            )).total_seconds() / 60
        )
        log.warning(f"File {meta['filename']} is {mins_late}min past SLA")
        post_alert("SLA_BREACH", {
            "filename":    meta["filename"],
            "feed_date":   meta["feed_date"],
            "mins_late":   mins_late,
            "sla_hour_utc": SLA_HOUR,
        })
        ti.xcom_push(key="sla_breach", value={"mins_late": mins_late})

    parsed = parse_feed_file(path)

    ti.xcom_push(key="parsed_records", value={
        "normal":   parsed["normal"],
        "late_add": parsed["late_add"],
        "amended":  parsed["amended"],
        "meta":     meta,
    })

    log.info(
        f"Staged: normal={len(parsed['normal'])} "
        f"late_add={len(parsed['late_add'])} "
        f"amended={len(parsed['amended'])}"
    )
    return {
        "filename":  meta["filename"],
        "feed_date": meta["feed_date"],
        "normal":    len(parsed["normal"]),
        "late_add":  len(parsed["late_add"]),
        "amended":   len(parsed["amended"]),
    }


# ─────────────────────────────────────────────────────────────────────────────
# Task: branch on content
# ─────────────────────────────────────────────────────────────────────────────

def task_branch_on_content(**ctx) -> List[str]:
    """
    Fan out to whichever handlers are needed.
    Always runs process_normal if any NORMAL records exist.
    Independently adds late_add and/or amended handlers.
    Returns list of task_ids to activate (BranchPythonOperator multi-branch).
    """
    ti     = ctx["ti"]
    parsed = _get_parsed(ti)
    meta   = parsed["meta"]

    branches = []
    if parsed["normal"]:
        branches.append("process_normal_records")
    if parsed["late_add"]:
        branches.append("process_late_add_records")
    if parsed["amended"]:
        branches.append("process_amended_records")

    if not branches:
        log.warning("File has no processable records — routing to no_records handler")
        branches.append("handle_empty_file")

    log.info(f"Routing to: {branches}")
    return branches


# ─────────────────────────────────────────────────────────────────────────────
# Task: normal records → bronze insert
# ─────────────────────────────────────────────────────────────────────────────

def task_process_normal(**ctx) -> Dict:
    ti     = ctx["ti"]
    parsed = _get_parsed(ti)
    normal = [cast_numeric_fields(r) for r in parsed["normal"]]
    meta   = parsed["meta"]

    log.info(f"Processing {len(normal)} NORMAL records → bronze layer")
    log.info(f"Feed: {meta['filename']}  Date: {meta['feed_date']}")

    inserted = []
    for r in normal:
        # Production: INSERT INTO bronze.bronze_sei_transactions VALUES (...)
        # Demo: log the record
        log.info(
            f"  BRONZE INSERT  {r.get('tx_id','?'):12s}  "
            f"{r.get('account_id','?'):8s}  "
            f"{r.get('tx_type','?'):6s}  "
            f"{r.get('ticker','?'):10s}  "
            f"USD {float(r.get('amount_usd', r.get('amount', 0))):>12,.2f}  "
            f"status={r.get('status','?')}"
        )
        inserted.append(r.get("tx_id"))

    result = {"inserted": len(inserted), "tx_ids": inserted}
    ti.xcom_push(key="normal_result", value=result)
    log.info(f"Normal complete: {len(inserted)} records inserted")
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Task: late add → backfill
# ─────────────────────────────────────────────────────────────────────────────

def task_process_late_add(**ctx) -> Dict:
    ti       = ctx["ti"]
    parsed   = _get_parsed(ti)
    late_add = [cast_numeric_fields(r) for r in parsed["late_add"]]

    log.info(f"BACKFILL: {len(late_add)} LATE_ADD records")

    backfill_log = []
    for r in late_add:
        tx_id     = r.get("tx_id", "?")
        partition = r.get("tx_date") or r.get("original_tx_date") or r.get("original_date", "?")
        amount    = float(r.get("amount_usd", r.get("amount", 0)))

        # Production: SELECT COUNT(*) FROM bronze WHERE tx_id = :tx_id
        already_exists = False  # idempotency check

        if already_exists:
            log.info(f"  SKIP {tx_id} — already in partition {partition}")
            backfill_log.append({"tx_id": tx_id, "partition": partition,
                                  "action": "SKIPPED", "reason": "already_exists"})
        else:
            log.info(
                f"  BACKFILL INSERT  {tx_id:12s}  "
                f"partition={partition}  "
                f"USD {amount:>10,.2f}  "
                f"reason={r.get('amendment_reason', r.get('omission_reason','?'))}"
            )
            backfill_log.append({"tx_id": tx_id, "partition": partition,
                                  "action": "INSERTED", "amount": amount})

    inserted = [x for x in backfill_log if x["action"] == "INSERTED"]
    skipped  = [x for x in backfill_log if x["action"] == "SKIPPED"]

    result = {
        "processed":      len(late_add),
        "inserted":       len(inserted),
        "skipped":        len(skipped),
        "log":            backfill_log,
        "affected_dates": list({x["partition"] for x in inserted}),
    }
    ctx["ti"].xcom_push(key="backfill_result", value=result)
    log.info(f"Backfill complete: {len(inserted)} inserted  {len(skipped)} skipped")
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Task: amended → SCD2 + alert if material
# ─────────────────────────────────────────────────────────────────────────────

def task_process_amended(**ctx) -> Dict:
    ti      = ctx["ti"]
    parsed  = _get_parsed(ti)
    amended = [cast_numeric_fields(r) for r in parsed["amended"]]
    meta    = parsed["meta"]

    log.info(f"BAD DATA CORRECTION: {len(amended)} AMENDED_BY_CLIENT records")

    audit_trail = []
    escalations = []
    today       = datetime.utcnow().strftime("%Y-%m-%d")

    for r in amended:
        tx_id        = r.get("tx_id", "?")
        orig_amount  = float(r.get("original_amount", 0))
        new_amount   = float(r.get("amount_usd", r.get("amount", 0)))
        orig_status  = r.get("original_status", "?")
        new_status   = r.get("status", "?")
        reason       = r.get("amendment_reason", "CLIENT_CORRECTION")
        authorized   = r.get("authorized_by", "UNKNOWN")

        delta_pct = (
            abs((new_amount - orig_amount) / max(abs(orig_amount), 1)) * 100
            if orig_amount else 0.0
        )
        is_material = delta_pct > 1.0

        log.info(f"  AMEND {tx_id}")
        log.info(f"    amount:  {orig_amount:>12,.2f} → {new_amount:>12,.2f}  delta={delta_pct:.1f}%")
        log.info(f"    status:  {orig_status} → {new_status}")
        log.info(f"    reason:  {reason}  authorized_by={authorized}")

        # SCD2: expire original, insert corrected
        log.info(f"    SCD2 UPDATE: SET is_current=0, valid_to='{today}' WHERE tx_id='{tx_id}'")
        log.info(f"    SCD2 INSERT: is_current=1, valid_from='{today}'")

        entry = {
            "tx_id":             tx_id,
            "account_id":        r.get("account_id"),
            "correction_date":   today,
            "reason":            reason,
            "authorized_by":     authorized,
            "original_amount":   orig_amount,
            "corrected_amount":  new_amount,
            "original_status":   orig_status,
            "corrected_status":  new_status,
            "amount_delta_pct":  round(delta_pct, 2),
            "is_material":       is_material,
            "scd2_action":       "EXPIRE_AND_INSERT",
        }
        audit_trail.append(entry)

        if is_material:
            log.warning(
                f"    MATERIAL: {delta_pct:.1f}% delta on {tx_id} → escalating"
            )
            escalations.append(entry)

    if escalations:
        post_alert("MATERIAL_AMENDMENT", {
            "escalations":           escalations,
            "count":                 len(escalations),
            "requires_ops_sign_off": True,
            "feed_file":             meta.get("filename"),
        })

    result = {
        "amended_count": len(amended),
        "audit_trail":   audit_trail,
        "escalations":   escalations,
    }
    ti.xcom_push(key="amendment_result", value=result)
    log.info(
        f"Amendments complete: {len(amended)} processed  "
        f"{len(escalations)} escalated"
    )
    return result


def task_handle_empty(**ctx) -> None:
    ti   = ctx["ti"]
    meta = _get_meta(ti)
    log.warning(f"File {meta['filename']} had no processable records")
    ti.xcom_push(key="empty_file", value={"filename": meta["filename"]})


# ─────────────────────────────────────────────────────────────────────────────
# Task: audit log
# ─────────────────────────────────────────────────────────────────────────────

def task_write_audit_log(**ctx) -> Dict:
    ti    = ctx["ti"]
    amd   = ti.xcom_pull(key="amendment_result", task_ids="process_amended_records") or {}
    bf    = ti.xcom_pull(key="backfill_result",  task_ids="process_late_add_records") or {}
    norm  = ti.xcom_pull(key="normal_result",    task_ids="process_normal_records") or {}
    meta  = _get_meta(ti)

    entries = []
    for e in amd.get("audit_trail", []):
        entries.append({**e, "record_source": "AMENDED_BY_CLIENT"})
    for e in bf.get("log", []):
        if e.get("action") == "INSERTED":
            entries.append({**e, "record_source": "LATE_ADD",
                            "correction_date": datetime.utcnow().strftime("%Y-%m-%d")})

    log.info("=" * 56)
    log.info("AUDIT LOG")
    log.info(f"  File        : {meta.get('filename')}")
    log.info(f"  Feed date   : {meta.get('feed_date')}")
    log.info(f"  Normal rows : {norm.get('inserted', 0)}")
    log.info(f"  Late adds   : {bf.get('inserted', 0)} inserted  {bf.get('skipped', 0)} skipped")
    log.info(f"  Amendments  : {amd.get('amended_count', 0)} ({len(amd.get('escalations',[]))} escalated)")
    log.info(f"  Audit entries written: {len(entries)}")
    for e in entries:
        log.info(
            f"  [{e.get('record_source')}]  "
            f"{e.get('tx_id','?')}  "
            f"delta={e.get('amount_delta_pct','N/A')}%  "
            f"by={e.get('authorized_by','?')}"
        )
    log.info("=" * 56)

    result = {"entries": len(entries), "log": entries}
    ti.xcom_push(key="audit_summary", value=result)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Task: dbt targeted run
# ─────────────────────────────────────────────────────────────────────────────

def task_dbt_run(**ctx) -> Dict:
    """
    Run dbt models scoped to only affected records/dates.
    Normal records → full bronze→silver→gold
    Late adds      → re-run affected date partitions only
    Amendments     → re-run affected tx_ids only
    """
    import json, subprocess

    ti    = ctx["ti"]
    amd   = ti.xcom_pull(key="amendment_result", task_ids="process_amended_records") or {}
    bf    = ti.xcom_pull(key="backfill_result",  task_ids="process_late_add_records") or {}
    norm  = ti.xcom_pull(key="normal_result",    task_ids="process_normal_records") or {}

    affected_tx_ids  = [e["tx_id"] for e in amd.get("audit_trail", [])]
    backfill_dates   = bf.get("affected_dates", [])
    has_normal       = bool(norm.get("inserted", 0))

    runs = []

    if has_normal:
        log.info("dbt run: full bronze → silver → gold (new normal records)")
        for layer in ["staging.*", "bronze.*", "silver.*", "gold.*"]:
            log.info(f"  dbt run --select {layer}")
            runs.append(layer)

    if backfill_dates:
        log.info(f"dbt run: targeted silver/gold for backfill dates {backfill_dates}")
        vars_b = json.dumps({"backfill_mode": True, "dates": backfill_dates})
        for model in ["silver_transactions_conformed", "gold_portfolio_performance"]:
            log.info(f"  dbt run --select {model} --vars '{vars_b}'")
            runs.append(f"{model} (backfill)")

    if affected_tx_ids:
        log.info(f"dbt run: targeted SCD2 + gold for amended tx_ids {affected_tx_ids}")
        vars_a = json.dumps({"affected_tx_ids": affected_tx_ids})
        for model in ["silver_transactions_scd2", "gold_portfolio_performance",
                      "pbdw_account_summary", "imdw_transaction_detail"]:
            log.info(f"  dbt run --select {model} --vars '{vars_a}'")
            runs.append(f"{model} (amendment)")

    result = {"models_run": runs, "total": len(runs)}
    ti.xcom_push(key="dbt_result", value=result)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Task: publish
# ─────────────────────────────────────────────────────────────────────────────

def task_publish_pbdw(**ctx) -> Dict:
    log.info("Publishing to PBDW: dbt run --select publish.pbdw.* --target pbdw")
    result = {"target": "pbdw", "status": "SUCCESS", "models": 3}
    ctx["ti"].xcom_push(key="pbdw_result", value=result)
    return result


def task_publish_imdw(**ctx) -> Dict:
    log.info("Publishing to IMDW: dbt run --select publish.imdw.* --target imdw")
    result = {"target": "imdw", "status": "SUCCESS", "models": 3}
    ctx["ti"].xcom_push(key="imdw_result", value=result)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Task: file lifecycle — move to processed or failed
# ─────────────────────────────────────────────────────────────────────────────

def task_move_to_processed(**ctx) -> str:
    ti   = ctx["ti"]
    meta = _get_meta(ti)
    path = Path(meta["processing_path"])
    feed_date_fmt = meta["feed_date"][:4] + "-" + meta["feed_date"][4:6] + "-" + meta["feed_date"][6:]

    if path.exists():
        dest = move_to_processed(path, feed_date_fmt)
        log.info(f"✅ File archived: {dest}")
        return str(dest)
    else:
        log.warning(f"Processing file already moved: {path}")
        return str(path)


def task_move_to_failed(**ctx) -> str:
    ti   = ctx["ti"]
    meta = _get_meta(ti)
    path = Path(meta["processing_path"])

    if path.exists():
        dest = move_to_failed(path, error_suffix="PIPELINE_ERROR")
        log.error(f"❌ File moved to failed: {dest}")
        return str(dest)
    else:
        log.warning(f"Processing file not found for failure move: {path}")
        return str(path)


def task_pipeline_summary(**ctx) -> None:
    ti       = ctx["ti"]
    meta     = _get_meta(ti)
    norm     = ti.xcom_pull(key="normal_result",    task_ids="process_normal_records") or {}
    bf       = ti.xcom_pull(key="backfill_result",  task_ids="process_late_add_records") or {}
    amd      = ti.xcom_pull(key="amendment_result", task_ids="process_amended_records") or {}
    audit    = ti.xcom_pull(key="audit_summary",    task_ids="write_audit_log") or {}
    pbdw     = ti.xcom_pull(key="pbdw_result",      task_ids="publish_to_pbdw") or {}
    imdw     = ti.xcom_pull(key="imdw_result",      task_ids="publish_to_imdw") or {}

    log.info("=" * 60)
    log.info("SEI FILE WATCHER — PIPELINE SUMMARY")
    log.info("=" * 60)
    log.info(f"File            : {meta.get('filename')}")
    log.info(f"Feed date       : {meta.get('feed_date')}")
    log.info(f"Classification  : {meta.get('classification')}")
    log.info(f"Normal inserted : {norm.get('inserted', 0)}")
    log.info(f"Backfill ins    : {bf.get('inserted', 0)}  skipped={bf.get('skipped',0)}")
    log.info(f"Amendments      : {amd.get('amended_count', 0)}  "
             f"escalated={len(amd.get('escalations',[]))}")
    log.info(f"Audit entries   : {audit.get('entries', 0)}")
    log.info(f"PBDW publish    : {pbdw.get('status','N/A')}  models={pbdw.get('models',0)}")
    log.info(f"IMDW publish    : {imdw.get('status','N/A')}  models={imdw.get('models',0)}")
    log.info("=" * 60)


# ── DAG ───────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="sei_file_watcher",
    description=(
        "Watches /opt/app_root/webfs/SEI/incoming/ — detects, classifies, "
        "and fully processes SEI feed files in date order"
    ),
    default_args=default_args,
    schedule="*/2 * * * *",   # poll every 2 minutes — sensor handles actual wait
    start_date=datetime(2025, 5, 1),
    catchup=False,
    max_active_runs=1,        # one file at a time — ensures date ordering
    tags=["sei", "file-watcher", "event-driven", "bbh-swp"],
    doc_md=__doc__,
) as dag:

    # ── Sensor ────────────────────────────────────────────────────────────────
    watch = SEIFolderSensor(
        task_id="watch_incoming_folder",
        poke_interval=30,
        timeout=7200,
        mode="poke",
    )

    # ── Parse ─────────────────────────────────────────────────────────────────
    parse = PythonOperator(
        task_id="parse_and_stage_file",
        python_callable=task_parse_and_stage,
    )

    # ── Branch ────────────────────────────────────────────────────────────────
    branch = BranchPythonOperator(
        task_id="branch_on_content",
        python_callable=task_branch_on_content,
    )

    # ── Handlers (parallel, independent) ─────────────────────────────────────
    proc_normal  = PythonOperator(
        task_id="process_normal_records",
        python_callable=task_process_normal,
    )
    proc_late    = PythonOperator(
        task_id="process_late_add_records",
        python_callable=task_process_late_add,
    )
    proc_amended = PythonOperator(
        task_id="process_amended_records",
        python_callable=task_process_amended,
    )
    empty_file   = PythonOperator(
        task_id="handle_empty_file",
        python_callable=task_handle_empty,
    )

    # ── Post-processing ───────────────────────────────────────────────────────
    audit = PythonOperator(
        task_id="write_audit_log",
        python_callable=task_write_audit_log,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    dbt_run = PythonOperator(
        task_id="dbt_targeted_run",
        python_callable=task_dbt_run,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Publish (parallel, independent failure) ───────────────────────────────
    pub_pbdw = PythonOperator(
        task_id="publish_to_pbdw",
        python_callable=task_publish_pbdw,
    )
    pub_imdw = PythonOperator(
        task_id="publish_to_imdw",
        python_callable=task_publish_imdw,
    )

    # ── Summary ───────────────────────────────────────────────────────────────
    summary = PythonOperator(
        task_id="pipeline_summary",
        python_callable=task_pipeline_summary,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── File lifecycle ────────────────────────────────────────────────────────
    move_ok   = PythonOperator(
        task_id="move_to_processed",
        python_callable=task_move_to_processed,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    move_fail = PythonOperator(
        task_id="move_to_failed",
        python_callable=task_move_to_failed,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    #
    #  watch → parse → branch ──► process_normal  ──┐
    #                        └──► process_late_add ──┤
    #                        └──► process_amended  ──┤
    #                        └──► handle_empty     ──┘
    #                                               │ (NONE_FAILED_MIN_ONE_SUCCESS)
    #                                          write_audit_log
    #                                               │
    #                                         dbt_targeted_run
    #                                               │
    #                                    ┌──────────┴──────────┐
    #                                    ▼                     ▼
    #                               publish_pbdw         publish_imdw
    #                                    └──────────┬──────────┘
    #                                               ▼ (ALL_DONE)
    #                                         pipeline_summary
    #                                               │
    #                              ┌────────────────┴────────────────┐
    #                              ▼                                 ▼
    #                       move_to_processed (ALL_SUCCESS)   move_to_failed (ONE_FAILED)
    #                              └────────────────┬────────────────┘
    #                                              end

    watch >> parse >> branch
    branch >> [proc_normal, proc_late, proc_amended, empty_file]
    [proc_normal, proc_late, proc_amended, empty_file] >> audit
    audit >> dbt_run >> [pub_pbdw, pub_imdw] >> summary
    summary >> [move_ok, move_fail] >> end
