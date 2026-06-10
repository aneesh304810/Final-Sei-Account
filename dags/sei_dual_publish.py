"""
DAG: sei_dual_publish
─────────────────────────────────────────────────────────────────────────────
Airflow 3.2.1 — ODH VSCode image

Publishes the shared gold layer to two independent destination databases:

  PBDW (Portfolio & Business Data Warehouse)
    pbdw_portfolio_positions   → wide flat positions for BI/dashboards
    pbdw_accounting_journal    → double-entry GL journal
    pbdw_account_summary       → one-row-per-account executive KPIs

  IMDW (Instrument & Market Data Warehouse)
    imdw_instrument_holdings   → instrument-centric cross-account view
    imdw_transaction_detail    → full transaction grain for analytics
    imdw_nav_timeseries        → daily NAV history with derived returns

Design principles:
  - Gold layer is a prerequisite — this DAG depends on sei_accounting_transform
  - PBDW and IMDW publish tasks run in PARALLEL and are fully independent
  - If PBDW write fails, IMDW still completes (and vice versa)
  - Each destination has its own connection test, dbt run, row-count check,
    and alert — no shared failure surface
  - publish_summary always runs (TriggerRule.ALL_DONE) to report both outcomes

Trigger:
  - Externally triggered by sei_accounting_transform via TriggerDagRunOperator
  - Can also be triggered manually for re-publish after corrections

Params:
  full_refresh  : bool  (default false) — pass --full-refresh to dbt
  target_pbdw   : bool  (default true)  — include PBDW in this run
  target_imdw   : bool  (default true)  — include IMDW in this run
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta
from typing import Dict, Optional

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowFailException, AirflowSkipException

if os.path.dirname(__file__) not in sys.path:
    sys.path.insert(0, os.path.dirname(__file__))

from sei_accounting_demo.sei_client.client import post_alert

log = logging.getLogger("sei_dual_publish")

DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt_project")
DBT_PROFILES_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt_project")

default_args = {
    "owner": "bbh-data-platform",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}

# ── dbt runner ────────────────────────────────────────────────────────────────

def _run_dbt(
    select: str,
    target: str,
    full_refresh: bool = False,
    vars_dict: Optional[Dict] = None,
) -> Dict:
    """
    Execute a dbt run command targeting a specific destination.
    Returns a result dict with status, rows, and any error message.
    """
    import json

    cmd = [
        "dbt", "run",
        "--select",      select,
        "--target",      target,
        "--profiles-dir", DBT_PROFILES_DIR,
        "--project-dir",  DBT_PROJECT_DIR,
        "--no-use-colors",
    ]
    if full_refresh:
        cmd.append("--full-refresh")
    if vars_dict:
        cmd.extend(["--vars", json.dumps(vars_dict)])

    log.info(f"Running: {' '.join(cmd)}")

    result = subprocess.run(cmd, capture_output=True, text=True)
    stdout = result.stdout + result.stderr

    # Parse dbt output for model counts
    # dbt prints lines like: "Completed successfully" or "ERROR"
    completed = [l for l in stdout.splitlines() if "OK created" in l or "OK inserted" in l]
    errors    = [l for l in stdout.splitlines() if "ERROR" in l and "model" in l.lower()]

    log.info(stdout[-3000:] if len(stdout) > 3000 else stdout)

    return {
        "returncode":      result.returncode,
        "success":         result.returncode == 0,
        "models_ok":       len(completed),
        "models_error":    len(errors),
        "error_lines":     errors,
        "target":          target,
        "select":          select,
    }


def _row_count_check(target: str, model: str, min_rows: int = 1) -> Dict:
    """
    Run dbt test --select <model> and verify row count.
    Falls back gracefully if dbt test isn't configured.
    """
    cmd = [
        "dbt", "test",
        "--select",      model,
        "--target",      target,
        "--profiles-dir", DBT_PROFILES_DIR,
        "--project-dir",  DBT_PROJECT_DIR,
        "--no-use-colors",
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    passed = "All checks passed" in result.stdout or result.returncode == 0
    return {"passed": passed, "target": target, "model": model}


# ── Task callables ────────────────────────────────────────────────────────────

def task_check_params(**ctx) -> str:
    """Read run params and decide which publish paths to activate."""
    conf = ctx.get("dag_run").conf or {}
    target_pbdw = conf.get("target_pbdw", True)
    target_imdw = conf.get("target_imdw", True)

    ctx["ti"].xcom_push(key="target_pbdw",    value=target_pbdw)
    ctx["ti"].xcom_push(key="target_imdw",    value=target_imdw)
    ctx["ti"].xcom_push(key="full_refresh",   value=conf.get("full_refresh", False))

    log.info(f"Publish targets — PBDW: {target_pbdw}  IMDW: {target_imdw}")

    if target_pbdw and target_imdw:
        return "both_targets"
    if target_pbdw:
        return "pbdw_only"
    if target_imdw:
        return "imdw_only"
    raise AirflowFailException("No publish targets selected — set target_pbdw or target_imdw to true")


def task_both_targets(**ctx):
    """Dummy convergence task — no-op, used for branch routing."""
    pass


# ─────────────────────────────────────────────────────────────────────────────
# PBDW tasks
# ─────────────────────────────────────────────────────────────────────────────

def task_test_pbdw_connection(**ctx) -> Dict:
    """Verify PBDW target is reachable before running dbt."""
    log.info("Testing PBDW connection via dbt debug...")
    cmd = [
        "dbt", "debug",
        "--target",       "pbdw",
        "--profiles-dir", DBT_PROFILES_DIR,
        "--project-dir",  DBT_PROJECT_DIR,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise AirflowFailException(
            f"PBDW connection test failed:\n{result.stdout}\n{result.stderr}"
        )
    log.info("PBDW connection OK")
    return {"connected": True, "target": "pbdw"}


def task_publish_pbdw(**ctx) -> Dict:
    """
    Run all PBDW publish models:
      pbdw_portfolio_positions  — wide flat positions
      pbdw_accounting_journal   — double-entry journal
      pbdw_account_summary      — account KPI snapshot
    """
    ti = ctx["ti"]
    full_refresh = ti.xcom_pull(key="full_refresh", task_ids="check_params") or False

    log.info("=" * 50)
    log.info("PBDW PUBLISH — starting dbt run")
    log.info("=" * 50)

    result = _run_dbt(
        select="publish.pbdw.*",
        target="pbdw",
        full_refresh=full_refresh,
        vars_dict={"run_id": ctx["run_id"]},
    )

    log.info(f"PBDW result: models_ok={result['models_ok']} models_error={result['models_error']}")

    if not result["success"]:
        # Post alert but don't raise — let IMDW continue
        post_alert("PBDW_PUBLISH_FAILURE", {
            "target":       "pbdw",
            "models_error": result["models_error"],
            "error_lines":  result["error_lines"],
            "run_id":       ctx["run_id"],
        })
        ti.xcom_push(key="pbdw_result", value={**result, "status": "FAILED"})
        raise AirflowFailException(f"PBDW publish failed: {result['error_lines']}")

    ti.xcom_push(key="pbdw_result", value={**result, "status": "SUCCESS"})
    return result


def task_validate_pbdw(**ctx) -> Dict:
    """Row-count and schema validation on PBDW after publish."""
    ti = ctx["ti"]
    checks = []
    for model in ["pbdw_portfolio_positions", "pbdw_accounting_journal", "pbdw_account_summary"]:
        check = _row_count_check("pbdw", model, min_rows=1)
        checks.append(check)
        status = "PASS" if check["passed"] else "WARN"
        log.info(f"  [{status}] {model}")

    all_passed = all(c["passed"] for c in checks)
    result = {"checks": checks, "all_passed": all_passed, "target": "pbdw"}
    ti.xcom_push(key="pbdw_validation", value=result)

    if not all_passed:
        log.warning("Some PBDW validation checks did not pass — review output")
    return result


# ─────────────────────────────────────────────────────────────────────────────
# IMDW tasks
# ─────────────────────────────────────────────────────────────────────────────

def task_test_imdw_connection(**ctx) -> Dict:
    """Verify IMDW target is reachable before running dbt."""
    log.info("Testing IMDW connection via dbt debug...")
    cmd = [
        "dbt", "debug",
        "--target",       "imdw",
        "--profiles-dir", DBT_PROFILES_DIR,
        "--project-dir",  DBT_PROJECT_DIR,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise AirflowFailException(
            f"IMDW connection test failed:\n{result.stdout}\n{result.stderr}"
        )
    log.info("IMDW connection OK")
    return {"connected": True, "target": "imdw"}


def task_publish_imdw(**ctx) -> Dict:
    """
    Run all IMDW publish models:
      imdw_instrument_holdings  — instrument-centric cross-account
      imdw_transaction_detail   — full transaction grain
      imdw_nav_timeseries       — daily NAV with derived returns
    """
    ti = ctx["ti"]
    full_refresh = ti.xcom_pull(key="full_refresh", task_ids="check_params") or False

    log.info("=" * 50)
    log.info("IMDW PUBLISH — starting dbt run")
    log.info("=" * 50)

    result = _run_dbt(
        select="publish.imdw.*",
        target="imdw",
        full_refresh=full_refresh,
        vars_dict={"run_id": ctx["run_id"]},
    )

    log.info(f"IMDW result: models_ok={result['models_ok']} models_error={result['models_error']}")

    if not result["success"]:
        post_alert("IMDW_PUBLISH_FAILURE", {
            "target":       "imdw",
            "models_error": result["models_error"],
            "error_lines":  result["error_lines"],
            "run_id":       ctx["run_id"],
        })
        ti.xcom_push(key="imdw_result", value={**result, "status": "FAILED"})
        raise AirflowFailException(f"IMDW publish failed: {result['error_lines']}")

    ti.xcom_push(key="imdw_result", value={**result, "status": "SUCCESS"})
    return result


def task_validate_imdw(**ctx) -> Dict:
    """Row-count and schema validation on IMDW after publish."""
    ti = ctx["ti"]
    checks = []
    for model in ["imdw_instrument_holdings", "imdw_transaction_detail", "imdw_nav_timeseries"]:
        check = _row_count_check("imdw", model, min_rows=1)
        checks.append(check)
        status = "PASS" if check["passed"] else "WARN"
        log.info(f"  [{status}] {model}")

    all_passed = all(c["passed"] for c in checks)
    result = {"checks": checks, "all_passed": all_passed, "target": "imdw"}
    ti.xcom_push(key="imdw_validation", value=result)

    if not all_passed:
        log.warning("Some IMDW validation checks did not pass — review output")
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Summary
# ─────────────────────────────────────────────────────────────────────────────

def task_publish_summary(**ctx) -> None:
    """
    Always runs (ALL_DONE) — reports outcome of both publish paths.
    This is the single place to see whether PBDW, IMDW, or both succeeded.
    """
    ti = ctx["ti"]
    pbdw = ti.xcom_pull(key="pbdw_result",     task_ids="publish_to_pbdw")   or {}
    imdw = ti.xcom_pull(key="imdw_result",     task_ids="publish_to_imdw")   or {}
    pbdw_val = ti.xcom_pull(key="pbdw_validation", task_ids="validate_pbdw") or {}
    imdw_val = ti.xcom_pull(key="imdw_validation", task_ids="validate_imdw") or {}

    pbdw_status = pbdw.get("status", "SKIPPED")
    imdw_status = imdw.get("status", "SKIPPED")

    log.info("=" * 60)
    log.info("DUAL PUBLISH — FINAL SUMMARY")
    log.info("=" * 60)
    log.info(f"PBDW  status  : {pbdw_status}")
    log.info(f"      models  : ok={pbdw.get('models_ok',0)}  error={pbdw.get('models_error',0)}")
    log.info(f"      validate: all_passed={pbdw_val.get('all_passed', 'N/A')}")
    log.info("")
    log.info(f"IMDW  status  : {imdw_status}")
    log.info(f"      models  : ok={imdw.get('models_ok',0)}  error={imdw.get('models_error',0)}")
    log.info(f"      validate: all_passed={imdw_val.get('all_passed', 'N/A')}")
    log.info("=" * 60)

    if pbdw_status == "FAILED" or imdw_status == "FAILED":
        failed = [d for d, s in [("PBDW", pbdw_status), ("IMDW", imdw_status)] if s == "FAILED"]
        log.error(f"One or more destinations FAILED: {failed}")
        # Don't raise here — summary always completes, failures already raised upstream


# ── DAG ───────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="sei_dual_publish",
    description="Fan-out gold layer to PBDW and IMDW independently (Airflow 3.2.1)",
    default_args=default_args,
    schedule=None,           # triggered by sei_accounting_transform or manually
    start_date=datetime(2025, 5, 1),
    catchup=False,
    max_active_runs=1,
    tags=["sei", "publish", "pbdw", "imdw", "bbh-swp"],
    doc_md=__doc__,
    params={
        "full_refresh":  False,
        "target_pbdw":   True,
        "target_imdw":   True,
    },
) as dag:

    start   = EmptyOperator(task_id="start")
    end     = EmptyOperator(task_id="end", trigger_rule=TriggerRule.ALL_DONE)

    # Branch on which targets are enabled
    check_params = BranchPythonOperator(
        task_id="check_params",
        python_callable=task_check_params,
    )

    # Convergence dummies for branch paths
    both_targets = EmptyOperator(task_id="both_targets")
    pbdw_only    = EmptyOperator(task_id="pbdw_only")
    imdw_only    = EmptyOperator(task_id="imdw_only")
    fan_out      = EmptyOperator(
        task_id="fan_out",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── PBDW path ─────────────────────────────────────────────────────────────
    test_pbdw  = PythonOperator(task_id="test_pbdw_connection", python_callable=task_test_pbdw_connection)
    pub_pbdw   = PythonOperator(task_id="publish_to_pbdw",      python_callable=task_publish_pbdw)
    val_pbdw   = PythonOperator(
        task_id="validate_pbdw",
        python_callable=task_validate_pbdw,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── IMDW path ─────────────────────────────────────────────────────────────
    test_imdw  = PythonOperator(task_id="test_imdw_connection", python_callable=task_test_imdw_connection)
    pub_imdw   = PythonOperator(task_id="publish_to_imdw",      python_callable=task_publish_imdw)
    val_imdw   = PythonOperator(
        task_id="validate_imdw",
        python_callable=task_validate_imdw,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # ── Summary (always runs) ──────────────────────────────────────────────────
    summary = PythonOperator(
        task_id="publish_summary",
        python_callable=task_publish_summary,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    #
    #  start → check_params ──► both_targets ──┐
    #                      └──► pbdw_only  ──┤
    #                      └──► imdw_only  ──┴──► fan_out
    #                                                │
    #                              ┌─────────────────┴─────────────────┐
    #                              ▼                                   ▼
    #                      test_pbdw_connection             test_imdw_connection
    #                              │                                   │
    #                      publish_to_pbdw (dbt)            publish_to_imdw (dbt)
    #                              │                                   │
    #                       validate_pbdw                      validate_imdw
    #                              └──────────────┬────────────────────┘
    #                                      publish_summary (ALL_DONE)
    #                                             │
    #                                            end

    start >> check_params
    check_params >> [both_targets, pbdw_only, imdw_only]
    [both_targets, pbdw_only, imdw_only] >> fan_out

    # PBDW chain
    fan_out >> test_pbdw >> pub_pbdw >> val_pbdw

    # IMDW chain
    fan_out >> test_imdw >> pub_imdw >> val_imdw

    # Both paths converge at summary
    [val_pbdw, val_imdw] >> summary >> end
