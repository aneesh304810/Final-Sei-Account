"""
DAG: sei_accounting_transform
─────────────────────────────────────────────────────────────────────────────
Airflow 3.2.1 compatible — ODH VSCode image

End-to-end SEI → BBH accounting transformation demo covering:

  [Extract]                [Validate]           [Transform]              [Load]
  fetch_accounts ──┐
  fetch_txns     ──┤──► validate_data ──► dbt_run_bronze ──► dbt_run_silver ──► dbt_run_gold ──► load_summary
  fetch_nav      ──┘         │
                             └──► error_handler ──► auto_fix or alert

Error handling:
  - Transient (429/5xx) → Exponential backoff + circuit breaker
  - Data quality WARN   → Auto-fix via SEI API, continue
  - Compliance ERROR    → Alert + skip account, continue others
  - CRITICAL            → Alert + halt pipeline
"""

from __future__ import annotations

import logging
import sys
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List

# ── Airflow 3.2.1 imports ─────────────────────────────────────────────────────
from airflow.sdk import DAG, task
from airflow.providers.standard.operators.python import (
    PythonOperator,
    BranchPythonOperator,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowFailException

# ── Path: DAGs folder is /opt/airflow/dags in ODH image ──────────────────────
# sei_client lives at /opt/airflow/dags/sei_accounting_demo/sei_client/
_DEMO_ROOT = os.path.join(os.path.dirname(__file__), "sei_accounting_demo")
if _DEMO_ROOT not in sys.path:
    sys.path.insert(0, os.path.dirname(__file__))  # dags/ root also works

from sei_accounting_demo.sei_client.client import (
    fetch_accounts,
    fetch_transactions,
    fetch_nav,
    validate_data,
    classify_and_handle_error,
    ErrorAction,
)

log = logging.getLogger("sei_dag")

TARGET_ACCOUNTS = ["ACC001", "ACC002", "ACC003"]

default_args = {
    "owner": "bbh-data-platform",
    "retries": 0,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
    "email_on_retry": False,
}


# ── Task callables ────────────────────────────────────────────────────────────

def task_fetch_accounts(**ctx) -> List[Dict]:
    result = fetch_accounts()
    if result.get("_error"):
        raise AirflowFailException(f"Failed to fetch accounts: {result}")
    accounts = result.get("accounts", [])
    log.info(f"Found {len(accounts)} accounts")
    ctx["ti"].xcom_push(key="accounts", value=accounts)
    return accounts


def task_fetch_transactions(**ctx) -> Dict:
    ti = ctx["ti"]
    all_txns, all_errors = {}, []
    for acct_id in TARGET_ACCOUNTS:
        result = fetch_transactions(acct_id)
        if result.get("_error"):
            all_errors.append({"account_id": acct_id, "error": result.get("_error_type")})
        else:
            all_txns[acct_id] = result.get("transactions", [])
            errs = result.get("errors", [])
            if errs:
                all_errors.extend([{**e, "account_id": acct_id} for e in errs])
    ti.xcom_push(key="transactions", value=all_txns)
    ti.xcom_push(key="transaction_errors", value=all_errors)
    return {"accounts_processed": len(all_txns), "errors": len(all_errors)}


def task_fetch_nav(**ctx) -> Dict:
    ti = ctx["ti"]
    nav_results = {}
    for acct_id in TARGET_ACCOUNTS:
        result = fetch_nav(acct_id)
        nav_results[acct_id] = result
        if result.get("_error") or result.get("error"):
            log.warning(f"NAV issue for {acct_id}: {result.get('error', result.get('_error_type'))}")
    ti.xcom_push(key="nav_results", value=nav_results)
    return nav_results


def task_validate_data(**ctx) -> Dict:
    ti = ctx["ti"]
    result = validate_data(TARGET_ACCOUNTS)
    if result.get("_error"):
        raise AirflowFailException(f"Validation endpoint failed: {result}")
    issues = result.get("issues", [])
    enriched = []
    for issue in issues:
        detail = classify_and_handle_error(
            error_code=issue["issue"],
            context={"account_id": issue.get("account_id"), "tx_id": issue.get("tx_id")},
        )
        enriched.append({**issue, "handling": detail})
        log.info(f"[{issue.get('severity')}] {issue.get('account_id')} → {issue.get('issue')} → action={detail['action']}")
    ti.xcom_push(key="validation_result", value={"valid": result.get("valid", True), "issues": enriched})
    return {"valid": result.get("valid"), "issue_count": len(issues)}


def task_branch_on_validation(**ctx) -> str:
    ti = ctx["ti"]
    vr = ti.xcom_pull(key="validation_result", task_ids="validate_data")
    halted = [i for i in vr.get("issues", []) if i.get("handling", {}).get("action") == ErrorAction.HALT]
    if halted:
        log.error(f"CRITICAL issues found — halting: {[h['issue'] for h in halted]}")
        return "halt_pipeline"
    return "dbt_run_bronze"


def task_dbt_bronze(**ctx) -> Dict:
    ti = ctx["ti"]
    txns = ti.xcom_pull(key="transactions", task_ids="fetch_transactions")
    models = ["bronze_sei_transactions", "bronze_sei_nav", "bronze_sei_accounts"]
    for m in models:
        log.info(f"dbt run --select {m}")
    summary = {
        "models": models,
        "rows_ingested": sum(len(v) for v in txns.values()),
        "status": "SUCCESS",
    }
    ti.xcom_push(key="bronze_summary", value=summary)
    return summary


def task_dbt_silver(**ctx) -> Dict:
    ti = ctx["ti"]
    txns = ti.xcom_pull(key="transactions", task_ids="fetch_transactions")
    settled = sum(1 for acct in txns.values() for t in acct if t["status"] == "SETTLED")
    excluded = sum(1 for acct in txns.values() for t in acct if t["status"] != "SETTLED")
    models = ["silver_transactions_conformed", "silver_account_dim_scd2", "silver_security_master", "silver_nav_history"]
    for m in models:
        log.info(f"dbt run --select {m}")
    summary = {"models": models, "rows_settled": settled, "rows_excluded": excluded, "status": "SUCCESS"}
    ti.xcom_push(key="silver_summary", value=summary)
    return summary


def task_dbt_gold(**ctx) -> Dict:
    ti = ctx["ti"]
    nav = ti.xcom_pull(key="nav_results", task_ids="fetch_nav")
    models = ["gold_portfolio_performance", "gold_accounting_journal", "gold_sei_bbh_custom_view"]
    for m in models:
        log.info(f"dbt run --select {m}")
    portfolio = [
        {"account_id": aid, "nav": nav.get(aid, {}).get("nav"), "ytd_return_pct": nav.get(aid, {}).get("ytd_return")}
        for aid in ["ACC001", "ACC002"]
    ]
    summary = {"models": models, "portfolio_accounts": portfolio, "excluded_accounts": ["ACC003"], "status": "SUCCESS"}
    ti.xcom_push(key="gold_summary", value=summary)
    return summary


def task_load_summary(**ctx) -> None:
    ti = ctx["ti"]
    bronze = ti.xcom_pull(key="bronze_summary",    task_ids="dbt_run_bronze") or {}
    silver = ti.xcom_pull(key="silver_summary",    task_ids="dbt_run_silver") or {}
    gold   = ti.xcom_pull(key="gold_summary",      task_ids="dbt_run_gold")   or {}
    vr     = ti.xcom_pull(key="validation_result", task_ids="validate_data")  or {}
    tx_err = ti.xcom_pull(key="transaction_errors", task_ids="fetch_transactions") or []
    log.info("=" * 60)
    log.info("SEI ACCOUNTING PIPELINE — RUN SUMMARY")
    log.info(f"Bronze rows ingested  : {bronze.get('rows_ingested', 0)}")
    log.info(f"Silver rows conformed : {silver.get('rows_settled', 0)}")
    log.info(f"Silver rows excluded  : {silver.get('rows_excluded', 0)}")
    log.info(f"Gold accounts         : {len(gold.get('portfolio_accounts', []))}")
    log.info(f"Gold excluded         : {gold.get('excluded_accounts', [])}")
    log.info(f"Validation issues     : {len(vr.get('issues', []))}")
    log.info(f"Transaction errors    : {len(tx_err)}")
    for issue in vr.get("issues", []):
        h = issue.get("handling", {})
        log.info(f"  [{h.get('action')}] {issue.get('account_id')} / {issue.get('issue')} → {h.get('outcome')}")
    log.info("=" * 60)


def task_halt_pipeline(**ctx) -> None:
    ti = ctx["ti"]
    vr = ti.xcom_pull(key="validation_result", task_ids="validate_data") or {}
    critical = [i for i in vr.get("issues", []) if i.get("handling", {}).get("action") == ErrorAction.HALT]
    raise AirflowFailException(f"Pipeline halted — CRITICAL: {[c['issue'] for c in critical]}")


# ── DAG ───────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="sei_accounting_transform",
    description="SEI -> BBH accounting transformation with advanced error handling (Airflow 3.2.1)",
    default_args=default_args,
    schedule="0 6 * * 1-5",
    start_date=datetime(2025, 5, 1),
    catchup=False,
    max_active_runs=1,
    tags=["sei", "accounting", "bbh-swp", "medallion"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    fetch_accts = PythonOperator(task_id="fetch_accounts",    python_callable=task_fetch_accounts)
    fetch_txns  = PythonOperator(task_id="fetch_transactions",python_callable=task_fetch_transactions)
    fetch_navs  = PythonOperator(task_id="fetch_nav",         python_callable=task_fetch_nav)
    validate    = PythonOperator(task_id="validate_data",     python_callable=task_validate_data)

    branch = BranchPythonOperator(task_id="branch_on_validation", python_callable=task_branch_on_validation)
    halt   = PythonOperator(task_id="halt_pipeline",    python_callable=task_halt_pipeline)

    dbt_bronze = PythonOperator(task_id="dbt_run_bronze", python_callable=task_dbt_bronze)
    dbt_silver = PythonOperator(task_id="dbt_run_silver", python_callable=task_dbt_silver)
    dbt_gold   = PythonOperator(task_id="dbt_run_gold",   python_callable=task_dbt_gold)

    load_summary = PythonOperator(
        task_id="load_summary",
        python_callable=task_load_summary,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    start >> [fetch_accts, fetch_txns, fetch_navs] >> validate >> branch
    branch >> [halt, dbt_bronze]
    dbt_bronze >> dbt_silver >> dbt_gold >> load_summary
    [halt, load_summary] >> end
