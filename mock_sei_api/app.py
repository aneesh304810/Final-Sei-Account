"""
Mock SEI Accounting API - Demo Scenario
Mimics SEI SWP accounting endpoints with realistic responses and error injection
"""

import json
import random
import time
import uuid
from datetime import datetime, timedelta
from flask import Flask, request, jsonify, abort
from functools import wraps

app = Flask(__name__)

# ── Simulated error injection state ─────────────────────────────────────────
_call_counter = {}          # endpoint → call count (for transient error injection)
_circuit_open = {}          # endpoint → True if forced circuit open

# ── Sample data ─────────────────────────────────────────────────────────────
ACCOUNTS = {
    "ACC001": {"name": "Capital Growth Fund I", "currency": "USD", "status": "ACTIVE"},
    "ACC002": {"name": "Strategic Wealth Fund II", "currency": "USD", "status": "ACTIVE"},
    "ACC003": {"name": "BBH Balanced Portfolio", "currency": "USD", "status": "SUSPENDED"},
}

TRANSACTIONS = {
    "ACC001": [
        {"tx_id": "TX10001", "date": "2025-05-01", "type": "BUY",  "security": "AAPL",  "units": 500,   "price": 178.25, "amount": 89125.00,  "status": "SETTLED"},
        {"tx_id": "TX10002", "date": "2025-05-03", "type": "SELL", "security": "MSFT",  "units": 200,   "price": 415.50, "amount": 83100.00,  "status": "SETTLED"},
        {"tx_id": "TX10003", "date": "2025-05-07", "type": "DIV",  "security": "JNJ",   "units": 0,     "price": 0,      "amount": 1250.00,   "status": "PENDING"},
        {"tx_id": "TX10004", "date": "2025-05-10", "type": "BUY",  "security": "GOOGL", "units": 50,    "price": 175.80, "amount": 8790.00,   "status": "SETTLED"},
        {"tx_id": "TX10005", "date": "2025-05-15", "type": "FEE",  "security": "CASH",  "units": 0,     "price": 0,      "amount": -350.00,   "status": "SETTLED"},
    ],
    "ACC002": [
        {"tx_id": "TX20001", "date": "2025-05-02", "type": "BUY",  "security": "BRK.B", "units": 300,   "price": 395.10, "amount": 118530.00, "status": "SETTLED"},
        {"tx_id": "TX20002", "date": "2025-05-08", "type": "BUY",  "security": "VTI",   "units": 1000,  "price": 245.30, "amount": 245300.00, "status": "SETTLED"},
        {"tx_id": "TX20003", "date": "2025-05-12", "type": "SELL", "security": "BRK.B", "units": 100,   "price": 398.00, "amount": 39800.00,  "status": "FAILED",  "error_code": "PRICE_STALE"},
    ],
    "ACC003": [
        {"tx_id": "TX30001", "date": "2025-05-01", "type": "BUY",  "security": "SPY",   "units": 200,   "price": 520.00, "amount": 104000.00, "status": "BLOCKED", "error_code": "ACCOUNT_SUSPENDED"},
    ],
}

NAV_DATA = {
    "ACC001": {"nav": 4250000.00, "nav_date": "2025-05-15", "benchmark": "S&P500", "ytd_return": 8.42},
    "ACC002": {"nav": 8100000.00, "nav_date": "2025-05-15", "benchmark": "MSCI World", "ytd_return": 6.18},
    "ACC003": {"nav": None,       "nav_date": None,          "benchmark": "MSCI World", "ytd_return": None},
}

ERROR_CATALOG = {
    "PRICE_STALE":        {"severity": "WARN",  "category": "DATA_QUALITY",   "auto_fixable": True,  "description": "Security price is older than tolerance threshold", "fix_action": "REFRESH_PRICE_FEED"},
    "ACCOUNT_SUSPENDED":  {"severity": "ERROR", "category": "COMPLIANCE",     "auto_fixable": False, "description": "Account is suspended pending compliance review", "fix_action": "MANUAL_REVIEW_REQUIRED"},
    "MISSING_CUSIP":      {"severity": "WARN",  "category": "DATA_QUALITY",   "auto_fixable": True,  "description": "CUSIP identifier missing for security", "fix_action": "LOOKUP_SECURITY_MASTER"},
    "NAV_CALCULATION":    {"severity": "ERROR", "category": "CALCULATION",    "auto_fixable": False, "description": "NAV calculation failed due to missing prices", "fix_action": "ESCALATE_TO_ACCOUNTING"},
    "RATE_LIMIT":         {"severity": "TRANSIENT", "category": "INFRA",      "auto_fixable": True,  "description": "API rate limit exceeded", "fix_action": "EXPONENTIAL_BACKOFF"},
    "DEPENDENCY_TIMEOUT": {"severity": "TRANSIENT", "category": "INFRA",      "auto_fixable": True,  "description": "Upstream dependency timed out", "fix_action": "RETRY_WITH_BACKOFF"},
    "SCHEMA_MISMATCH":    {"severity": "CRITICAL","category": "DATA_CONTRACT", "auto_fixable": False, "description": "Response schema does not match expected contract", "fix_action": "HALT_PIPELINE_ALERT_ONCALL"},
}

# ── Auth decorator ────────────────────────────────────────────────────────────
def require_api_key(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        key = request.headers.get("X-API-Key")
        if key not in ("demo-key-bbh-001", "demo-key-bbh-002"):
            return jsonify({"error": "UNAUTHORIZED", "message": "Invalid API key"}), 401
        return f(*args, **kwargs)
    return decorated

def inject_transient_error(endpoint, fail_on_call=3, recover_after=4):
    """Simulate transient errors on specific call numbers for demo"""
    _call_counter[endpoint] = _call_counter.get(endpoint, 0) + 1
    n = _call_counter[endpoint]
    if n == fail_on_call:
        return True, {"error": "RATE_LIMIT", "retry_after": 2, "call_number": n}
    return False, None

# ── Endpoints ─────────────────────────────────────────────────────────────────

@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "UP", "version": "1.0.0-demo", "timestamp": datetime.utcnow().isoformat()})

@app.route("/v1/accounts", methods=["GET"])
@require_api_key
def list_accounts():
    """List all accessible accounts"""
    time.sleep(0.1)
    return jsonify({
        "accounts": [{"account_id": k, **v} for k, v in ACCOUNTS.items()],
        "total": len(ACCOUNTS),
        "request_id": str(uuid.uuid4()),
        "timestamp": datetime.utcnow().isoformat(),
    })

@app.route("/v1/accounts/<account_id>", methods=["GET"])
@require_api_key
def get_account(account_id):
    """Get single account with error injection for suspended"""
    if account_id not in ACCOUNTS:
        return jsonify({"error": "NOT_FOUND", "message": f"Account {account_id} not found"}), 404
    acct = ACCOUNTS[account_id]
    resp = {"account_id": account_id, **acct, "request_id": str(uuid.uuid4())}
    if acct["status"] == "SUSPENDED":
        resp["warnings"] = [{"code": "ACCOUNT_SUSPENDED", **ERROR_CATALOG["ACCOUNT_SUSPENDED"]}]
    return jsonify(resp)

@app.route("/v1/accounts/<account_id>/transactions", methods=["GET"])
@require_api_key
def get_transactions(account_id):
    """
    Get transactions — injects transient rate-limit on 3rd call to ACC001
    to demo retry logic
    """
    if account_id not in TRANSACTIONS:
        return jsonify({"error": "NOT_FOUND", "message": f"Account {account_id} not found"}), 404

    # Transient error injection for demo
    if account_id == "ACC001":
        failed, err = inject_transient_error(f"transactions_{account_id}")
        if failed:
            return jsonify({
                "error": err["error"],
                "message": ERROR_CATALOG["RATE_LIMIT"]["description"],
                "retry_after_seconds": err["retry_after"],
                "request_id": str(uuid.uuid4()),
            }), 429

    txns = TRANSACTIONS[account_id]
    failed_txns = [t for t in txns if t.get("status") in ("FAILED", "BLOCKED")]

    return jsonify({
        "account_id": account_id,
        "transactions": txns,
        "summary": {
            "total": len(txns),
            "settled": sum(1 for t in txns if t["status"] == "SETTLED"),
            "pending": sum(1 for t in txns if t["status"] == "PENDING"),
            "failed": len(failed_txns),
        },
        "errors": [
            {"tx_id": t["tx_id"], "error_code": t.get("error_code"), **ERROR_CATALOG.get(t.get("error_code", ""), {})}
            for t in failed_txns if t.get("error_code")
        ],
        "request_id": str(uuid.uuid4()),
        "timestamp": datetime.utcnow().isoformat(),
    })

@app.route("/v1/accounts/<account_id>/nav", methods=["GET"])
@require_api_key
def get_nav(account_id):
    """NAV endpoint - returns error details for suspended account"""
    if account_id not in NAV_DATA:
        return jsonify({"error": "NOT_FOUND"}), 404
    nav = NAV_DATA[account_id]
    if nav["nav"] is None:
        return jsonify({
            "account_id": account_id,
            "nav": None,
            "error": "NAV_CALCULATION",
            "error_detail": ERROR_CATALOG["NAV_CALCULATION"],
            "request_id": str(uuid.uuid4()),
        }), 422
    return jsonify({"account_id": account_id, **nav, "request_id": str(uuid.uuid4())})

@app.route("/v1/errors/<error_code>", methods=["GET"])
@require_api_key
def get_error_detail(error_code):
    """Error catalog lookup — called by Airflow error handler"""
    if error_code not in ERROR_CATALOG:
        return jsonify({"error": "UNKNOWN_ERROR_CODE", "message": f"{error_code} not in catalog"}), 404
    return jsonify({
        "error_code": error_code,
        **ERROR_CATALOG[error_code],
        "request_id": str(uuid.uuid4()),
    })

@app.route("/v1/errors/<error_code>/fix", methods=["POST"])
@require_api_key
def apply_auto_fix(error_code):
    """Attempt auto-remediation for fixable errors"""
    if error_code not in ERROR_CATALOG:
        return jsonify({"error": "UNKNOWN_ERROR_CODE"}), 404
    err = ERROR_CATALOG[error_code]
    if not err["auto_fixable"]:
        return jsonify({
            "error_code": error_code,
            "fix_applied": False,
            "reason": "Error requires manual intervention",
            "escalation_required": True,
            "fix_action": err["fix_action"],
        }), 409
    # Simulate fix
    time.sleep(0.3)
    return jsonify({
        "error_code": error_code,
        "fix_applied": True,
        "fix_action": err["fix_action"],
        "fix_id": str(uuid.uuid4()),
        "message": f"Auto-remediation '{err['fix_action']}' applied successfully",
        "timestamp": datetime.utcnow().isoformat(),
    })

@app.route("/v1/pipeline/validate", methods=["POST"])
@require_api_key
def validate_pipeline_data():
    """Validate extracted data before dbt transformation"""
    payload = request.get_json(silent=True) or {}
    account_ids = payload.get("account_ids", [])
    issues = []
    for aid in account_ids:
        if aid == "ACC003":
            issues.append({"account_id": aid, "issue": "ACCOUNT_SUSPENDED", "severity": "ERROR"})
        txns = TRANSACTIONS.get(aid, [])
        for t in txns:
            if t.get("error_code") == "PRICE_STALE":
                issues.append({"account_id": aid, "tx_id": t["tx_id"], "issue": "PRICE_STALE", "severity": "WARN"})
    return jsonify({
        "valid": len([i for i in issues if i["severity"] == "ERROR"]) == 0,
        "issues": issues,
        "accounts_checked": len(account_ids),
        "request_id": str(uuid.uuid4()),
    })

@app.route("/v1/alerts", methods=["POST"])
@require_api_key
def post_alert():
    """Alert endpoint — called when errors can't be auto-fixed"""
    payload = request.get_json(silent=True) or {}
    print(f"🚨 ALERT RECEIVED: {json.dumps(payload, indent=2)}")
    return jsonify({
        "alert_id": str(uuid.uuid4()),
        "status": "ACKNOWLEDGED",
        "message": "Alert routed to on-call team",
        "timestamp": datetime.utcnow().isoformat(),
    })

if __name__ == "__main__":
    print("🚀 Mock SEI API running on :5001")
    app.run(host="0.0.0.0", port=5001, debug=False)
