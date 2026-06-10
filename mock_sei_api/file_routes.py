"""
Additional mock SEI API routes for file ingestion scenarios.
Append these routes to mock_sei_api/app.py
OR run this as a separate extension module.
"""

# ── Add to ERROR_CATALOG in app.py ────────────────────────────────────────────
FILE_ERROR_ADDITIONS = {
    "SLA_BREACH": {
        "severity":    "WARN",
        "category":    "OPERATIONS",
        "auto_fixable": False,
        "description": "Daily feed file not received by SLA deadline",
        "fix_action":  "NOTIFY_SEI_OPS_AND_WAIT",
    },
    "MATERIAL_AMENDMENT": {
        "severity":    "ERROR",
        "category":    "DATA_INTEGRITY",
        "auto_fixable": False,
        "description": "Corrective feed contains material change >1% of NAV",
        "fix_action":  "OPS_SIGN_OFF_REQUIRED",
    },
    "LATE_ADD_DUPLICATE": {
        "severity":    "WARN",
        "category":    "DATA_QUALITY",
        "auto_fixable": True,
        "description": "Late-add record already exists in target partition",
        "fix_action":  "SKIP_DUPLICATE",
    },
    "SCHEMA_VERSION_MISMATCH": {
        "severity":    "CRITICAL",
        "category":    "DATA_CONTRACT",
        "auto_fixable": False,
        "description": "Feed file schema version does not match expected contract",
        "fix_action":  "HALT_PIPELINE_ALERT_ONCALL",
    },
}

# ── Corrective feed manifest endpoint ─────────────────────────────────────────
CORRECTION_MANIFESTS = {
    "2025-05-15": {
        "manifest_id":   "MFT-2025-05-15-001",
        "feed_date":     "2025-05-15",
        "generated_at":  "2025-05-16T06:30:00Z",
        "authorized_by": "BBH_OPS_LEAD",
        "reason":        "Client submitted corrective feed for May 15 data",
        "corrections": [
            {
                "tx_id":        "TX10003",
                "account_id":   "ACC001",
                "field":        "amount_usd",
                "original":     1250.00,
                "corrected":    1875.00,
                "pct_change":   50.0,
                "material":     True,
                "reason":       "INCORRECT_DIVIDEND_AMOUNT",
            },
            {
                "tx_id":        "TX20003",
                "account_id":   "ACC002",
                "field":        "status",
                "original":     "FAILED",
                "corrected":    "SETTLED",
                "pct_change":   None,
                "material":     False,
                "reason":       "PRICE_CORRECTED_BY_COUNTERPARTY",
            },
        ],
        "late_adds": [
            {"tx_id": "TX10003B", "account_id": "ACC001", "original_date": "2025-05-03", "reason": "OMITTED_FROM_ORIGINAL_FEED"},
            {"tx_id": "TX20005B", "account_id": "ACC002", "original_date": "2025-05-07", "reason": "SYSTEM_ERROR_IN_ORIGINAL_RUN"},
        ],
    }
}


def register_file_routes(app):
    """Call this from app.py: register_file_routes(app)"""
    import uuid
    from flask import request, jsonify
    from datetime import datetime
    from functools import wraps

    def require_api_key(f):
        @wraps(f)
        def decorated(*args, **kwargs):
            key = request.headers.get("X-API-Key")
            if key not in ("demo-key-bbh-001", "demo-key-bbh-002"):
                return jsonify({"error": "UNAUTHORIZED"}), 401
            return f(*args, **kwargs)
        return decorated

    @app.route("/v1/feeds/status", methods=["GET"])
    @require_api_key
    def feed_status():
        """Check if today's feed has been delivered"""
        feed_date = request.args.get("date", datetime.utcnow().strftime("%Y-%m-%d"))
        hour = datetime.utcnow().hour
        # Simulate: file arrives at 08:30 UTC
        delivered = hour >= 8
        return jsonify({
            "feed_date":   feed_date,
            "expected_by": f"{feed_date}T08:00:00Z",
            "delivered":   delivered,
            "delivered_at": f"{feed_date}T08:32:11Z" if delivered else None,
            "file_name":   f"sei_daily_feed_{feed_date.replace('-','')}.csv" if delivered else None,
            "sla_status":  "ON_TIME" if delivered else "PENDING",
            "request_id":  str(uuid.uuid4()),
        })

    @app.route("/v1/feeds/corrections/<feed_date>", methods=["GET"])
    @require_api_key
    def get_correction_manifest(feed_date):
        """Get the correction manifest for a given feed date"""
        manifest = CORRECTION_MANIFESTS.get(feed_date)
        if not manifest:
            return jsonify({
                "error":      "NO_CORRECTIONS",
                "message":    f"No correction manifest found for {feed_date}",
                "feed_date":  feed_date,
            }), 404
        return jsonify({**manifest, "request_id": str(uuid.uuid4())})

    @app.route("/v1/feeds/corrections/<feed_date>/acknowledge", methods=["POST"])
    @require_api_key
    def acknowledge_corrections(feed_date):
        """BBH ops acknowledges receipt of correction manifest"""
        payload = request.get_json(silent=True) or {}
        return jsonify({
            "manifest_id":   f"MFT-{feed_date}-001",
            "acknowledged":  True,
            "acknowledged_by": payload.get("acknowledged_by", "SYSTEM"),
            "acknowledged_at": datetime.utcnow().isoformat(),
            "next_step":     "Pipeline will apply SCD2 corrections and notify ops",
            "request_id":    str(uuid.uuid4()),
        })

    @app.route("/v1/audit/corrections", methods=["GET"])
    @require_api_key
    def get_audit_log():
        """Retrieve audit trail of all corrections applied"""
        account_id = request.args.get("account_id")
        entries = [
            {
                "audit_id":        "AUD-001",
                "tx_id":           "TX10003",
                "account_id":      "ACC001",
                "correction_date": "2025-05-16",
                "reason":          "INCORRECT_DIVIDEND_AMOUNT",
                "authorized_by":   "BBH_OPS_LEAD",
                "original":        {"amount_usd": 1250.00, "status": "PENDING"},
                "corrected":       {"amount_usd": 1875.00, "status": "SETTLED"},
                "scd2_action":     "EXPIRE_AND_INSERT",
                "is_material":     True,
            },
            {
                "audit_id":        "AUD-002",
                "tx_id":           "TX20003",
                "account_id":      "ACC002",
                "correction_date": "2025-05-16",
                "reason":          "PRICE_CORRECTED_BY_COUNTERPARTY",
                "authorized_by":   "BBH_OPS_LEAD",
                "original":        {"amount_usd": 39800.00, "status": "FAILED"},
                "corrected":       {"amount_usd": 39800.00, "status": "SETTLED"},
                "scd2_action":     "EXPIRE_AND_INSERT",
                "is_material":     False,
            },
        ]
        if account_id:
            entries = [e for e in entries if e["account_id"] == account_id]
        return jsonify({
            "entries":    entries,
            "total":      len(entries),
            "request_id": str(uuid.uuid4()),
        })
