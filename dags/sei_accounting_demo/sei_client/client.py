"""
SEI API Client — Production-grade with:
  - Exponential backoff + jitter
  - Circuit breaker pattern
  - Error classification & auto-fix
  - Structured logging for Airflow
"""

import time
import random
import requests
import logging
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, List
from datetime import datetime
from enum import Enum

log = logging.getLogger("sei_api_client")

# ── Config ────────────────────────────────────────────────────────────────────
SEI_BASE_URL  = "http://localhost:5001"
SEI_API_KEY   = "demo-key-bbh-001"
HEADERS       = {"X-API-Key": SEI_API_KEY, "Content-Type": "application/json"}

MAX_RETRIES   = 4
BASE_DELAY    = 1.0       # seconds
MAX_DELAY     = 30.0
JITTER_FACTOR = 0.3

# Circuit breaker thresholds
CB_FAILURE_THRESHOLD = 3   # open after N consecutive failures
CB_RECOVERY_TIMEOUT  = 10  # seconds before half-open attempt


class ErrorSeverity(str, Enum):
    TRANSIENT = "TRANSIENT"
    WARN      = "WARN"
    ERROR     = "ERROR"
    CRITICAL  = "CRITICAL"

class CircuitState(str, Enum):
    CLOSED    = "CLOSED"    # normal
    OPEN      = "OPEN"      # blocking calls
    HALF_OPEN = "HALF_OPEN" # testing recovery

@dataclass
class CircuitBreaker:
    name: str
    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    last_failure_time: float = 0.0

    def record_success(self):
        self.failure_count = 0
        self.state = CircuitState.CLOSED

    def record_failure(self):
        self.failure_count += 1
        self.last_failure_time = time.time()
        if self.failure_count >= CB_FAILURE_THRESHOLD:
            self.state = CircuitState.OPEN
            log.warning(f"⚡ Circuit OPEN for {self.name} after {self.failure_count} failures")

    def can_attempt(self) -> bool:
        if self.state == CircuitState.CLOSED:
            return True
        if self.state == CircuitState.OPEN:
            if time.time() - self.last_failure_time > CB_RECOVERY_TIMEOUT:
                self.state = CircuitState.HALF_OPEN
                log.info(f"🔄 Circuit HALF-OPEN for {self.name}, testing recovery")
                return True
            return False
        return True  # HALF_OPEN allows one attempt


# Global circuit breakers per endpoint group
_circuit_breakers: Dict[str, CircuitBreaker] = {}

def get_circuit_breaker(name: str) -> CircuitBreaker:
    if name not in _circuit_breakers:
        _circuit_breakers[name] = CircuitBreaker(name=name)
    return _circuit_breakers[name]


# ── Core request with retry ────────────────────────────────────────────────────
def sei_request(
    method: str,
    path: str,
    cb_group: str = "default",
    payload: Optional[Dict] = None,
    retryable_codes: tuple = (429, 502, 503, 504),
) -> Dict[str, Any]:
    """
    Execute a SEI API request with:
      - Circuit breaker guard
      - Exponential backoff with jitter on transient errors
      - Structured error return (never raises on API errors)
    """
    cb = get_circuit_breaker(cb_group)
    url = f"{SEI_BASE_URL}{path}"

    for attempt in range(1, MAX_RETRIES + 1):
        # Circuit breaker check
        if not cb.can_attempt():
            log.error(f"🚫 Circuit OPEN for {cb_group}, skipping {url}")
            return {
                "_error": True,
                "_error_type": "CIRCUIT_OPEN",
                "_circuit": cb_group,
                "_message": f"Circuit breaker open for {cb_group}",
            }

        try:
            log.info(f"📡 [{attempt}/{MAX_RETRIES}] {method} {path}")
            t0 = time.time()

            resp = requests.request(
                method,
                url,
                headers=HEADERS,
                json=payload,
                timeout=10,
            )
            elapsed = round(time.time() - t0, 3)

            log.info(f"   ↳ HTTP {resp.status_code} in {elapsed}s")

            # Retryable error
            if resp.status_code in retryable_codes:
                retry_after = int(resp.headers.get("Retry-After", 0))
                delay = _backoff_delay(attempt, hint=retry_after)
                log.warning(f"   ↳ Transient {resp.status_code}, retry in {delay:.1f}s")
                cb.record_failure()
                time.sleep(delay)
                continue

            # Non-retryable HTTP error
            if not resp.ok:
                body = _safe_json(resp)
                cb.record_failure()
                return {
                    "_error": True,
                    "_error_type": body.get("error", "HTTP_ERROR"),
                    "_http_status": resp.status_code,
                    "_message": body.get("message", resp.text),
                    "_raw": body,
                }

            # Success
            cb.record_success()
            data = _safe_json(resp)
            data["_elapsed_s"] = elapsed
            return data

        except requests.exceptions.Timeout:
            log.warning(f"   ↳ Timeout on attempt {attempt}")
            cb.record_failure()
            time.sleep(_backoff_delay(attempt))
        except requests.exceptions.ConnectionError as e:
            log.warning(f"   ↳ Connection error: {e}")
            cb.record_failure()
            time.sleep(_backoff_delay(attempt))

    # All retries exhausted
    log.error(f"❌ All {MAX_RETRIES} attempts exhausted for {path}")
    return {
        "_error": True,
        "_error_type": "MAX_RETRIES_EXCEEDED",
        "_message": f"Failed after {MAX_RETRIES} attempts",
    }


def _backoff_delay(attempt: int, hint: int = 0) -> float:
    """Exponential backoff with jitter"""
    if hint > 0:
        return min(hint + random.uniform(0, 1), MAX_DELAY)
    base = BASE_DELAY * (2 ** (attempt - 1))
    jitter = base * JITTER_FACTOR * random.random()
    return min(base + jitter, MAX_DELAY)


def _safe_json(resp: requests.Response) -> Dict:
    try:
        return resp.json()
    except Exception:
        return {"_raw_text": resp.text}


# ── High-level API calls ───────────────────────────────────────────────────────

def fetch_accounts() -> Dict:
    return sei_request("GET", "/v1/accounts", cb_group="accounts")

def fetch_account(account_id: str) -> Dict:
    return sei_request("GET", f"/v1/accounts/{account_id}", cb_group="accounts")

def fetch_transactions(account_id: str) -> Dict:
    return sei_request("GET", f"/v1/accounts/{account_id}/transactions", cb_group="transactions")

def fetch_nav(account_id: str) -> Dict:
    return sei_request("GET", f"/v1/accounts/{account_id}/nav", cb_group="nav")

def fetch_error_detail(error_code: str) -> Dict:
    return sei_request("GET", f"/v1/errors/{error_code}", cb_group="errors")

def apply_auto_fix(error_code: str) -> Dict:
    return sei_request("POST", f"/v1/errors/{error_code}/fix", cb_group="errors")

def validate_data(account_ids: List[str]) -> Dict:
    return sei_request(
        "POST", "/v1/pipeline/validate",
        cb_group="validation",
        payload={"account_ids": account_ids},
    )

def post_alert(error_code: str, context: Dict) -> Dict:
    return sei_request(
        "POST", "/v1/alerts",
        cb_group="alerts",
        payload={
            "error_code": error_code,
            "context": context,
            "severity": "HIGH",
            "pipeline": "SEI_ACCOUNTING_TRANSFORM",
            "timestamp": datetime.utcnow().isoformat(),
        },
    )


# ── Error classification & orchestration ──────────────────────────────────────
class ErrorAction(str, Enum):
    RETRY       = "RETRY"
    AUTO_FIX    = "AUTO_FIX"
    ALERT       = "ALERT"
    SKIP        = "SKIP"
    HALT        = "HALT"

def classify_and_handle_error(
    error_code: str,
    context: Dict,
    account_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    1. Fetch error details from SEI catalog
    2. Classify severity → determine action
    3. Execute action: auto-fix, alert, halt
    Returns outcome dict for Airflow XCom push
    """
    log.info(f"🔍 Classifying error: {error_code}")
    detail = fetch_error_detail(error_code)

    if detail.get("_error"):
        log.error(f"Could not fetch error details: {detail}")
        return {"action": ErrorAction.ALERT, "outcome": "error_catalog_unavailable"}

    severity = detail.get("severity", "ERROR")
    auto_fixable = detail.get("auto_fixable", False)
    category = detail.get("category", "UNKNOWN")

    log.info(f"   Severity={severity}, AutoFixable={auto_fixable}, Category={category}")

    # Decision tree
    if severity == ErrorSeverity.TRANSIENT:
        return {"action": ErrorAction.RETRY, "detail": detail, "outcome": "will_retry"}

    if severity == ErrorSeverity.CRITICAL:
        alert_resp = post_alert(error_code, {**context, "detail": detail})
        return {"action": ErrorAction.HALT, "detail": detail, "alert": alert_resp, "outcome": "pipeline_halted"}

    if auto_fixable:
        log.info(f"🔧 Attempting auto-fix for {error_code}...")
        fix_resp = apply_auto_fix(error_code)
        if fix_resp.get("fix_applied"):
            log.info(f"✅ Auto-fix applied: {fix_resp.get('fix_action')}")
            return {"action": ErrorAction.AUTO_FIX, "detail": detail, "fix": fix_resp, "outcome": "fixed"}
        else:
            # Fix failed → escalate
            alert_resp = post_alert(error_code, {**context, "detail": detail, "fix_attempt": fix_resp})
            return {"action": ErrorAction.ALERT, "detail": detail, "fix": fix_resp, "alert": alert_resp, "outcome": "escalated"}

    if severity == ErrorSeverity.WARN:
        log.warning(f"⚠️  Non-fixable WARN for {error_code}, skipping affected records")
        return {"action": ErrorAction.SKIP, "detail": detail, "outcome": "records_skipped"}

    # ERROR severity, not auto-fixable
    alert_resp = post_alert(error_code, {**context, "detail": detail})
    return {"action": ErrorAction.ALERT, "detail": detail, "alert": alert_resp, "outcome": "escalated"}
