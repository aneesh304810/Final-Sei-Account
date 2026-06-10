"""
sei_file_parser.py
─────────────────────────────────────────────────────────────────────────────
Reads a classified SEI feed CSV that has already been moved to processing/
and splits it into typed record groups for downstream task consumption.

All downstream tasks import from here rather than re-reading the file.
"""

from __future__ import annotations

import csv
import logging
from pathlib import Path
from typing import Any, Dict, List, Tuple

log = logging.getLogger("sei_file_parser")

RECORD_TYPE_COL = "record_type"
RT_NORMAL       = "NORMAL"
RT_LATE_ADD     = "LATE_ADD"
RT_AMENDED      = "AMENDED_BY_CLIENT"


def parse_feed_file(processing_path: str) -> Dict[str, List[Dict]]:
    """
    Read the CSV in processing/ and return records split by type.

    Returns:
        {
            "normal":   [ {...}, {...} ],
            "late_add": [ {...} ],
            "amended":  [ {...} ],
            "all":      [ {...}, ... ],   # original order preserved
        }
    """
    path = Path(processing_path)
    if not path.exists():
        raise FileNotFoundError(f"Processing file not found: {processing_path}")

    normal, late_add, amended, all_rows = [], [], [], []

    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Strip whitespace from all values
            row = {k: v.strip() for k, v in row.items()}
            all_rows.append(row)
            rt = row.get(RECORD_TYPE_COL, RT_NORMAL)

            if rt == RT_NORMAL:
                normal.append(row)
            elif rt == RT_LATE_ADD:
                late_add.append(row)
            elif rt == RT_AMENDED:
                amended.append(row)
            else:
                log.warning(f"Unknown record_type '{rt}' for tx_id={row.get('tx_id')} — treating as NORMAL")
                normal.append(row)

    log.info(
        f"Parsed {path.name}: "
        f"normal={len(normal)} late_add={len(late_add)} amended={len(amended)}"
    )
    return {
        "normal":   normal,
        "late_add": late_add,
        "amended":  amended,
        "all":      all_rows,
    }


def cast_numeric_fields(row: Dict[str, str]) -> Dict[str, Any]:
    """Cast known numeric string fields to Python types."""
    numeric_fields = {"units", "price", "amount_usd", "amount", "days_late",
                      "delta_pct", "original_amount", "price_raw"}
    result = dict(row)
    for field in numeric_fields:
        if field in result and result[field] not in ("", None):
            try:
                result[field] = float(result[field])
            except (ValueError, TypeError):
                pass
    return result
