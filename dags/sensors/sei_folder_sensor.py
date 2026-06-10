"""
sei_folder_sensor.py
─────────────────────────────────────────────────────────────────────────────
Custom Airflow sensor for the SEI file drop folder.

Watches /opt/app_root/webfs/SEI/incoming/ for CSV files.
On each poke:
  1. Lists all .csv files, sorts by filename (YYYYMMDD → date order)
  2. Opens each file, reads the record_type column to classify content
  3. Selects the oldest unprocessed file
  4. Moves it atomically to processing/ to prevent double-pickup
  5. Pushes file metadata to XCom for downstream tasks

File classification (by record_type column values present):
  NORMAL only           → daily_only
  NORMAL + LATE_ADD     → daily_with_backfill
  NORMAL + AMENDED      → daily_with_correction
  all three             → full_mixed
  LATE_ADD only         → backfill_only
  AMENDED only          → correction_only

Folder layout expected:
  SEI_BASE/
    incoming/     ← SEI drops files here
    processing/   ← in-flight (moved atomically by sensor)
    processed/    ← completed (moved by cleanup task)
    failed/       ← errored (moved by error handler)
"""

from __future__ import annotations

import csv
import logging
import os
import re
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context

log = logging.getLogger("sei_folder_sensor")

# ── Folder config ─────────────────────────────────────────────────────────────
SEI_BASE        = Path(os.environ.get("SEI_FILE_BASE", "/opt/app_root/webfs/SEI"))
INCOMING_DIR    = SEI_BASE / "incoming"
PROCESSING_DIR  = SEI_BASE / "processing"
PROCESSED_DIR   = SEI_BASE / "processed"
FAILED_DIR      = SEI_BASE / "failed"

# Column that determines record type in every SEI feed CSV
RECORD_TYPE_COL = "record_type"

# Known record type values
RT_NORMAL   = "NORMAL"
RT_LATE_ADD = "LATE_ADD"
RT_AMENDED  = "AMENDED_BY_CLIENT"

# Filename pattern — must contain a date segment
DATE_PATTERN = re.compile(r"(\d{8})")


def _ensure_dirs() -> None:
    for d in (INCOMING_DIR, PROCESSING_DIR, PROCESSED_DIR, FAILED_DIR):
        d.mkdir(parents=True, exist_ok=True)


def _extract_date_key(filename: str) -> str:
    """
    Extract YYYYMMDD from filename for sort ordering.
    Falls back to filename itself so unknown patterns still sort consistently.
    """
    m = DATE_PATTERN.search(filename)
    return m.group(1) if m else filename


def _classify_file(filepath: Path) -> Dict[str, Any]:
    """
    Read CSV and determine which record types are present.
    Returns classification dict pushed to XCom.
    """
    record_types: Set[str] = set()
    row_counts: Dict[str, int] = {RT_NORMAL: 0, RT_LATE_ADD: 0, RT_AMENDED: 0}
    total_rows = 0

    with open(filepath, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if RECORD_TYPE_COL not in (reader.fieldnames or []):
            # No record_type column — treat entire file as NORMAL
            log.warning(f"{filepath.name}: no '{RECORD_TYPE_COL}' column — treating as NORMAL")
            return {
                "file":           str(filepath),
                "filename":       filepath.name,
                "classification": "daily_only",
                "has_normal":     True,
                "has_late_add":   False,
                "has_amended":    False,
                "row_counts":     {"NORMAL": -1},
                "total_rows":     -1,
                "feed_date":      _extract_date_key(filepath.name),
            }

        for row in reader:
            rt = row.get(RECORD_TYPE_COL, RT_NORMAL).strip()
            record_types.add(rt)
            if rt in row_counts:
                row_counts[rt] += 1
            total_rows += 1

    has_normal   = RT_NORMAL   in record_types
    has_late_add = RT_LATE_ADD in record_types
    has_amended  = RT_AMENDED  in record_types

    if has_normal and has_late_add and has_amended:
        classification = "full_mixed"
    elif has_normal and has_late_add:
        classification = "daily_with_backfill"
    elif has_normal and has_amended:
        classification = "daily_with_correction"
    elif has_late_add and has_amended:
        classification = "backfill_with_correction"
    elif has_normal:
        classification = "daily_only"
    elif has_late_add:
        classification = "backfill_only"
    elif has_amended:
        classification = "correction_only"
    else:
        classification = "unknown"

    return {
        "file":           str(filepath),
        "filename":       filepath.name,
        "classification": classification,
        "has_normal":     has_normal,
        "has_late_add":   has_late_add,
        "has_amended":    has_amended,
        "row_counts":     row_counts,
        "total_rows":     total_rows,
        "feed_date":      _extract_date_key(filepath.name),
    }


def _list_incoming() -> List[Path]:
    """Return CSV files in incoming/ sorted by date key (oldest first)."""
    _ensure_dirs()
    files = sorted(
        [f for f in INCOMING_DIR.iterdir() if f.suffix.lower() == ".csv" and f.is_file()],
        key=lambda f: _extract_date_key(f.name),
    )
    return files


def move_to_processed(filepath: Path, feed_date: str) -> Path:
    """Move a file from processing/ to processed/YYYY-MM-DD/."""
    date_folder = PROCESSED_DIR / feed_date
    date_folder.mkdir(parents=True, exist_ok=True)
    dest = date_folder / filepath.name
    shutil.move(str(filepath), str(dest))
    log.info(f"Moved to processed: {dest}")
    return dest


def move_to_failed(filepath: Path, error_suffix: str = "") -> Path:
    """Move a file from processing/ to failed/ with optional error suffix."""
    FAILED_DIR.mkdir(parents=True, exist_ok=True)
    stem = filepath.stem
    suffix = filepath.suffix
    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
    name = f"{stem}_FAILED_{ts}{('_' + error_suffix) if error_suffix else ''}{suffix}"
    dest = FAILED_DIR / name
    shutil.move(str(filepath), str(dest))
    log.warning(f"Moved to failed: {dest}")
    return dest


class SEIFolderSensor(BaseSensorOperator):
    """
    Polls /opt/app_root/webfs/SEI/incoming/ for CSV files.

    On success:
      - Picks the OLDEST file (by date in filename)
      - Classifies it by record_type column content
      - Moves it atomically to processing/
      - Pushes file metadata to XCom key 'sei_file_meta'

    The downstream branch task reads XCom and routes to the correct handlers.

    Parameters
    ----------
    poke_interval : int
        Seconds between directory polls (default: 30)
    timeout : int
        Seconds before sensor times out (default: 7200 = 2 hours)
    """

    def __init__(
        self,
        *,
        poke_interval: int = 30,
        timeout: int = 7200,
        **kwargs,
    ) -> None:
        super().__init__(
            poke_interval=poke_interval,
            timeout=timeout,
            **kwargs,
        )

    def poke(self, context: Context) -> bool:
        files = _list_incoming()

        if not files:
            log.info(f"No files in {INCOMING_DIR} — waiting...")
            return False

        log.info(f"Found {len(files)} file(s) in incoming/: {[f.name for f in files]}")

        # Pick the oldest file
        target = files[0]
        log.info(f"Selecting oldest: {target.name}")

        # Classify by content
        meta = _classify_file(target)
        log.info(
            f"Classification: {meta['classification']} | "
            f"normal={meta['row_counts'].get(RT_NORMAL,0)} "
            f"late_add={meta['row_counts'].get(RT_LATE_ADD,0)} "
            f"amended={meta['row_counts'].get(RT_AMENDED,0)}"
        )

        # Move atomically to processing/
        PROCESSING_DIR.mkdir(parents=True, exist_ok=True)
        processing_path = PROCESSING_DIR / target.name
        shutil.move(str(target), str(processing_path))
        meta["processing_path"] = str(processing_path)

        log.info(f"Moved to processing: {processing_path}")

        # Push to XCom — downstream tasks read this
        context["ti"].xcom_push(key="sei_file_meta", value=meta)
        return True
