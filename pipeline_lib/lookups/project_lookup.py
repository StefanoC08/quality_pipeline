"""Project status sync against Mercury/Salesforce via Mode Analytics.

Queries dim_project for closed projects (account Appen), then flags matching
rows in project_masterfile.xlsx as Deprecated by updating 'Integration Status'
in place with openpyxl (cell-level, preserves all other formatting and sheets).

Mode access goes through pipeline_lib.lookups.mode_client (the single Mode REST client, one
MODE_REPORT_TOKEN + one MODE_USERNAME/MODE_PASSWORD from .env for the whole pipeline);
this module only owns the SQL and the masterfile update.
"""
from __future__ import annotations

import logging
import os
import time
from pathlib import Path

import pandas as pd
from openpyxl import load_workbook

from pipeline_lib.config import PROJECT_INFO_FILE_PATH
from pipeline_lib.lookups.mode_client import ModeClient, ModeQueryError

try:
    import win32com.client as _win32
    _WIN32_AVAILABLE = True
except ImportError:
    _WIN32_AVAILABLE = False

logger = logging.getLogger(__name__)

# Deprecation rule (user-defined): any status other than 'Open' / 'Roster Hold' means
# the project is no longer running and must be deprecated in the masterfile.
_PROJECT_STATUS_SQL = """
SELECT
    sf_id            AS mercury_project_id,
    project_nickname AS project_codename,
    project_status

FROM core_prd.mercury_salesforce_silver.project_sl
WHERE account_sf_id = '001TR00000CU8nnYAD'
  AND project_status NOT IN ('Open', 'Roster Hold')
"""

_MASTERFILE_SHEET     = "Project List"
_COL_MERCURY_ID       = "_mercury_project_id"
_COL_PROJECT_STATUS   = "Integration Status"
_COL_PROJECT_END_DATE = "Project End Date"
_STATUS_DEPRECATED    = "Deprecated"


# ── Mode query (via the shared ModeClient) ──────────────────────────────────

def _run_mode_query() -> pd.DataFrame | None:
    """Run the project-status SQL through Mode and return the result, or None on failure."""
    client = ModeClient(os.getenv("MODE_REPORT_TOKEN", ""), label="project_lookup")
    try:
        return client.run_sql(_PROJECT_STATUS_SQL, query_index=0)
    except ModeQueryError as exc:
        print(f"[project_lookup] FAILED: {exc}")
        logger.error("Mode run failed for project lookup: %s", exc)
        return None


# ── Masterfile update ────────────────────────────────────────────────────────

def _deprecate_in_masterfile(closed_ids: set[str], masterfile_path: str) -> list[str]:
    """Update 'Integration Status' to Deprecated for matching rows in the masterfile.

    Read pass: openpyxl data_only=True to resolve formula values and identify rows.
    Write pass: win32com (Excel COM) to save without corrupting external connections
    or any other Excel-native features openpyxl would strip on save.
    """
    if not _WIN32_AVAILABLE:
        raise RuntimeError(
            "pywin32 is required to update the masterfile safely (pip install pywin32). "
            "openpyxl save would corrupt external data connections."
        )

    def _get_headers(ws) -> tuple[int, int, int]:
        headers = {cell.value: cell.column for cell in ws[1]}
        for col in (_COL_MERCURY_ID, _COL_PROJECT_STATUS, _COL_PROJECT_END_DATE):
            if col not in headers:
                raise ValueError(f"Column '{col}' not found in masterfile header")
        return headers[_COL_MERCURY_ID], headers[_COL_PROJECT_STATUS], headers[_COL_PROJECT_END_DATE]

    # Pass 1 — openpyxl (read-only, data_only=True resolves formula results)
    wb_read = load_workbook(masterfile_path, data_only=True)
    if _MASTERFILE_SHEET not in wb_read.sheetnames:
        raise ValueError(f"Sheet '{_MASTERFILE_SHEET}' not found in {masterfile_path}")
    ws_read = wb_read[_MASTERFILE_SHEET]
    col_mercury, col_status, col_end_date = _get_headers(ws_read)

    rows_to_update: dict[int, tuple[str, object, object]] = {}
    for row in ws_read.iter_rows(min_row=2):
        mercury_cell = row[col_mercury - 1]
        status_cell  = row[col_status - 1]
        end_date_val = row[col_end_date - 1].value
        mercury_val = str(mercury_cell.value).strip() if mercury_cell.value is not None else ""
        old_status = status_cell.value
        if mercury_val and mercury_val.lower() in closed_ids and old_status != _STATUS_DEPRECATED:
            rows_to_update[mercury_cell.row] = (mercury_val, old_status, end_date_val)

    if not rows_to_update:
        logger.info("No projects to deprecate — masterfile unchanged")
        return []

    # Pass 2 — win32com: open via Excel COM, update cells, save (preserves all native features)
    abs_path = str(Path(masterfile_path).resolve())
    excel = _win32.Dispatch("Excel.Application")
    excel.Visible = False
    excel.DisplayAlerts = False
    excel.EnableEvents = False
    deprecated = []
    try:
        wb = excel.Workbooks.Open(abs_path)

        # Excel may still be loading the file — retry accessing the sheet
        ws = None
        for _ in range(10):
            try:
                ws = wb.Sheets(_MASTERFILE_SHEET)
                break
            except Exception:
                time.sleep(1.5)
        if ws is None:
            raise RuntimeError(f"Excel did not finish loading '{_MASTERFILE_SHEET}' after 10 attempts")

        end_date_str = time.strftime("%Y-%m-%d")
        for row_idx, (mercury_val, old_status, end_date_val) in rows_to_update.items():
            ws.Cells(row_idx, col_status).Value = _STATUS_DEPRECATED  # type: ignore[arg-type]
            # End date stops the weekly sync: no more scans, no new raw week folders.
            # Never overwrite a date someone set by hand.
            if end_date_val is None or str(end_date_val).strip() == "":
                ws.Cells(row_idx, col_end_date).Value = end_date_str
            deprecated.append(mercury_val)
            print(f"[project_lookup]   {mercury_val}: '{old_status}' -> '{_STATUS_DEPRECATED}' (end date {end_date_str})")
        wb.Save()
        wb.Close()
        logger.info("Masterfile saved with %d deprecated projects", len(deprecated))
    finally:
        excel.Quit()

    return deprecated


# ── Public entry point ───────────────────────────────────────────────────────

def sync_project_statuses(masterfile_path: str = PROJECT_INFO_FILE_PATH) -> dict:
    """Query Mode for closed Mercury projects and flag them as Deprecated in the masterfile.

    Returns {"checked": N, "deprecated": [...mercury_project_ids...], "error": str|None}
    """
    result = {"checked": 0, "deprecated": [], "error": None}

    print("[project_lookup] Fetching closed projects from Mode...")
    df = _run_mode_query()
    if df is None or df.empty:
        print("[project_lookup] No data returned from Mode — masterfile unchanged")
        result["error"] = "no_data_from_mode"
        return result

    if "mercury_project_id" not in df.columns:
        msg = f"Expected column 'mercury_project_id' not in Mode result: {list(df.columns)}"
        print(f"[project_lookup] {msg}")
        logger.error(msg)
        result["error"] = msg
        return result

    closed_ids = set(df["mercury_project_id"].dropna().str.strip().str.lower())
    result["checked"] = len(closed_ids)
    print(f"[project_lookup] {len(closed_ids)} closed project(s) found in Mode")

    deprecated = _deprecate_in_masterfile(closed_ids, masterfile_path)
    result["deprecated"] = deprecated

    if deprecated:
        print(f"[project_lookup] Deprecated {len(deprecated)} project(s): {deprecated}")
    else:
        print("[project_lookup] No matching active projects found — nothing to deprecate")

    return result
