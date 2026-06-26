"""Project status sync against Mercury/Salesforce via Mode Analytics.

Queries dim_project for closed projects (account Appen), then flags matching
rows in project_masterfile.xlsx as Deprecated by updating 'Integration Status'
in place with openpyxl (cell-level, preserves all other formatting and sheets).

Uses the same Mode API credentials as queue_lookup.py (MODE_* env vars).
"""
from __future__ import annotations

import io
import logging
import os
import time
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv
from openpyxl import load_workbook

from pipeline_lib.config import PROJECT_INFO_FILE_PATH

try:
    import win32com.client as _win32
    _WIN32_AVAILABLE = True
except ImportError:
    _WIN32_AVAILABLE = False

load_dotenv(Path(__file__).parent.parent / ".env")

logger = logging.getLogger(__name__)


# ── Mode API configuration (shared with queue_lookup) ───────────────────────

_HOST         = os.getenv("MODE_HOST",      "https://app.mode.com")
_WORKSPACE    = os.getenv("MODE_WORKSPACE", "crowdflower")
_REPORT_TOKEN = os.getenv("MODE_REPORT_TOKEN", "")
_USERNAME     = os.getenv("MODE_USERNAME",  "")
_PASSWORD     = os.getenv("MODE_PASSWORD",  "")

_POLL_INTERVAL = 5
_POLL_TIMEOUT  = 300

_PROJECT_STATUS_SQL = """
SELECT
    sf_id              AS mercury_project_id,
    project_status

FROM core_prd.mercury_salesforce_gold.dim_project
WHERE account_sf_id   = '001TR00000CU8nnYAD'
AND project_status = 'Closed'
"""

_MASTERFILE_SHEET   = "Project List"
_COL_MERCURY_ID     = "_mercury_project_id"
_COL_PROJECT_STATUS = "Integration Status"
_STATUS_DEPRECATED  = "Deprecated"


# ── Mode API plumbing ────────────────────────────────────────────────────────

def _list_query_tokens(report_token: str) -> list[str]:
    url = f"{_HOST}/api/{_WORKSPACE}/reports/{report_token}/queries"
    resp = requests.get(url, auth=(_USERNAME, _PASSWORD), timeout=30)
    resp.raise_for_status()
    return [q["token"] for q in resp.json()["_embedded"]["queries"] if q.get("token")]


def _patch_query(report_token: str, query_token: str, sql: str) -> None:
    url = f"{_HOST}/api/{_WORKSPACE}/reports/{report_token}/queries/{query_token}"
    resp = requests.patch(
        url,
        auth=(_USERNAME, _PASSWORD),
        json={"query": {"raw_query": sql}},
        headers={"Content-Type": "application/json"},
        timeout=30,
    )
    resp.raise_for_status()
    logger.info("Patched query token=%s (report=%s)", query_token, report_token)


def _trigger_run() -> str:
    url = f"{_HOST}/api/{_WORKSPACE}/reports/{_REPORT_TOKEN}/runs"
    resp = requests.post(url, auth=(_USERNAME, _PASSWORD), json={"parameters": {}}, timeout=30)
    resp.raise_for_status()
    run_token = resp.json()["token"]
    logger.info("Mode run started: %s", run_token)
    return run_token


def _fetch_query_runs(run_token: str) -> list[dict]:
    url = f"{_HOST}/api/{_WORKSPACE}/reports/{_REPORT_TOKEN}/runs/{run_token}/query_runs"
    resp = requests.get(url, auth=(_USERNAME, _PASSWORD), timeout=30)
    resp.raise_for_status()
    return resp.json()["_embedded"]["query_runs"]


def _poll_until_complete(run_token: str, query_token: str, t0: float) -> dict:
    deadline = time.time() + _POLL_TIMEOUT
    while time.time() < deadline:
        query_runs = _fetch_query_runs(run_token)
        matched = next((qr for qr in query_runs if qr.get("query_token") == query_token), None)
        state = matched.get("state", "<not found>") if matched is not None else "<no query_run yet>"
        print(f"[project_lookup] {time.time() - t0:5.1f}s poll: state = {state}")
        if matched is not None:
            if state == "succeeded":
                return matched
            if state in ("failed", "cancelled"):
                raise RuntimeError(f"Mode query run ended with state '{state}': {matched.get('error_message')}")
        time.sleep(_POLL_INTERVAL)
    raise TimeoutError(f"Mode query did not complete within {_POLL_TIMEOUT}s")


def _download_csv(csv_path: str) -> pd.DataFrame:
    resp = requests.get(f"{_HOST}{csv_path}/content.csv", auth=(_USERNAME, _PASSWORD), timeout=30)
    resp.raise_for_status()
    df = pd.read_csv(io.BytesIO(resp.content), dtype=str)
    df.columns = df.columns.str.strip().str.lower()
    return df


def _run_mode_query() -> pd.DataFrame | None:
    if not _REPORT_TOKEN:
        logger.error("MODE_REPORT_TOKEN is not set in environment")
        print("[project_lookup] MODE_REPORT_TOKEN is not set — skipping")
        return None

    t0 = time.time()
    elapsed = lambda: f"{time.time() - t0:5.1f}s"

    try:
        print(f"[project_lookup] {elapsed()} listing query tokens for report {_REPORT_TOKEN}...")
        tokens = _list_query_tokens(_REPORT_TOKEN)
        if not tokens:
            raise ValueError(f"No queries found in Mode report {_REPORT_TOKEN}")
        query_token = tokens[0]
        print(f"[project_lookup] {elapsed()} using query token {query_token}")

        _patch_query(_REPORT_TOKEN, query_token, _PROJECT_STATUS_SQL)
        print(f"[project_lookup] {elapsed()} patched query, triggering run...")

        run_token = _trigger_run()
        print(f"[project_lookup] {elapsed()} run triggered ({run_token}), polling...")

        matched = _poll_until_complete(run_token, query_token, t0)
        print(f"[project_lookup] {elapsed()} query succeeded, downloading CSV...")

        df = _download_csv(matched["_links"]["result"]["href"])
        print(f"[project_lookup] {elapsed()} downloaded {len(df)} rows")
        return df

    except Exception as exc:
        print(f"[project_lookup] {elapsed()} FAILED: {exc!r}")
        logger.exception("Mode run failed for project lookup")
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

    def _get_headers(ws) -> tuple[int, int]:
        headers = {cell.value: cell.column for cell in ws[1]}
        if _COL_MERCURY_ID not in headers:
            raise ValueError(f"Column '{_COL_MERCURY_ID}' not found in masterfile header")
        if _COL_PROJECT_STATUS not in headers:
            raise ValueError(f"Column '{_COL_PROJECT_STATUS}' not found in masterfile header")
        return headers[_COL_MERCURY_ID], headers[_COL_PROJECT_STATUS]

    # Pass 1 — openpyxl (read-only, data_only=True resolves formula results)
    wb_read = load_workbook(masterfile_path, data_only=True)
    if _MASTERFILE_SHEET not in wb_read.sheetnames:
        raise ValueError(f"Sheet '{_MASTERFILE_SHEET}' not found in {masterfile_path}")
    ws_read = wb_read[_MASTERFILE_SHEET]
    col_mercury, col_status = _get_headers(ws_read)

    rows_to_update: dict[int, tuple[str, object]] = {}
    for row in ws_read.iter_rows(min_row=2):
        mercury_cell = row[col_mercury - 1]
        status_cell  = row[col_status - 1]
        mercury_val = str(mercury_cell.value).strip() if mercury_cell.value is not None else ""
        old_status = status_cell.value
        if mercury_val and mercury_val.lower() in closed_ids and old_status != _STATUS_DEPRECATED:
            rows_to_update[mercury_cell.row] = (mercury_val, old_status)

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

        for row_idx, (mercury_val, old_status) in rows_to_update.items():
            ws.Cells(row_idx, col_status).Value = _STATUS_DEPRECATED  # type: ignore[arg-type]
            deprecated.append(mercury_val)
            print(f"[project_lookup]   {mercury_val}: '{old_status}' -> '{_STATUS_DEPRECATED}'")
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
