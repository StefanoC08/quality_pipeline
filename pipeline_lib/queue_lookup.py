"""Queue ID <-> Queue Name lookup with a disk-cached mapping table.

Resolution order for each lookup:
  1. Check the on-disk cache (CSV, shared via SharePoint sync).
  2. On a cache miss, refresh the cache once per process from Mode Analytics
     and retry.
  3. If still not found, return pd.NA.

Talks to the Mode Analytics REST API directly (patching the SQL below into a
Mode report query, triggering a run, downloading the CSV).

Required environment variables (read from backend/.env):
  MODE_USERNAME, MODE_PASSWORD, MODE_REPORT_TOKEN
Optional:
  MODE_WORKSPACE  (default: 'crowdflower')
  MODE_HOST       (default: 'https://app.mode.com')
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

from pipeline_lib.config import QUEUE_LOOKUP_CACHE_FILE_PATH
from pipeline_lib.queues import FileLock

load_dotenv(Path(__file__).parent.parent / ".env") 

logger = logging.getLogger(__name__)


# ── Mode API configuration ──────────────────────────────────────────────────

_HOST         = os.getenv("MODE_HOST",      "https://app.mode.com")
_WORKSPACE    = os.getenv("MODE_WORKSPACE", "crowdflower")
_REPORT_TOKEN = os.getenv("MODE_REPORT_TOKEN", "")
_USERNAME     = os.getenv("MODE_USERNAME",  "")
_PASSWORD     = os.getenv("MODE_PASSWORD",  "")

_POLL_INTERVAL = 5    # seconds between run-status checks
_POLL_TIMEOUT  = 300  # seconds before giving up on a Mode run

_QUEUE_LOOKUP_SQL = """
SELECT DISTINCT queue_id, queue_name
FROM core_prd.meta_srt_silver.anaplan_srt_daily_sl
"""

_CACHE_COLUMNS = ["queue_id", "queue_name", "updated_at"]
_lock = FileLock(QUEUE_LOOKUP_CACHE_FILE_PATH)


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
    resp = requests.post(url, auth=(_USERNAME, _PASSWORD), json={"parameters": {}})
    resp.raise_for_status()
    run_token = resp.json()["token"]
    logger.info("Mode run started: %s", run_token)
    return run_token


def _poll_until_complete(run_token: str) -> None:
    """Block until the report run reaches a terminal state.

    The report may contain other, unrelated queries; their failure can mark
    the overall report run as 'failed' even though our query succeeded, so
    the caller must check the individual query_run state separately.
    """
    url = f"{_HOST}/api/{_WORKSPACE}/reports/{_REPORT_TOKEN}/runs/{run_token}"
    deadline = time.time() + _POLL_TIMEOUT
    while time.time() < deadline:
        resp = requests.get(url, auth=(_USERNAME, _PASSWORD))
        resp.raise_for_status()
        state = resp.json().get("state", "")
        logger.debug("Mode run state: %s", state)
        if state in ("succeeded", "failed", "cancelled"):
            return
        time.sleep(_POLL_INTERVAL)
    raise TimeoutError(f"Mode run did not complete within {_POLL_TIMEOUT}s")


def _fetch_query_runs(run_token: str) -> list[dict]:
    url = f"{_HOST}/api/{_WORKSPACE}/reports/{_REPORT_TOKEN}/runs/{run_token}/query_runs"
    resp = requests.get(url, auth=(_USERNAME, _PASSWORD))
    resp.raise_for_status()
    return resp.json()["_embedded"]["query_runs"]


def _download_csv(csv_path: str) -> pd.DataFrame:
    resp = requests.get(f"{_HOST}{csv_path}/content.csv", auth=(_USERNAME, _PASSWORD))
    resp.raise_for_status()
    df = pd.read_csv(io.BytesIO(resp.content), dtype=str)
    df.columns = df.columns.str.strip().str.lower()
    return df


def _run_queue_lookup_query() -> pd.DataFrame | None:
    """Patch the queue_lookup.sql query into Mode, run it, and return the result."""
    if not _REPORT_TOKEN:
        logger.error("MODE_REPORT_TOKEN is not set in environment")
        return None

    try:
        tokens = _list_query_tokens(_REPORT_TOKEN)
        if not tokens:
            raise ValueError(f"No queries found in Mode report {_REPORT_TOKEN}")
        query_token = tokens[0]

        _patch_query(_REPORT_TOKEN, query_token, _QUEUE_LOOKUP_SQL)
        run_token = _trigger_run()
        _poll_until_complete(run_token)

        query_runs = _fetch_query_runs(run_token)
        matched = next(
            (qr for qr in query_runs if qr.get("query_token") == query_token),
            None,
        )
        if matched is None:
            raise ValueError("No query run found for our query token in report run")
        if matched.get("state") != "succeeded":
            raise RuntimeError(
                f"Queue lookup query run ended with state '{matched.get('state')}': "
                f"{matched.get('error_message')}"
            )
        return _download_csv(matched["_links"]["result"]["href"])
    except Exception as exc:
        logger.error("Mode run failed for queue lookup: %s", exc)
        return None


# ── Cache ────────────────────────────────────────────────────────────────────

def _load_cache() -> pd.DataFrame:
    if not os.path.exists(QUEUE_LOOKUP_CACHE_FILE_PATH):
        return pd.DataFrame(columns=_CACHE_COLUMNS)
    df = pd.read_csv(QUEUE_LOOKUP_CACHE_FILE_PATH, dtype=str)
    for col in _CACHE_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    return df[_CACHE_COLUMNS]


def _save_cache(df: pd.DataFrame) -> None:
    tmp_path = f"{QUEUE_LOOKUP_CACHE_FILE_PATH}.tmp"
    df.to_csv(tmp_path, index=False)
    os.replace(tmp_path, QUEUE_LOOKUP_CACHE_FILE_PATH)


def _refresh_cache_from_mode() -> None:
    """Pull the full queue_id<->queue_name mapping from Mode and upsert it into the cache."""
    fresh = _run_queue_lookup_query()
    if fresh is None or fresh.empty:
        logger.warning("Mode returned no rows for queue lookup refresh")
        return

    if not {"queue_id", "queue_name"}.issubset(fresh.columns):
        logger.error("Queue lookup query result missing expected columns: %s", list(fresh.columns))
        return

    fresh = fresh[["queue_id", "queue_name"]].astype(str)
    fresh["updated_at"] = pd.Timestamp.utcnow().isoformat()

    _lock.acquire()
    try:
        cache = _load_cache()
        merged = pd.concat([cache, fresh], ignore_index=True)
        merged = merged.drop_duplicates(subset="queue_id", keep="last")
        _save_cache(merged)
    finally:
        _lock.release()

    logger.info("Refreshed queue lookup cache with %d rows from Mode", len(fresh))


def refresh_queue_lookup_cache() -> None:
    """Refresh the on-disk queue_id<->queue_name cache from Mode.

    Call this once at the start of a pipeline run (e.g. top of main.py).
    Lookups during the transform phase only read the cache — they never
    trigger a Mode round-trip on a miss, to avoid hammering Mode per row.
    """
    _refresh_cache_from_mode()


def _normalize_queue_id(value) -> str | None:
    """Normalize a queue_id for matching: accepts ints, numeric strings, and
    numeric strings with stray surrounding quotes/whitespace (e.g. " '123' ")."""
    if pd.isna(value):
        return None
    s = str(value).strip().strip("'\"").strip()
    try:
        f = float(s)
        if f == int(f):
            s = str(int(f))
    except (TypeError, ValueError):
        pass
    return s


def _default_normalize(value) -> str | None:
    return str(value) if pd.notna(value) else None


def _bulk_lookup(key_col: str, value_col: str, keys, normalize=_default_normalize) -> dict:
    """Look up many keys at once, reading the cache from disk only once.

    Returns a dict keyed by str(original_key) -> looked up value, so callers
    can map it back with `series.astype(str).map(result)`. Matching itself is
    done on the normalized form of both the input keys and the cache column.
    """
    raw_to_norm = {}
    for k in keys:
        norm = normalize(k)
        if norm is not None:
            raw_to_norm[str(k)] = norm
    if not raw_to_norm:
        return {}

    _lock.acquire()
    try:
        cache = _load_cache()
    finally:
        _lock.release()

    norm_to_value = dict(zip(cache[key_col].map(normalize), cache[value_col]))

    result = {}
    missing = []
    for raw, norm in raw_to_norm.items():
        if norm in norm_to_value:
            result[raw] = norm_to_value[norm]
        else:
            missing.append(raw)

    if missing:
        logger.warning("No match found for %d/%d %s values in queue lookup cache", len(missing), len(raw_to_norm), key_col)

    return result


def lookup_queue_names(queue_ids) -> dict:
    """Return {queue_id: queue_name} for the given queue_ids (cache read once).

    Accepts ints, numeric strings, and numeric strings with stray quotes/whitespace.
    """
    return _bulk_lookup("queue_id", "queue_name", queue_ids, normalize=_normalize_queue_id)


def lookup_queue_ids(queue_names) -> dict:
    """Return {queue_name: queue_id} for the given queue_names (cache read once)."""
    return _bulk_lookup("queue_name", "queue_id", queue_names)
