"""Queue ID <-> Queue Name lookup with a disk-cached mapping table.

Resolution order for each lookup:
  1. Check the on-disk cache (CSV, shared via SharePoint sync).
  2. On a cache miss, refresh the cache once per process from Mode Analytics
     and retry.
  3. If still not found, return pd.NA.

Mode access goes through pipeline_lib.lookups.mode_client (the single Mode REST client);
this module only owns the SQL, the on-disk cache and the lookup API.

Required environment variables (read from .env by mode_client):
  MODE_USERNAME, MODE_PASSWORD, MODE_REPORT_TOKEN
Optional:
  MODE_WORKSPACE  (default: 'crowdflower')
  MODE_HOST       (default: 'https://app.mode.com')
"""
from __future__ import annotations

import logging
import os

import pandas as pd

from pipeline_lib.config import QUEUE_LOOKUP_CACHE_FILE_PATH
from pipeline_lib.lookups.mode_client import ModeClient, ModeQueryError
from pipeline_lib.queues import FileLock

logger = logging.getLogger(__name__)

_QUEUE_LOOKUP_SQL = """
SELECT DISTINCT queue_id, queue_name
FROM core_prd.meta_srt_silver.anaplan_srt_daily_sl
"""

_CACHE_COLUMNS = ["queue_id", "queue_name", "updated_at"]
_lock = FileLock(QUEUE_LOOKUP_CACHE_FILE_PATH)


# ── Mode query (via the shared ModeClient) ──────────────────────────────────

def _run_queue_lookup_query() -> pd.DataFrame | None:
    """Run the queue lookup SQL through Mode and return the result, or None on failure."""
    client = ModeClient(os.getenv("MODE_REPORT_TOKEN", ""), label="queue_lookup")
    try:
        return client.run_sql(_QUEUE_LOOKUP_SQL, query_index=0)
    except ModeQueryError as exc:
        print(f"[queue_lookup] FAILED: {exc}")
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
    fresh["updated_at"] = pd.Timestamp.now(tz="UTC").isoformat()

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


# In-memory black box: the CSV cache is loaded from disk ONCE per file version (keyed
# by mtime - a refresh rewrites the file and transparently invalidates) into plain
# dicts, so every lookup after that is pure hashing. No disk IO, no lock per call.
_MEM = {"stamp": object(), "maps": {}}


def _get_maps() -> dict:
    try:
        stamp = os.path.getmtime(QUEUE_LOOKUP_CACHE_FILE_PATH)
    except OSError:
        stamp = None
    if _MEM["stamp"] != stamp:
        _lock.acquire()
        try:
            cache = _load_cache()
        finally:
            _lock.release()
        _MEM["maps"] = {
            ("queue_id", "queue_name"): dict(zip(cache["queue_id"].map(_normalize_queue_id), cache["queue_name"])),
            ("queue_name", "queue_id"): dict(zip(cache["queue_name"].map(_default_normalize), cache["queue_id"])),
        }
        _MEM["stamp"] = stamp
        logger.debug("Queue lookup maps (re)loaded: %d entries", len(cache))
    return _MEM["maps"]


def _bulk_lookup(key_col: str, value_col: str, keys, normalize=_default_normalize) -> dict:
    """Look up many keys at once against the in-memory maps.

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

    norm_to_value = _get_maps()[(key_col, value_col)]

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
