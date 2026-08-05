"""Project-objective and target lookup cache.

Three mappings, all sourced from Mode Analytics and materialised into a small local
SQLite database that is rebuilt at the start of every pipeline iteration:

  A. contributor -> project_objective   (which objective a rater/contributor belongs to)
  B. market      <-> project_objective  (1:1 within a project; entry point for data that
                                         arrives already aggregated)
  C. project_objective -> target        (the goal used to compute "raters above target")

Design notes (see docs/project-objective-plan.md):
  * The database is EPHEMERAL and LOCAL. It is not under PIPELINE_ROOT_PATH because that
    tree is SharePoint-synced and sqlite over a file-sync is a corruption hazard.
  * Refresh is all-or-nothing: the new database is built in a temporary file and swapped
    into place only once every query succeeded. If Mode is unavailable the previous
    database stays in use (stale, with a warning) instead of leaving the run with no
    mapping at all - which would silently send every row to UNMAPPED.
  * Lookups never hit Mode. They only read the local database.

The SQL for the three queries is not filled in yet: each query only has to return the
column aliases declared in the specs below, so the queries can be dropped in without
touching any other code.
"""
from __future__ import annotations

import logging
import os
import sqlite3
from dataclasses import dataclass

import pandas as pd

import pipeline_lib.config as cfg
from pipeline_lib.mode_client import ModeClient, ModeQueryError

logger = logging.getLogger(__name__)

DB_PATH = cfg.CACHE_DB_PATH

# Value used when a mapping cannot be resolved. A first-class bucket, never a dropped row:
# the project level stays the exact sum of its objectives and the coverage gap is visible.
UNMAPPED = "UNMAPPED"

# A query whose SQL still contains this marker is skipped instead of being sent to Mode.
SQL_TODO_MARKER = "<<FILL IN>>"


# ── Query specs ─────────────────────────────────────────────────────────────
#
# `columns` IS the contract with the Mode queries: the SQL must alias its output to
# exactly these names (lowercase). Anything else in the result set is ignored; a missing
# column fails the refresh loudly.

@dataclass(frozen=True)
class CacheSpec:
    name: str
    table: str
    columns: tuple[str, ...]
    key_columns: tuple[str, ...]
    sql: str
    query_index: int = 0
    numeric_columns: tuple[str, ...] = ()


SPEC_CONTRIBUTOR = CacheSpec(
    name="contributor -> objective",
    table="contributor_objective",
    columns=("contributor_id", "pipeline_project_id", "project_objective_id", "project_objective_name"),
    key_columns=("pipeline_project_id", "contributor_id"),
    query_index=0,
    sql=f"""
-- {SQL_TODO_MARKER}: contributor -> project_objective
-- Must return: contributor_id, pipeline_project_id, project_objective_id, project_objective_name
SELECT NULL AS contributor_id,
       NULL AS pipeline_project_id,
       NULL AS project_objective_id,
       NULL AS project_objective_name
""",
)

SPEC_MARKET = CacheSpec(
    name="market -> objective",
    table="market_objective",
    columns=("pipeline_project_id", "market", "project_objective_id", "project_objective_name"),
    key_columns=("pipeline_project_id", "market"),
    query_index=1,
    sql=f"""
-- {SQL_TODO_MARKER}: market <-> project_objective (1:1 within a project)
-- Must return: pipeline_project_id, market, project_objective_id, project_objective_name
SELECT NULL AS pipeline_project_id,
       NULL AS market,
       NULL AS project_objective_id,
       NULL AS project_objective_name
""",
)

SPEC_TARGET = CacheSpec(
    name="objective -> target",
    table="objective_target",
    columns=("pipeline_project_id", "project_objective_id", "target"),
    key_columns=("pipeline_project_id", "project_objective_id"),
    numeric_columns=("target",),
    query_index=2,
    sql=f"""
-- {SQL_TODO_MARKER}: project_objective -> target goal
-- Must return: pipeline_project_id, project_objective_id, target
-- `target` is expected on the same 0-1 scale as _project_target in the masterfile;
-- values above 1 are treated as percentages and divided by 100 (see _normalise_target).
SELECT NULL AS pipeline_project_id,
       NULL AS project_objective_id,
       NULL AS target
""",
)

SPECS = (SPEC_CONTRIBUTOR, SPEC_MARKET, SPEC_TARGET)


# ── Normalisation ───────────────────────────────────────────────────────────

def _norm_id(value) -> str | None:
    """Normalise an id for matching: strips whitespace and stray quotes, and collapses
    Excel-style numeric strings ('123.0' -> '123')."""
    if value is None or pd.isna(value):
        return None
    s = str(value).strip().strip("'\"").strip()
    if not s:
        return None
    try:
        f = float(s)
        if f == int(f):
            s = str(int(f))
    except (TypeError, ValueError):
        pass
    return s


def _norm_market(value) -> str | None:
    if value is None or pd.isna(value):
        return None
    s = str(value).strip().upper()
    return s or None


def _normalise_target(value) -> float | None:
    """Targets are stored on a 0-1 scale, matching pipeline_utils.get_project_target."""
    try:
        t = float(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(t):
        return None
    if t > 1:
        t = t / 100.0
    return t


# ── Build / refresh ─────────────────────────────────────────────────────────

def _connect(path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    return sqlite3.connect(path)


def _write_table(conn: sqlite3.Connection, spec: CacheSpec, df: pd.DataFrame) -> int:
    missing = [c for c in spec.columns if c not in df.columns]
    if missing:
        raise ValueError(
            f"query result for '{spec.name}' is missing column(s) {missing}; got {list(df.columns)}"
        )

    out = df[list(spec.columns)].copy()
    for col in spec.columns:
        if col in spec.numeric_columns:
            out[col] = out[col].map(_normalise_target)
        elif col == "market":
            out[col] = out[col].map(_norm_market)
        else:
            out[col] = out[col].map(_norm_id)

    out = out.dropna(subset=list(spec.key_columns))
    out = out.drop_duplicates(subset=list(spec.key_columns), keep="last")
    out.to_sql(spec.table, conn, if_exists="replace", index=False)
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{spec.table} ON {spec.table} "
        f"({', '.join(spec.key_columns)})"
    )
    return len(out)


def refresh_cache(force: bool = False) -> bool:
    """Rebuild the whole cache from Mode. Returns True if the swap happened.

    All-or-nothing: on any failure the existing database is left untouched and the run
    continues on the previous (stale) mapping.
    """
    pending = [s for s in SPECS if SQL_TODO_MARKER in s.sql]
    if pending and not force:
        names = ", ".join(s.name for s in pending)
        print(f"[objective_cache] SKIPPED: SQL not provided yet for: {names}")
        logger.warning("Objective cache refresh skipped - SQL still a placeholder for: %s", names)
        return False

    report_token = os.getenv("MODE_OBJECTIVE_REPORT_TOKEN") or os.getenv("MODE_REPORT_TOKEN", "")
    client = ModeClient(report_token, label="objective_cache")

    tmp_path = f"{DB_PATH}.tmp"
    if os.path.exists(tmp_path):
        os.remove(tmp_path)

    counts = {}
    try:
        conn = _connect(tmp_path)
        try:
            for spec in SPECS:
                print(f"[objective_cache] refreshing {spec.name}...")
                df = client.run_sql(spec.sql, query_index=spec.query_index)
                counts[spec.table] = _write_table(conn, spec, df)
                print(f"[objective_cache]   {counts[spec.table]} rows -> {spec.table}")

            conn.execute(
                "CREATE TABLE cache_meta (table_name TEXT PRIMARY KEY, row_count INTEGER, refreshed_at TEXT)"
            )
            refreshed_at = pd.Timestamp.utcnow().isoformat()
            conn.executemany(
                "INSERT INTO cache_meta (table_name, row_count, refreshed_at) VALUES (?, ?, ?)",
                [(t, n, refreshed_at) for t, n in counts.items()],
            )
            conn.commit()
        finally:
            conn.close()
    except (ModeQueryError, ValueError, sqlite3.Error) as exc:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        stale = " Previous cache kept (stale)." if os.path.exists(DB_PATH) else " No cache available."
        print(f"[objective_cache] FAILED: {exc}.{stale}")
        logger.error("Objective cache refresh failed: %s.%s", exc, stale)
        return False

    # Swap only now that every query succeeded and the file is complete.
    os.replace(tmp_path, DB_PATH)
    print(f"[objective_cache] cache rebuilt: {counts}")
    logger.info("Objective cache rebuilt at %s: %s", DB_PATH, counts)
    return True


def cache_summary() -> dict:
    """Row counts and refresh timestamp per table, or {} if there is no cache yet."""
    if not os.path.exists(DB_PATH):
        return {}
    try:
        conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    except sqlite3.Error:
        return {}
    try:
        rows = conn.execute("SELECT table_name, row_count, refreshed_at FROM cache_meta").fetchall()
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    return {r[0]: {"row_count": r[1], "refreshed_at": r[2]} for r in rows}


def drop_cache() -> None:
    """Delete the local cache database (it is rebuilt on the next refresh).

    A locked file is reported, not raised: on Windows an sqlite file still held open by
    another process cannot be removed, and this is a convenience utility - the next
    refresh writes a fresh copy and swaps it in anyway.
    """
    for path in (DB_PATH, f"{DB_PATH}.tmp"):
        if not os.path.exists(path):
            continue
        try:
            os.remove(path)
            logger.info("Removed objective cache file %s", path)
        except OSError as exc:
            logger.warning("Could not remove objective cache file %s: %s", path, exc)


# ── Lookups (read-only, never hit Mode) ─────────────────────────────────────

def _query(sql: str, params: tuple) -> list[tuple]:
    if not os.path.exists(DB_PATH):
        logger.warning("Objective cache not available at %s - every lookup resolves to %s", DB_PATH, UNMAPPED)
        return []
    try:
        conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    except sqlite3.Error as exc:
        logger.error("Cannot open objective cache: %s", exc)
        return []
    try:
        return conn.execute(sql, params).fetchall()
    except sqlite3.Error as exc:
        logger.error("Objective cache query failed: %s", exc)
        return []
    finally:
        conn.close()


def lookup_contributor_objectives(pipeline_project_id: str, contributor_ids) -> dict:
    """{original_contributor_id: (objective_id, objective_name)} for the ids that resolve.

    Callers map the result back with `series.astype(str).map(...)`; unresolved ids are
    simply absent, so the caller decides between UNMAPPED and a fallback.
    """
    project = _norm_id(pipeline_project_id)
    raw_to_norm = {}
    for cid in contributor_ids:
        norm = _norm_id(cid)
        if norm is not None:
            raw_to_norm[str(cid)] = norm
    if not raw_to_norm or project is None:
        return {}

    rows = _query(
        "SELECT contributor_id, project_objective_id, project_objective_name "
        "FROM contributor_objective WHERE pipeline_project_id = ?",
        (project,),
    )
    by_norm = {r[0]: (r[1], r[2]) for r in rows}

    result = {raw: by_norm[norm] for raw, norm in raw_to_norm.items() if norm in by_norm}
    missing = len(raw_to_norm) - len(result)
    if missing:
        logger.warning(
            "%d/%d contributors have no objective mapping for project %s",
            missing, len(raw_to_norm), project,
        )
    return result


def lookup_market_objectives(pipeline_project_id: str, markets=None) -> dict:
    """{market: (objective_id, objective_name)} for the project. Pass `markets` to
    restrict the result and get a warning about the ones that do not resolve."""
    project = _norm_id(pipeline_project_id)
    if project is None:
        return {}

    rows = _query(
        "SELECT market, project_objective_id, project_objective_name "
        "FROM market_objective WHERE pipeline_project_id = ?",
        (project,),
    )
    by_market = {r[0]: (r[1], r[2]) for r in rows}
    if markets is None:
        return by_market

    result = {}
    missing = []
    for m in markets:
        norm = _norm_market(m)
        if norm is not None and norm in by_market:
            result[str(m)] = by_market[norm]
        else:
            missing.append(str(m))
    if missing:
        logger.warning("No objective mapping for market(s) %s in project %s", sorted(set(missing)), project)
    return result


def lookup_objective_targets(pipeline_project_id: str) -> dict:
    """{objective_id: target} on a 0-1 scale for every objective of the project."""
    project = _norm_id(pipeline_project_id)
    if project is None:
        return {}
    rows = _query(
        "SELECT project_objective_id, target FROM objective_target WHERE pipeline_project_id = ?",
        (project,),
    )
    return {r[0]: r[1] for r in rows if r[1] is not None}


def objective_sync() -> int:
    """Pipeline stage entry point: rebuild the cache. Returns 1 on success, 0 otherwise."""
    print("[INFO] Objective Cache Refresh Started")
    logger.info("Objective Cache Refresh Started")

    ok = refresh_cache()

    summary = cache_summary()
    if summary:
        for table, info in summary.items():
            print(f"  {table}: {info['row_count']} rows (refreshed {info['refreshed_at']})")
    else:
        print("  no cache present - objective lookups will resolve to UNMAPPED")

    print(f"[INFO] Objective Cache Refresh Ended ({'ok' if ok else 'not refreshed'})")
    logger.info("Objective Cache Refresh Ended (refreshed=%s)", ok)
    return 1 if ok else 0
