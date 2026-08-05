"""Project-objective and target lookup cache + the objective resolution black box.

Six mappings, all sourced from Mode Analytics and materialised into a small local
SQLite database that is rebuilt at the start of every pipeline iteration:

  A0. project      -> its project_objectives  (registry; drives the single-objective shortcut)
  A1. srt_id       -> cta_id                  (rater_id in quality data -> unique contributor)
  A2. cta_id       -> objective assignments   (a contributor can have many, across projects)
  A3. rating_queue -> project_objective       (most specific signal, project-scoped)
  B.  market      <-> project_objective       (1:1 within a project; entry point for data
                                               that arrives already aggregated)
  C.  project_objective -> target             (the goal used to compute "raters above target")

Contributor resolution is NOT a single lookup but a waterfall, encapsulated by
ObjectiveResolver (the black box): input (project_id, rater_id, rating_queue_name),
output (objective_id, objective_name, rule) where `rule` names the step that decided:
queue -> single_objective -> contributor -> unmapped_*. Fast (per-project dicts loaded
once, memoised resolutions) and transparent (rule counts flow into ingestion reports).

Design notes (see docs/project-objective-plan.md):
  * The database is EPHEMERAL and LOCAL. It is not under PIPELINE_ROOT_PATH because that
    tree is SharePoint-synced and sqlite over a file-sync is a corruption hazard.
  * Refresh is all-or-nothing: the new database is built in a temporary file and swapped
    into place only once every query succeeded. If Mode is unavailable the previous
    database stays in use (stale, with a warning) instead of leaving the run with no
    mapping at all - which would silently send every row to UNMAPPED.
  * Lookups never hit Mode. They only read the local database.

The SQL lives in pipeline_lib/sql/mode/ (one file per cache table, contract documented
there): each query only has to return the column aliases declared in the specs below,
so a query can be swapped without touching any other code. NOTE: cache tables are keyed
by MERCURY project id - the warehouse does not know the pipeline's segments; every
entry point accepts the pipeline id (<mercury>-<segment>) and derives the mercury key.
"""
from __future__ import annotations

import logging
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

import pipeline_lib.config as cfg
from pipeline_lib.mode_client import ModeClient, ModeQueryError

logger = logging.getLogger(__name__)

DB_PATH = cfg.CACHE_DB_PATH

# Folder hosting the Mode Analytics queries that populate the cache.
MODE_SQL_DIR = Path(__file__).resolve().parent / "sql" / "mode"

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
    sql_file: str  # filename under pipeline_lib/sql/mode/
    query_index: int = 0
    numeric_columns: tuple[str, ...] = ()

    def load_sql(self) -> str:
        return (MODE_SQL_DIR / self.sql_file).read_text(encoding="utf-8")


SPEC_PROJECT_OBJECTIVE = CacheSpec(
    name="project -> objectives (registry)",
    table="project_objective",
    columns=("mercury_project_id", "project_objective_id", "project_objective_name"),
    key_columns=("mercury_project_id", "project_objective_id"),
    query_index=0,
    sql_file="project_objective.sql",
)

SPEC_SRT_CTA = CacheSpec(
    name="srt -> cta",
    table="srt_cta",
    columns=("srt_id", "cta_id"),
    key_columns=("srt_id",),
    query_index=1,
    sql_file="srt_cta.sql",
)

SPEC_CTA_OBJECTIVE = CacheSpec(
    name="cta -> objective assignments",
    table="cta_objective",
    columns=("cta_id", "mercury_project_id", "project_objective_id", "project_objective_name"),
    key_columns=("cta_id", "mercury_project_id", "project_objective_id"),
    query_index=2,
    sql_file="cta_objective.sql",
)

SPEC_QUEUE = CacheSpec(
    name="rating queue -> objective",
    table="queue_objective",
    columns=("mercury_project_id", "rating_queue_name", "project_objective_id", "project_objective_name"),
    key_columns=("mercury_project_id", "rating_queue_name"),
    query_index=3,
    sql_file="queue_objective.sql",
)

SPEC_MARKET = CacheSpec(
    name="market -> objective",
    table="market_objective",
    columns=("mercury_project_id", "market", "project_objective_id", "project_objective_name"),
    key_columns=("mercury_project_id", "market"),
    query_index=4,
    sql_file="market_objective.sql",
)

SPEC_TARGET = CacheSpec(
    name="objective -> target",
    table="objective_target",
    columns=("mercury_project_id", "project_objective_id", "target"),
    key_columns=("mercury_project_id", "project_objective_id"),
    numeric_columns=("target",),
    query_index=5,
    sql_file="objective_target.sql",
)

SPECS = (SPEC_PROJECT_OBJECTIVE, SPEC_SRT_CTA, SPEC_CTA_OBJECTIVE, SPEC_QUEUE, SPEC_MARKET, SPEC_TARGET)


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


def _mercury_of(project_id) -> str | None:
    """The mercury project id of a pipeline identity.

    The cache tables are keyed by MERCURY project id (the warehouse does not know the
    pipeline's segments), while callers pass the pipeline id <mercury>-<segment>.
    Accepts either form."""
    norm = _norm_id(project_id)
    if norm is None:
        return None
    mercury, sep, segment = norm.rpartition("-")
    if sep and segment.isdigit():
        return mercury
    return norm


def _norm_market(value) -> str | None:
    if value is None or pd.isna(value):
        return None
    s = str(value).strip().upper()
    return s or None


def _norm_queue(value) -> str | None:
    """Queue names are matched case-insensitively with collapsed whitespace."""
    if value is None or pd.isna(value):
        return None
    s = " ".join(str(value).split()).lower()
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
        elif col == "rating_queue_name":
            out[col] = out[col].map(_norm_queue)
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
    sql_by_table = {s.table: s.load_sql() for s in SPECS}
    pending = {s.table for s in SPECS if SQL_TODO_MARKER in sql_by_table[s.table]}
    if pending:
        names = ", ".join(s.name for s in SPECS if s.table in pending)
        print(f"[objective_cache] NOTE: SQL still a placeholder for: {names} -> empty table(s)")
        logger.warning("Objective cache: placeholder SQL for %s - building empty table(s)", names)
    if pending == {s.table for s in SPECS} and not force:
        print("[objective_cache] SKIPPED: every query is still a placeholder")
        return False

    # Single Mode report for the whole pipeline: token and credentials come from .env
    # (MODE_REPORT_TOKEN, MODE_USERNAME, MODE_PASSWORD). The report must have at least
    # as many query slots as the highest query_index in SPECS.
    client = ModeClient(os.getenv("MODE_REPORT_TOKEN", ""), label="objective_cache")

    tmp_path = f"{DB_PATH}.tmp"
    if os.path.exists(tmp_path):
        os.remove(tmp_path)

    counts = {}
    try:
        conn = _connect(tmp_path)
        try:
            for spec in SPECS:
                if spec.table in pending:
                    df = pd.DataFrame(columns=list(spec.columns))
                else:
                    print(f"[objective_cache] refreshing {spec.name}...")
                    df = client.run_sql(sql_by_table[spec.table], query_index=spec.query_index)
                counts[spec.table] = _write_table(conn, spec, df)
                print(f"[objective_cache]   {counts[spec.table]} rows -> {spec.table}")

            conn.execute(
                "CREATE TABLE cache_meta (table_name TEXT PRIMARY KEY, row_count INTEGER, refreshed_at TEXT)"
            )
            refreshed_at = pd.Timestamp.now(tz="UTC").isoformat()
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


# ── The resolution black box ────────────────────────────────────────────────

class ObjectiveResolver:
    """Black box: (project_id, rater_id, rating_queue_name) -> project_objective.

    Waterfall, most specific signal first:
      1. "queue"            - the row's queue name maps in queue_objective (project-scoped)
      2. "single_objective" - the project has exactly one objective in the registry
      3. "contributor"      - srt -> cta -> assignments, intersected with the project's
                              objectives, leaves exactly one
      4. "unmapped_*"       - ambiguous / unknown rater / no usable signal, or "no_cache"

    Fast: the three per-project lookup tables are loaded from SQLite once, at
    construction, and every (rater, queue) resolution is memoised. Transparent: the
    returned rule names the step that decided, so callers can count them.
    """

    def __init__(self, pipeline_project_id):
        self.project = _mercury_of(pipeline_project_id)
        self.available = os.path.exists(DB_PATH)
        self.queue_map: dict = {}
        self.objectives: list = []
        self.rater_assignments: dict = {}
        self._memo: dict = {}

        if not (self.available and self.project):
            return

        rows = _query(
            "SELECT rating_queue_name, project_objective_id, project_objective_name "
            "FROM queue_objective WHERE mercury_project_id = ?",
            (self.project,),
        )
        self.queue_map = {r[0]: (r[1], r[2]) for r in rows}

        rows = _query(
            "SELECT project_objective_id, project_objective_name "
            "FROM project_objective WHERE mercury_project_id = ?",
            (self.project,),
        )
        self.objectives = [(r[0], r[1]) for r in rows]

        rows = _query(
            "SELECT s.srt_id, c.project_objective_id, c.project_objective_name "
            "FROM srt_cta s JOIN cta_objective c ON s.cta_id = c.cta_id "
            "WHERE c.mercury_project_id = ?",
            (self.project,),
        )
        for srt, obj_id, obj_name in rows:
            self.rater_assignments.setdefault(srt, set()).add((obj_id, obj_name))

    def resolve(self, rater_id, rating_queue_name=None) -> tuple:
        """-> (objective_id, objective_name, rule). UNMAPPED ids on the unmapped rules."""
        key = (_norm_id(rater_id), _norm_queue(rating_queue_name))
        hit = self._memo.get(key)
        if hit is None:
            hit = self._memo[key] = self._resolve(*key)
        return hit

    def _resolve(self, rater, queue) -> tuple:
        if not self.available:
            return (UNMAPPED, UNMAPPED, "no_cache")

        if queue is not None and queue in self.queue_map:
            obj_id, obj_name = self.queue_map[queue]
            return (obj_id, obj_name, "queue")

        if len(self.objectives) == 1:
            obj_id, obj_name = self.objectives[0]
            return (obj_id, obj_name, "single_objective")

        if rater is not None:
            assigned = self.rater_assignments.get(rater, set())
            if len(assigned) == 1:
                obj_id, obj_name = next(iter(assigned))
                return (obj_id, obj_name, "contributor")
            if len(assigned) > 1:
                return (UNMAPPED, UNMAPPED, "unmapped_ambiguous")
            return (UNMAPPED, UNMAPPED, "unmapped_unknown_rater")

        return (UNMAPPED, UNMAPPED, "unmapped_no_data")


# Per-process resolver cache, keyed by (project, cache-file mtime): a cache refresh
# (os.replace of the sqlite file) changes the mtime and transparently invalidates.
_RESOLVERS: dict = {}


def get_resolver(pipeline_project_id) -> ObjectiveResolver:
    try:
        stamp = os.path.getmtime(DB_PATH)
    except OSError:
        stamp = None
    key = (_mercury_of(pipeline_project_id), stamp)
    resolver = _RESOLVERS.get(key)
    if resolver is None:
        if len(_RESOLVERS) > 256:
            _RESOLVERS.clear()
        resolver = _RESOLVERS[key] = ObjectiveResolver(pipeline_project_id)
    return resolver


def lookup_market_objectives(pipeline_project_id: str, markets=None) -> dict:
    """{market: (objective_id, objective_name)} for the project. Pass `markets` to
    restrict the result and get a warning about the ones that do not resolve."""
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return {}

    rows = _query(
        "SELECT market, project_objective_id, project_objective_name "
        "FROM market_objective WHERE mercury_project_id = ?",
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
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return {}
    rows = _query(
        "SELECT project_objective_id, target FROM objective_target WHERE mercury_project_id = ?",
        (project,),
    )
    return {r[0]: r[1] for r in rows if r[1] is not None}


# ── DataFrame views (for DuckDB registration in the QL runner) ──────────────
#
# Same read-only queries as the lookup functions above, returned as typed (possibly
# empty) DataFrames so sql/levels/runner.py can register them as DuckDB views. The ids
# they contain are the cache's normalised ids: joining them against raw parquet columns
# is a best-effort fallback for pre-freezing parquet - the transform-time frozen column
# is the primary resolution path.

def contributor_map_df(pipeline_project_id) -> pd.DataFrame:
    """Columns: rater_id, project_objective_id, project_objective_name.

    The UNAMBIGUOUS slice of the black box: raters whose CTA assignments intersect the
    project's objectives in exactly one objective. Raters that would need the queue
    signal (or are ambiguous) are simply absent - this view is only the report-time
    fallback for pre-freezing parquet."""
    columns = ["rater_id", "project_objective_id", "project_objective_name"]
    resolver = get_resolver(pipeline_project_id)
    rows = [
        (rater, *next(iter(assigned)))
        for rater, assigned in resolver.rater_assignments.items()
        if len(assigned) == 1
    ]
    return pd.DataFrame(rows, columns=columns).astype("string")


def market_map_df(pipeline_project_id) -> pd.DataFrame:
    """Columns: market, project_objective_id, project_objective_name."""
    columns = ["market", "project_objective_id", "project_objective_name"]
    project = _mercury_of(pipeline_project_id)
    rows = [] if project is None else _query(
        "SELECT market, project_objective_id, project_objective_name "
        "FROM market_objective WHERE mercury_project_id = ?",
        (project,),
    )
    return pd.DataFrame(rows, columns=columns).astype("string")


def target_map_df(pipeline_project_id) -> pd.DataFrame:
    """Columns: project_objective_id (string), target (float64, 0-1 scale)."""
    columns = ["project_objective_id", "target"]
    project = _mercury_of(pipeline_project_id)
    rows = [] if project is None else _query(
        "SELECT project_objective_id, target FROM objective_target WHERE mercury_project_id = ?",
        (project,),
    )
    df = pd.DataFrame(rows, columns=columns)
    df["project_objective_id"] = df["project_objective_id"].astype("string")
    df["target"] = pd.to_numeric(df["target"], errors="coerce")
    return df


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
