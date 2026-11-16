"""Project-objective and target lookup cache + the objective resolution black box.

Seven mappings, all sourced from Mode Analytics:

  A0. project      -> its project_objectives  (registry; drives the single-objective shortcut)
  A1. srt_id       -> cta_id                  (rater_id in quality data -> unique contributor)
  A2. cta_id       -> objective assignments   (a contributor can have many, across projects)
  A3. rating_queue -> project_objective       (most specific signal, project-scoped)
  B.  project_objective -> market              (one row per objective; entry point for data
                                               that arrives already aggregated)
  C.  project_objective -> target             (the goal used to compute "raters above target")
  D.  project      -> display name/codename   (project_name is authoritative here - Mode's
                                               project_sl - the masterfile's _project_name is
                                               only a transitional fallback in
                                               ql_sync.write_ql_table while this query is
                                               unvalidated; see lookup_project_name())

Contributor resolution is NOT a single lookup but a waterfall, encapsulated by
ObjectiveResolver (the black box): input (project_id, rater_id, rating_queue_name),
output (objective_id, objective_name, rule) where `rule` names the step that decided:
contributor -> contributor_queue -> queue -> single_objective -> unmapped_*, each of the
ambiguous branches getting a final `*_status` tie-break (prefer the objective whose
po_status ranks best: Open > Paused > Hidden > Draft > Closed - PO_STATUS_RANK) plus a
`single_live_objective` shortcut (exactly one Open/Paused/Hidden objective in the
registry). The contributor's own (project-scoped) assignment is ground truth and is
checked first; queue only disambiguates a contributor with more than one assignment in
this project, or substitutes for an unknown/unassigned contributor - it never overrides
an unambiguous contributor match; status is only ever the LAST tie-break and never
filters anything (no cache table drops objectives by status - see the 2026-10 note on
PO_STATUS_RANK). Fast (per-project dicts loaded once, memoised resolutions) and
transparent (rule counts flow into ingestion reports).

Design notes (see docs/project-objective-plan.md):
  * Two-tier storage. The DURABLE tier is seven CSVs (one per table below) plus a
    manifest (refreshed_at + per-file rowcount/sha256), written to
    `STATE_CACHE_DIR_PATH` on the SharePoint-synced PIPELINE_ROOT_PATH tree - the same
    folder that already holds `queue_lookup_cache.csv`. The DERIVED tier is a small
    local SQLite mirror (`CACHE_DB_PATH`, off the synced tree - sqlite over a file sync
    is a corruption hazard) that lookups actually query. The pipeline's runtime can be
    an ephemeral container: the local sqlite can vanish between iterations, but the
    CSVs on SharePoint survive, so `ensure_local_cache()` just rebuilds the mirror
    instead of needing a fresh Mode pull.
  * Refresh (`refresh_cache`, called by `--cache-sync` / `--auto --refresh-cache`) is
    Mode -> CSV (atomic per file, `.tmp` + `os.replace`) -> manifest written LAST -> the
    same local rebuild as below. If Mode is unavailable the previous CSVs/manifest are
    left untouched.
  * Every plain iteration calls `ensure_local_cache()`: it compares the manifest's
    `refreshed_at` against the value recorded in the local sqlite's `cache_meta`. Equal
    -> no-op (so the sqlite's mtime, which the resolver cache is keyed on, does not
    change for nothing). Different -> rebuild the local sqlite from the CSVs, but only
    after verifying every CSV's sha256 + rowcount against the manifest - SharePoint
    syncs files one at a time, so a container can otherwise observe a mixed old/new
    set mid-sync. A verification failure keeps the previous local sqlite (stale, with a
    warning) rather than rebuilding from a half-synced set. No manifest at all (fresh
    SharePoint tree) keeps whatever local sqlite exists, or leaves lookups UNMAPPED if
    there is none either - same as today's cold-start behaviour.
  * Lookups never hit Mode or the CSVs. They only read the local sqlite mirror.

The SQL lives in pipeline_lib/sql/mode/ (one file per cache table, contract documented
there): each query only has to return the column aliases declared in the specs below,
so a query can be swapped without touching any other code. NOTE: cache tables are keyed
by MERCURY project id - the warehouse does not know the pipeline's segments; every
entry point accepts the pipeline id (<mercury>-<segment>) and derives the mercury key.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

import pipeline_lib.config as cfg
from pipeline_lib.lookups.mode_client import ModeClient, ModeQueryError

logger = logging.getLogger(__name__)

DB_PATH = cfg.CACHE_DB_PATH

# Folder hosting the Mode Analytics queries that populate the cache.
MODE_SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "mode"

# Durable CSV cache on the SharePoint-synced tree: one file per table below, plus a
# manifest written last. Prefixed so they are visually distinct from queue_lookup_cache.csv
# in the same STATE_CACHE_DIR_PATH folder.
CACHE_CSV_PREFIX = "objective_cache_"
MANIFEST_FILE = "cache_manifest.json"

# Marker row in the local sqlite's cache_meta: holds the manifest's refreshed_at, which
# is what ensure_local_cache() compares against to decide whether a rebuild is needed.
_MANIFEST_META_KEY = "_manifest"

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
    columns=("mercury_project_id", "project_objective_id", "project_objective_name", "po_status"),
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
    columns=("cta_id", "mercury_project_id", "project_objective_id", "project_objective_name", "po_status"),
    key_columns=("cta_id", "mercury_project_id", "project_objective_id"),
    query_index=2,
    sql_file="cta_objective.sql",
)

SPEC_QUEUE = CacheSpec(
    name="rating queue -> objective",
    table="queue_objective",
    columns=(
        "mercury_project_id", "rating_queue_name", "project_objective_id", "project_objective_name",
        "po_status",
    ),
    # NOT unique on (mercury_project_id, rating_queue_name): the same queue name can be
    # shared by more than one objective (see queue_objective.sql) - the resolver handles
    # ambiguity, same as cta_objective.
    key_columns=("mercury_project_id", "rating_queue_name", "project_objective_id"),
    query_index=3,
    sql_file="queue_objective.sql",
)

SPEC_MARKET = CacheSpec(
    name="objective -> market",
    table="market_objective",
    columns=(
        "mercury_project_id", "market", "project_objective_id", "project_objective_name",
        "po_status", "last_modified_date_utc",
    ),
    key_columns=("mercury_project_id", "project_objective_id"),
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

SPEC_PROJECT_REGISTRY = CacheSpec(
    name="project registry (display name / codename)",
    table="project_registry",
    columns=("mercury_project_id", "project_name", "project_codename"),
    key_columns=("mercury_project_id",),
    query_index=6,
    sql_file="project_registry.sql",
)

SPECS = (
    SPEC_PROJECT_OBJECTIVE, SPEC_SRT_CTA, SPEC_CTA_OBJECTIVE, SPEC_QUEUE, SPEC_MARKET,
    SPEC_TARGET, SPEC_PROJECT_REGISTRY,
)


# ── Objective status preference ─────────────────────────────────────────────
#
# Mercury's dim_project_objective.po_status, ranked (lower = preferred). Used ONLY as
# the last tie-break of the resolution waterfall and of the market -> objective
# lookup, never as a filter: no cache table drops objectives by status. A hard
# Open/Paused filter was considered and rejected (2026-10) because on the Appen
# account "Open" is nearly empty (16 objectives in 4 projects), "Paused" is the
# de-facto active status (326) and "Hidden" (324) is how many Falcon projects run -
# 10 of the 28 live masterfile projects have ONLY Hidden/Closed objectives, so a filter
# would have sent all their rows to UNMAPPED. Any status outside this map (or NULL,
# e.g. a cache CSV written before po_status existed) ranks last and ties with its
# peers, so a cache without statuses behaves exactly like before this tie-break.
PO_STATUS_RANK: dict = {"Open": 0, "Paused": 1, "Hidden": 2, "Draft": 3, "Closed": 4}
_PO_STATUS_UNKNOWN_RANK = len(PO_STATUS_RANK)

# The statuses an objective can have while still receiving work: what the
# `single_live_objective` shortcut counts. Deliberately the whole live class, not the
# best tier alone - a project with one Paused and four Hidden objectives has five
# candidates for an otherwise-unresolvable row, not one.
PO_LIVE_STATUSES: frozenset = frozenset({"Open", "Paused", "Hidden"})


def po_status_rank(status) -> int:
    if status is None or (isinstance(status, float) and pd.isna(status)):
        return _PO_STATUS_UNKNOWN_RANK
    return PO_STATUS_RANK.get(str(status).strip().capitalize(), _PO_STATUS_UNKNOWN_RANK)


def narrow_by_status(candidates: set, status_of: dict) -> set:
    """The subset of (objective_id, objective_name) candidates whose po_status ranks
    best (PO_STATUS_RANK). Unknown/NULL statuses rank last together, so a set with no
    status information comes back unchanged - this only ever shrinks a set when the
    statuses genuinely differ."""
    if len(candidates) <= 1:
        return candidates
    ranked = {c: po_status_rank(status_of.get(c[0])) for c in candidates}
    best = min(ranked.values())
    return {c for c, r in ranked.items() if r == best}


def _po_status_order_sql(column: str = "po_status") -> str:
    """SQLite ORDER BY expression implementing PO_STATUS_RANK over `column`."""
    whens = " ".join(f"WHEN '{k}' THEN {v}" for k, v in PO_STATUS_RANK.items())
    return f"CASE {column} {whens} ELSE {_PO_STATUS_UNKNOWN_RANK} END"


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


def _normalize_table_df(spec: CacheSpec, df: pd.DataFrame) -> pd.DataFrame:
    """Apply the spec's id/market/queue/target normalisation and dedup a raw Mode
    result. Shared by the CSV writer (fresh Mode pull) - the CSV then holds exactly
    the normalised values, so re-reading it back is a pure round-trip."""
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
    return out.reset_index(drop=True)


def _insert_table(conn: sqlite3.Connection, spec: CacheSpec, df: pd.DataFrame) -> int:
    """Write an already-normalised DataFrame into the (tmp) sqlite mirror."""
    out = df[list(spec.columns)]
    out.to_sql(spec.table, conn, if_exists="replace", index=False)
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{spec.table} ON {spec.table} "
        f"({', '.join(spec.key_columns)})"
    )
    return len(out)


# ── Durable CSV cache (SharePoint) ──────────────────────────────────────────

def _csv_path(table: str) -> str:
    return os.path.join(cfg.STATE_CACHE_DIR_PATH, f"{CACHE_CSV_PREFIX}{table}.csv")


def _manifest_path() -> str:
    return os.path.join(cfg.STATE_CACHE_DIR_PATH, MANIFEST_FILE)


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def _write_csv_atomic(path: str, df: pd.DataFrame) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = f"{path}.tmp"
    df.to_csv(tmp_path, index=False, encoding="utf-8")
    os.replace(tmp_path, path)


def _write_manifest(manifest: dict) -> None:
    path = _manifest_path()
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    os.replace(tmp_path, path)


def _read_manifest() -> dict | None:
    path = _manifest_path()
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError) as exc:
        logger.error("Cannot read objective cache manifest at %s: %s", path, exc)
        return None


def _load_table_csv(spec: CacheSpec, path: str) -> pd.DataFrame:
    """Read one durable-cache CSV back with an exact round-trip: every value is read as
    a raw string (dtype=str, keep_default_na=False) so ids that look numeric, or values
    like 'NA'/'None', are never coerced by pandas' default NA sniffing; an empty cell is
    the CSV's NULL and is restored to None here (and to float for the numeric column)."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
    df = df.reindex(columns=list(spec.columns))
    for col in spec.columns:
        is_blank = df[col].isna() | (df[col] == "")
        if col in spec.numeric_columns:
            df[col] = df[col].where(~is_blank, None).map(lambda v: float(v) if v is not None else None)
        else:
            df[col] = df[col].where(~is_blank, None)
    return df


def _local_manifest_refreshed_at() -> str | None:
    """The refreshed_at recorded in the local sqlite mirror at its last rebuild, or None
    if there is no local mirror (or it predates this marker)."""
    if not os.path.exists(DB_PATH):
        return None
    try:
        conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute(
            "SELECT refreshed_at FROM cache_meta WHERE table_name = ?", (_MANIFEST_META_KEY,)
        ).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return row[0] if row else None


def _rebuild_sqlite_from_csv(manifest: dict | None = None) -> bool:
    """Rebuild the local sqlite mirror from the durable CSVs, verified against the
    manifest first. All-or-nothing, same spirit as the old direct-from-Mode refresh:
    built in a .tmp file and swapped in only once every CSV checks out; any mismatch
    (missing file, sha256, or rowcount) leaves the previous local mirror untouched."""
    if manifest is None:
        manifest = _read_manifest()
    if manifest is None:
        return False

    refreshed_at = manifest.get("refreshed_at")
    tables_meta = manifest.get("tables", {})
    if not refreshed_at:
        logger.error("Objective cache manifest at %s is missing 'refreshed_at'", _manifest_path())
        return False

    dfs = {}
    for spec in SPECS:
        entry = tables_meta.get(spec.table)
        path = _csv_path(spec.table)
        if not entry or not os.path.exists(path):
            logger.warning("Objective cache CSV set incomplete: %s missing at %s", spec.table, path)
            return False
        if _sha256_file(path) != entry.get("sha256"):
            logger.warning(
                "Objective cache CSV checksum mismatch for %s (SharePoint sync mid-flight?)", spec.table
            )
            return False
        df = _load_table_csv(spec, path)
        if len(df) != entry.get("rows"):
            logger.warning(
                "Objective cache CSV row count mismatch for %s: manifest says %s, file has %s",
                spec.table, entry.get("rows"), len(df),
            )
            return False
        dfs[spec.table] = df

    tmp_path = f"{DB_PATH}.tmp"
    if os.path.exists(tmp_path):
        os.remove(tmp_path)

    counts = {}
    try:
        conn = _connect(tmp_path)
        try:
            for spec in SPECS:
                counts[spec.table] = _insert_table(conn, spec, dfs[spec.table])
            conn.execute(
                "CREATE TABLE cache_meta (table_name TEXT PRIMARY KEY, row_count INTEGER, refreshed_at TEXT)"
            )
            rows = [(t, n, refreshed_at) for t, n in counts.items()]
            rows.append((_MANIFEST_META_KEY, 0, refreshed_at))
            conn.executemany(
                "INSERT INTO cache_meta (table_name, row_count, refreshed_at) VALUES (?, ?, ?)",
                rows,
            )
            conn.commit()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        logger.error("Objective cache local rebuild failed: %s", exc)
        return False

    os.replace(tmp_path, DB_PATH)
    print(f"[objective_cache] local cache rebuilt from SharePoint CSVs: {counts}")
    logger.info("Objective cache local mirror rebuilt at %s (refreshed_at=%s): %s", DB_PATH, refreshed_at, counts)
    return True


def ensure_local_cache() -> str:
    """Make sure the local sqlite mirror reflects the durable CSV cache on SharePoint.

    Call this at the start of every plain --auto iteration (the local mirror can be
    wiped between iterations if the pipeline runs in an ephemeral container - the CSVs
    on SharePoint are what survives). Cheap when there is nothing to do: if the
    manifest's refreshed_at already matches what the local mirror was built from, this
    is a no-op (so the sqlite file's mtime, which the per-project resolver cache is
    keyed on, does not change for nothing).

    Returns one of "up-to-date", "rebuilt", "no-manifest", "stale" (verification against
    the manifest failed - previous local mirror, or nothing, is kept).
    """
    manifest = _read_manifest()
    if manifest is None:
        if os.path.exists(DB_PATH):
            print("[objective_cache] no manifest on SharePoint yet - keeping existing local cache")
        else:
            print("[objective_cache] no manifest and no local cache - objective lookups will resolve to UNMAPPED")
        logger.warning("Objective cache manifest not found at %s", _manifest_path())
        return "no-manifest"

    remote_refreshed_at = manifest.get("refreshed_at")
    if remote_refreshed_at and remote_refreshed_at == _local_manifest_refreshed_at():
        print(f"[objective_cache] local cache already up to date (refreshed {remote_refreshed_at})")
        return "up-to-date"

    if _rebuild_sqlite_from_csv(manifest):
        return "rebuilt"

    stale = " Previous local cache kept (stale)." if os.path.exists(DB_PATH) else " No local cache available."
    print(f"[objective_cache] WARNING: SharePoint CSV set incomplete/inconsistent with manifest - not rebuilt.{stale}")
    logger.warning("Objective cache local rebuild skipped: CSV set does not match manifest.%s", stale)
    return "stale"


def refresh_cache(force: bool = False) -> bool:
    """Refresh the whole cache from Mode: Mode -> durable CSVs on SharePoint (atomic per
    file) -> manifest (written last) -> local sqlite rebuild (same path as
    ensure_local_cache). Returns True once the local mirror reflects the fresh pull.

    All-or-nothing at each stage: a Mode failure leaves the previous CSVs/manifest/local
    mirror untouched; a CSV-write failure leaves the previous CSVs/manifest untouched
    too (the local mirror is only rebuilt after the manifest is written).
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

    normalized: dict[str, pd.DataFrame] = {}
    try:
        for spec in SPECS:
            if spec.table in pending:
                df = pd.DataFrame(columns=list(spec.columns))
            else:
                print(f"[objective_cache] refreshing {spec.name}...")
                df = client.run_sql(sql_by_table[spec.table], query_index=spec.query_index)
            normalized[spec.table] = _normalize_table_df(spec, df)
            print(f"[objective_cache]   {len(normalized[spec.table])} rows -> {spec.table}")
    except (ModeQueryError, ValueError) as exc:
        print(f"[objective_cache] FAILED: {exc}. Previous SharePoint cache kept (stale).")
        logger.error("Objective cache Mode refresh failed: %s", exc)
        return False

    try:
        tables_meta = {}
        for spec in SPECS:
            path = _csv_path(spec.table)
            _write_csv_atomic(path, normalized[spec.table])
            tables_meta[spec.table] = {
                "file": os.path.basename(path),
                "rows": len(normalized[spec.table]),
                "sha256": _sha256_file(path),
            }
        refreshed_at = pd.Timestamp.now(tz="UTC").isoformat()
        _write_manifest({"refreshed_at": refreshed_at, "tables": tables_meta})
    except OSError as exc:
        print(f"[objective_cache] FAILED writing SharePoint CSV cache: {exc}. Previous cache kept (stale).")
        logger.error("Objective cache CSV/manifest write failed: %s", exc)
        return False

    row_counts = {t: m["rows"] for t, m in tables_meta.items()}
    print(f"[objective_cache] SharePoint CSV cache refreshed: {row_counts}")
    status = ensure_local_cache()
    ok = status in ("rebuilt", "up-to-date")
    if not ok:
        logger.error("Objective cache refresh: CSVs/manifest written but local rebuild status=%s", status)
    return ok


def cache_summary() -> dict:
    """Row counts and refresh timestamp per table, or {} if there is no local cache yet."""
    if not os.path.exists(DB_PATH):
        return {}
    try:
        conn = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    except sqlite3.Error:
        return {}
    try:
        rows = conn.execute(
            "SELECT table_name, row_count, refreshed_at FROM cache_meta WHERE table_name != ?",
            (_MANIFEST_META_KEY,),
        ).fetchall()
    except sqlite3.Error:
        return {}
    finally:
        conn.close()
    return {r[0]: {"row_count": r[1], "refreshed_at": r[2]} for r in rows}


def drop_cache() -> None:
    """Delete the local sqlite mirror (it is rebuilt from the SharePoint CSVs by the
    next ensure_local_cache()/refresh_cache() call - it is a derived artifact, not the
    durable copy of the data).

    A locked file is reported, not raised: on Windows an sqlite file still held open by
    another process cannot be removed, and this is a convenience utility - the next
    rebuild writes a fresh copy and swaps it in anyway.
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


_TABLE_COLUMNS_MEMO: dict = {}


def _table_has_column(table: str, column: str) -> bool:
    """Whether the local sqlite mirror's `table` carries `column`. Guards the optional
    `po_status` column (added 2026-10): a mirror rebuilt from older CSVs, or not yet
    rebuilt after the upgrade, lacks it and must keep working (status-blind) rather than
    fail every lookup with a sqlite error. Memoised per cache-file version."""
    try:
        stamp = os.path.getmtime(DB_PATH)
    except OSError:
        return False
    key = (stamp, table)
    cols = _TABLE_COLUMNS_MEMO.get(key)
    if cols is None:
        if len(_TABLE_COLUMNS_MEMO) > 64:
            _TABLE_COLUMNS_MEMO.clear()
        cols = _TABLE_COLUMNS_MEMO[key] = {r[1] for r in _query(f"PRAGMA table_info({table})", ())}
    return column in cols


# ── The resolution black box ────────────────────────────────────────────────

class ObjectiveResolver:
    """Black box: (project_id, rater_id, rating_queue_name) -> project_objective.

    Contributor-first waterfall (the contributor's own assignment is ground truth;
    queue is a fallback/disambiguator, never an override):
      1. "contributor"       - srt -> cta -> cta_objective assignments, already scoped to
                               this project (the join below filters on mercury_project_id),
                               leaves exactly one project_objective_id
      2. "contributor_queue" - the contributor's assignments left more than one
                               project_objective_id (real ambiguity - e.g. the same
                               contributor assigned to both a parent objective and one of
                               its own sub-objectives); a queue name can ALSO map to more
                               than one objective (queue_objective is not deduplicated
                               either - the same queue name can be shared across markets),
                               so this intersects the contributor's candidates with the
                               queue's candidates and only resolves if exactly one id
                               survives - it breaks the tie without overriding an
                               unambiguous contributor match
      3. "queue"              - the contributor is unknown, or known but has no assignment
                               for this project (no cta_objective row) - fall back to the
                               row's queue name mapping in queue_objective (project-scoped);
                               resolves only if the queue name maps to exactly one objective
      4. "single_objective"   - still nothing: the project has exactly one objective in the
                               registry, so every row belongs to it
      5. "unmapped_*"         - ambiguous (contributor, or queue with no contributor to
                               narrow it - "unmapped_ambiguous_queue") / unknown rater / no
                               usable signal, or "no_cache"

    Contributor/queue CONFLICT (2026-10): when the rater's assignments and the queue the
    row was rated in share NO objective, the assignment is stale for this work - typically
    a contributor moved to a new objective of the same market whose new CP carries no CTA,
    so the CTA still points at the old (often Closed) objective (Stonecoal: CTA on the
    Closed Spanish-Colombia PO, queue serving the live Spanish-Colombia PO). The market
    bridges the two: the queue's candidates are narrowed to the market(s) of the rater's
    assignments ("contributor_market_queue", or "..._status" after the status tie-break).
    If no queue candidate shares a market, the contributor branch runs as before. Never
    fires when the queue confirms one of the assignments or when there is no queue.
    (Mercury's live CP was rejected as the signal: it does not say where the rater
    actually works - see the reverted cta_objective inheritance, Ogden 2026-10.)

    Status tie-break (2026-10, PO_STATUS_RANK - Open > Paused > Hidden > Draft > Closed):
    whenever one of the branches above is left with MORE than one candidate, the
    candidates are narrowed to the best-ranked po_status before giving up; a single
    survivor resolves under the same rule name suffixed "_status"
    ("contributor_status" when only the assignments were narrowed,
    "contributor_queue_status" when the contributor/queue overlap was,
    "queue_status" for a shared queue name with no contributor signal). Likewise
    "single_live_objective" is the single-objective shortcut counting only the
    Open/Paused/Hidden objectives (PO_LIVE_STATUSES) when the registry holds more than
    one. Status never overrides a resolution the other signals already made, and never
    excludes an objective: a cache without po_status (older CSVs) ranks everything
    equal and resolves exactly as before.

    Segment scope (2026-11, DSL key `objective_scope`, see normalize_objective_scope()):
    an optional name filter that restricts EVERY candidate set above (registry, rater
    assignments, queue map) to the objectives one pipeline segment can belong to. Built
    for segments that are a separate workflow inside a shared Mercury project whose
    raters are assigned to both the main and the workflow-specific objective of the
    same market with the same status (Waxmallow VSR MOS: "English-United States" and
    "English-United States(VSR MOS)", both Hidden) - no signal in the data can tell
    them apart, only which segment the file arrived in. Unlike the status tie-break it
    is a FILTER: out-of-scope objectives are never candidates. A rater whose
    assignments are all out of scope falls through to queue / single-objective like a
    rater with no assignment, and lands on "unmapped_out_of_scope" if nothing resolves.

    Fast: the three per-project lookup tables are loaded from SQLite once, at
    construction, and every (rater, queue) resolution is memoised. Transparent: the
    returned rule names the step that decided, so callers can count them.
    """

    def __init__(self, pipeline_project_id, scope=None):
        self.project = _mercury_of(pipeline_project_id)
        self.scope = normalize_objective_scope(scope)
        self.raters_out_of_scope: set = set()
        self.available = os.path.exists(DB_PATH)
        self.queue_map: dict = {}
        self.objectives: list = []
        self.rater_assignments: dict = {}
        self.rater_cta_id: dict = {}
        # {objective_id: po_status} for every objective this project's cache rows
        # mention (registry first, then assignment/queue rows) - the status tie-break's
        # raw material. Empty on a mirror without the po_status column.
        self.objective_status: dict = {}
        # {objective_id: market} - the bridge for a contributor/queue conflict.
        self.objective_market: dict = {}
        self._memo: dict = {}
        # None = not recording (the default/fast path). While recording, resolve()
        # also mirrors every (rater, queue) -> outcome it decides (memo hits included)
        # into this dict, so a caller with no visibility into a reshape module's
        # internals (preaggregated_engine) can still recover exactly which resolutions
        # happened for one transform item - see start_recording()/stop_recording().
        self._recording = None

        if not self.available:
            msg = (
                f"[objective_cache] WARNING: cache not available at {DB_PATH} - every "
                f"objective/market lookup for project {pipeline_project_id} will resolve to "
                "UNMAPPED (rule 'no_cache'). Run --cache-sync (needs MODE_* credentials in "
                ".env) to build it."
            )
            print(msg)
            logger.warning(msg)
        if not (self.available and self.project):
            return

        rows = _query(
            "SELECT rating_queue_name, project_objective_id, project_objective_name "
            "FROM queue_objective WHERE mercury_project_id = ?",
            (self.project,),
        )
        # A queue name can legitimately map to more than one objective (even across
        # markets - see queue_objective.sql), so each entry is a set of candidates, not
        # a single tuple.
        for queue_name, obj_id, obj_name in rows:
            self.queue_map.setdefault(queue_name, set()).add((obj_id, obj_name))

        rows = _query(
            "SELECT project_objective_id, project_objective_name "
            "FROM project_objective WHERE mercury_project_id = ?",
            (self.project,),
        )
        self.objectives = [(r[0], r[1]) for r in rows]

        rows = _query(
            "SELECT s.srt_id, s.cta_id, c.project_objective_id, c.project_objective_name "
            "FROM srt_cta s JOIN cta_objective c ON s.cta_id = c.cta_id "
            "WHERE c.mercury_project_id = ?",
            (self.project,),
        )
        for srt, cta_id, obj_id, obj_name in rows:
            self.rater_assignments.setdefault(srt, set()).add((obj_id, obj_name))
            self.rater_cta_id[srt] = cta_id

        self._load_objective_statuses()

        rows = _query(
            "SELECT project_objective_id, market FROM market_objective "
            "WHERE mercury_project_id = ? AND market IS NOT NULL",
            (self.project,),
        )
        for obj_id, market in rows:
            self.objective_market.setdefault(obj_id, str(market).strip().upper())

        if self.scope:
            self._apply_scope(pipeline_project_id)

    def _apply_scope(self, pipeline_project_id) -> None:
        """Drop every out-of-scope objective from the candidate sets (see class docstring)."""
        keep = lambda pair: objective_in_scope(pair[1], self.scope)  # noqa: E731
        before = len(self.objectives)
        self.objectives = [o for o in self.objectives if keep(o)]
        if before and not self.objectives:
            # A scope that leaves the registry empty is a config error (typo, renamed
            # objectives) - every row would silently go UNMAPPED, so fail the item.
            raise ValueError(
                f"objective_scope {self.scope} matches none of the {before} objectives of "
                f"{pipeline_project_id} ({self.project})"
            )
        for rater in list(self.rater_assignments):
            scoped = {o for o in self.rater_assignments[rater] if keep(o)}
            if not scoped:
                self.raters_out_of_scope.add(rater)
                del self.rater_assignments[rater]
            else:
                self.rater_assignments[rater] = scoped
        for queue in list(self.queue_map):
            scoped = {o for o in self.queue_map[queue] if keep(o)}
            if scoped:
                self.queue_map[queue] = scoped
            else:
                del self.queue_map[queue]

    def _load_objective_statuses(self) -> None:
        for table in ("project_objective", "cta_objective", "queue_objective"):
            if not _table_has_column(table, "po_status"):
                continue
            rows = _query(
                f"SELECT project_objective_id, po_status FROM {table} "
                "WHERE mercury_project_id = ? AND po_status IS NOT NULL",
                (self.project,),
            )
            for obj_id, status in rows:
                self.objective_status.setdefault(obj_id, status)

    def objective_status_of(self, objective_id) -> str | None:
        """The cached po_status of an objective of this project, or None if unknown."""
        return self.objective_status.get(objective_id)

    def resolve(self, rater_id, rating_queue_name=None) -> tuple:
        """-> (objective_id, objective_name, rule). UNMAPPED ids on the unmapped rules."""
        key = (_norm_id(rater_id), _norm_queue(rating_queue_name))
        hit = self._memo.get(key)
        if hit is None:
            hit = self._memo[key] = self._resolve(*key)
        if self._recording is not None:
            self._recording[key] = hit
        return hit

    def start_recording(self) -> None:
        """Begin/reset capture of every (rater, queue) -> outcome this resolver
        decides via resolve(), memo hits included. For callers with no line of sight
        into what a reshape module resolves internally (preaggregated_engine's
        objective-resolution traceability) - see stop_recording()."""
        self._recording = {}

    def stop_recording(self) -> dict:
        """Return the {(norm_rater, norm_queue): (objective_id, objective_name, rule)}
        dict captured since the last start_recording(), and turn recording back off.
        {} if start_recording() was never called or nothing resolved meanwhile."""
        recording = self._recording or {}
        self._recording = None
        return recording

    def rater_detail(self, rater_id) -> tuple:
        """(cta_id, sorted [(objective_id, objective_name), ...]) for a rater, project-
        scoped - the raw material behind a "contributor"/"contributor_queue" decision
        (or its absence). (None, []) for an unknown rater or one with no assignment
        for this project. For traceability/reporting only - resolve() is still the
        only method that decides an outcome."""
        rater = _norm_id(rater_id)
        if rater is None:
            return (None, [])
        cta_id = self.rater_cta_id.get(rater)
        candidates = sorted(self.rater_assignments.get(rater, set()))
        return (cta_id, candidates)

    def _resolve(self, rater, queue) -> tuple:
        if not self.available:
            return (UNMAPPED, UNMAPPED, "no_cache")

        # 1-2. Contributor first: the assignment is already project-scoped (the
        # cta_objective join in __init__ filters on mercury_project_id), so a single
        # candidate here is ground truth - no other signal is consulted.
        if rater is not None:
            assigned = self.rater_assignments.get(rater, set())
            if assigned and queue is not None and queue in self.queue_map:
                queued = self.queue_map[queue]
                if not (assigned & queued):
                    # Conflict: the assignment does not cover the queue the rater
                    # worked in - bridge through the market (see class docstring).
                    markets = {self.objective_market.get(oid) for oid, _ in assigned} - {None}
                    bridged = {c for c in queued if self.objective_market.get(c[0]) in markets}
                    rule = "contributor_market_queue"
                    if len(bridged) > 1:
                        bridged, rule = narrow_by_status(bridged, self.objective_status), rule + "_status"
                    if len(bridged) == 1:
                        obj_id, obj_name = next(iter(bridged))
                        return (obj_id, obj_name, rule)
            if len(assigned) == 1:
                obj_id, obj_name = next(iter(assigned))
                return (obj_id, obj_name, "contributor")
            if len(assigned) > 1:
                pool, rule = assigned, "contributor_status"
                if queue is not None and queue in self.queue_map:
                    # Both sides can be ambiguous now (a queue name can map to more
                    # than one objective too) - narrow to the intersection.
                    overlap = assigned & self.queue_map[queue]
                    if len(overlap) == 1:
                        obj_id, obj_name = next(iter(overlap))
                        return (obj_id, obj_name, "contributor_queue")
                    if len(overlap) > 1:
                        pool, rule = overlap, "contributor_queue_status"
                # Last tie-break: the best-ranked po_status among what is left (the
                # overlap if the queue narrowed anything, else the raw assignments).
                narrowed = narrow_by_status(pool, self.objective_status)
                if len(narrowed) == 1:
                    obj_id, obj_name = next(iter(narrowed))
                    return (obj_id, obj_name, rule)
                return (UNMAPPED, UNMAPPED, "unmapped_ambiguous")

        # 3-4. No usable contributor signal (unknown rater, or known but with no
        # assignment for this project): fall back to queue, then to the
        # single-objective shortcut.
        if queue is not None and queue in self.queue_map:
            candidates = self.queue_map[queue]
            if len(candidates) == 1:
                obj_id, obj_name = next(iter(candidates))
                return (obj_id, obj_name, "queue")
            narrowed = narrow_by_status(candidates, self.objective_status)
            if len(narrowed) == 1:
                obj_id, obj_name = next(iter(narrowed))
                return (obj_id, obj_name, "queue_status")
            return (UNMAPPED, UNMAPPED, "unmapped_ambiguous_queue")

        if len(self.objectives) == 1:
            obj_id, obj_name = self.objectives[0]
            return (obj_id, obj_name, "single_objective")
        live = [
            o for o in self.objectives
            if str(self.objective_status.get(o[0]) or "").strip().capitalize() in PO_LIVE_STATUSES
        ]
        if len(live) == 1:
            obj_id, obj_name = live[0]
            return (obj_id, obj_name, "single_live_objective")

        if rater is not None:
            if rater in self.raters_out_of_scope:
                return (UNMAPPED, UNMAPPED, "unmapped_out_of_scope")
            return (UNMAPPED, UNMAPPED, "unmapped_unknown_rater")

        return (UNMAPPED, UNMAPPED, "unmapped_no_data")


def build_resolution_detail(resolver: "ObjectiveResolver", resolved: dict) -> list:
    """Turn a {(rater, queue): (objective_id, objective_name, rule)} mapping - either
    transform_rawdata.apply_objective_mapping's own dict (granular/eval path) or an
    ObjectiveResolver.stop_recording() capture (PREAGGREGATED path, see
    preaggregated_engine.py) - into the traceability entries written to the
    *_po-resolution_<ts>.jsonl file (transform_rawdata.generate_report()). One entry
    per distinct (rater, queue) pair actually resolved, never per row. Answers, for any
    contributor: which rule decided, whether their own CTA assignment was ambiguous
    (more than one PO candidate), and whether the queue/workstream mapping was
    consulted to break the tie. For reporting only - never fed back into resolution.
    """
    detail = []
    for (rater, queue), (obj_id, obj_name, rule) in resolved.items():
        cta_id, candidates = resolver.rater_detail(rater)
        detail.append({
            "resolution_kind": "rater_queue",
            "rater_id": None if pd.isna(rater) else str(rater),
            "rating_queue_name": None if pd.isna(queue) else str(queue),
            "cta_id": cta_id,
            "resolved_objective_id": obj_id,
            "resolved_objective_name": obj_name,
            "rule": rule,
            "po_candidates": [name for _, name in candidates],
            "po_candidate_statuses": [resolver.objective_status_of(oid) for oid, _ in candidates],
            "workstream_used_to_disambiguate": rule in (
                "contributor_queue", "contributor_queue_status", "queue", "queue_status",
                "contributor_market_queue", "contributor_market_queue_status",
            ),
            "status_used_to_disambiguate": rule.endswith("_status") or rule == "single_live_objective",
        })
    detail.sort(key=lambda d: (d["rater_id"] or "", d["rating_queue_name"] or ""))
    return detail


def build_market_resolution_detail(recording: dict) -> list:
    """Turn a start_market_recording()/stop_market_recording() capture into
    *_po-resolution_<ts>.jsonl entries - the market-based counterpart of
    build_resolution_detail(), for PREAGGREGATED sources that carry only a
    market/workflow string and no rater/queue identity at all (e.g. Teapot's
    lookup_objective_for_market() path - see that function's docstring for why no
    rater/queue waterfall applies here). One entry per distinct market actually
    resolved. "rule" is "single_candidate" (exactly one objective ever claimed this
    market - nothing to disambiguate), "status_rank" or "most_recently_modified" (more
    than one did; the corresponding tie-break in lookup_objective_for_market() actually
    fired - "ambiguous" is true), or "unmapped" (no objective in the registry claims
    this market at all). For reporting only - never fed back into the resolution itself.
    """
    detail = []
    for entry in recording.values():
        detail.append({
            "resolution_kind": "market",
            "market": entry["market"],
            "resolved_objective_id": entry["resolved_objective_id"],
            "resolved_objective_name": entry["resolved_objective_name"],
            "rule": entry["rule"],
            "po_candidates": entry["po_candidates"],
            "po_candidate_statuses": entry.get("po_candidate_statuses", []),
            "ambiguous": entry["rule"] in ("status_rank", "most_recently_modified"),
        })
    detail.sort(key=lambda d: d["market"] or "")
    return detail


# Per-process resolver cache, keyed by (project, cache-file mtime): a cache refresh
# (os.replace of the sqlite file) changes the mtime and transparently invalidates.
_RESOLVERS: dict = {}


OBJECTIVE_SCOPE_KEYS = ("name_contains", "name_excludes")


def normalize_objective_scope(raw) -> tuple | None:
    """Validate the DSL `objective_scope` value -> hashable ((key, (lowered, ...)), ...)
    or None when absent/empty. Shape: {"name_contains": [str, ...], "name_excludes":
    [str, ...]}, both optional, case-insensitive substrings of project_objective_name;
    an objective is in scope iff it contains at least one name_contains entry (when
    given) and none of the name_excludes ones. Anything else raises ValueError: a
    filter the config asks for but can't run must fail the item, never be ignored."""
    if raw is None:
        return None
    if isinstance(raw, tuple):  # already normalised
        return raw or None
    if not isinstance(raw, dict):
        raise ValueError(f"objective_scope must be an object, got {type(raw).__name__}")
    unknown = sorted(set(raw) - set(OBJECTIVE_SCOPE_KEYS))
    if unknown:
        raise ValueError(f"objective_scope has unknown key(s) {unknown} (allowed: {list(OBJECTIVE_SCOPE_KEYS)})")
    out = []
    for key in OBJECTIVE_SCOPE_KEYS:
        values = raw.get(key)
        if values is None:
            continue
        if isinstance(values, str):
            values = [values]
        if not isinstance(values, list) or not values or \
                not all(isinstance(v, str) and v.strip() for v in values):
            raise ValueError(f"objective_scope.{key} must be a non-empty list of non-empty strings")
        out.append((key, tuple(sorted({v.strip().lower() for v in values}))))
    return tuple(out) or None


def objective_in_scope(objective_name, scope) -> bool:
    """True if an objective name passes a normalize_objective_scope() filter."""
    if not scope:
        return True
    name = str(objective_name or "").lower()
    rules = dict(scope)
    if "name_contains" in rules and not any(s in name for s in rules["name_contains"]):
        return False
    return not any(s in name for s in rules.get("name_excludes", ()))


def get_resolver(pipeline_project_id, scope=None) -> ObjectiveResolver:
    """Cached resolver for a project; `scope` is the segment's DSL objective_scope (raw
    dict or normalised) - part of the cache key, so two segments of one Mercury project
    with different scopes never share a resolver."""
    scope = normalize_objective_scope(scope)
    try:
        stamp = os.path.getmtime(DB_PATH)
    except OSError:
        stamp = None
    key = (_mercury_of(pipeline_project_id), stamp, scope)
    resolver = _RESOLVERS.get(key)
    if resolver is None:
        if len(_RESOLVERS) > 256:
            _RESOLVERS.clear()
        resolver = _RESOLVERS[key] = ObjectiveResolver(pipeline_project_id, scope)
    return resolver


def lookup_market_objectives(pipeline_project_id: str) -> dict:
    """{objective_id: market} for the project. Keyed by objective_id (not market): two
    objectives of the same project can legitimately share a market (e.g. a rubric split
    leaving an old and a new objective both active), so market is only ever resolved
    from the specific objective_id a caller already has - never the other way round."""
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return {}

    rows = _query(
        "SELECT project_objective_id, market "
        "FROM market_objective WHERE mercury_project_id = ?",
        (project,),
    )
    return {r[0]: r[1] for r in rows}


def _market_order_by() -> str:
    """The market -> objective tie-break order: best po_status rank first
    (PO_STATUS_RANK), most recently modified within a tier. Status-blind (recency only)
    on a mirror whose market_objective table predates the po_status column."""
    if _table_has_column("market_objective", "po_status"):
        return f"ORDER BY {_po_status_order_sql()}, last_modified_date_utc DESC"
    return "ORDER BY last_modified_date_utc DESC"


def _market_objective_candidates(pipeline_project_id: str, market: str) -> list:
    """[(objective_id, objective_name, po_status), ...] every objective of the project
    that claims this market, in tie-break order (best status rank first, most recently
    modified within a tier - see _market_order_by) - the raw material behind
    lookup_objective_for_market()'s decision (and its traceability capture, see
    start_market_recording()). [] when the project or market don't resolve. po_status
    is None on a mirror without that column."""
    project = _mercury_of(pipeline_project_id)
    norm = _norm_market(market)
    if project is None or norm is None:
        return []
    status_col = "po_status" if _table_has_column("market_objective", "po_status") else "NULL"
    rows = _query(
        f"SELECT project_objective_id, project_objective_name, {status_col} FROM market_objective "
        f"WHERE mercury_project_id = ? AND market = ? {_market_order_by()}",
        (project, norm),
    )
    return [(r[0], r[1], r[2]) for r in rows]


# None = not recording (the default/fast path); a dict while active - see
# start_market_recording(). Module-level (not per-resolver) because, unlike the
# rater/queue waterfall, this lookup has no per-project object to hang state off of -
# it's a bare function called straight from a reshape module (e.g. Teapot).
_MARKET_RECORDING: dict | None = None


def start_market_recording() -> None:
    """Begin/reset capture of every market -> outcome lookup_objective_for_market()
    decides, for callers with no line of sight into what a reshape module resolves
    internally (preaggregated_engine's objective-resolution traceability) - mirrors
    ObjectiveResolver.start_recording() for the rater/queue waterfall. See
    stop_market_recording()."""
    global _MARKET_RECORDING
    _MARKET_RECORDING = {}


def stop_market_recording() -> dict:
    """Return the {(pipeline_project_id, norm_market): {...}} dict captured since the
    last start_market_recording(), and turn recording back off. {} if never started
    or nothing resolved meanwhile."""
    global _MARKET_RECORDING
    recording = _MARKET_RECORDING or {}
    _MARKET_RECORDING = None
    return recording


def lookup_objective_for_market(pipeline_project_id: str, market: str) -> tuple:
    """(objective_id, objective_name) for a market, case-insensitive - the reverse of
    lookup_market_objectives(), for aggregated sources that carry only a market/workflow
    string and no rater/queue identity to resolve against (e.g. Teapot). When more than
    one objective of the project shares this market (a rubric split leaving an old and a
    new objective both active is the known case), there is no signal in this kind of
    source to disambiguate, so two tie-breaks apply in order: the objective whose
    po_status ranks best wins (PO_STATUS_RANK - rule "status_rank"; the typical split
    leaves the old objective Closed and the new one Paused/Hidden), and within a tier
    the most recently modified one (rule "most_recently_modified", the only tie-break
    before 2026-10). Unresolved -> (None, None)."""
    candidates = _market_objective_candidates(pipeline_project_id, market)
    if not candidates:
        result = (None, None)
        rule = "unmapped"
    else:
        result = candidates[0][:2]
        if len(candidates) == 1:
            rule = "single_candidate"
        elif po_status_rank(candidates[0][2]) < po_status_rank(candidates[1][2]):
            rule = "status_rank"
        else:
            rule = "most_recently_modified"

    if _MARKET_RECORDING is not None:
        norm = _norm_market(market)
        _MARKET_RECORDING[(pipeline_project_id, norm)] = {
            "market": market,
            "resolved_objective_id": result[0],
            "resolved_objective_name": result[1],
            "rule": rule,
            "po_candidates": [name for _, name, _ in candidates],
            "po_candidate_statuses": [status for _, _, status in candidates],
        }

    return result


def market_to_objective_map(pipeline_project_id: str) -> dict:
    """{market: objective_id} for the whole project in one query - the bulk form of
    lookup_objective_for_market(), same tie-break (best po_status rank, then most
    recently modified) when more than one objective shares a market. Used for cache A
    vs cache B cross-consistency checks over a whole column at once."""
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return {}
    rows = _query(
        "SELECT market, project_objective_id FROM market_objective "
        f"WHERE mercury_project_id = ? {_market_order_by()}",
        (project,),
    )
    result = {}
    for market, obj_id in rows:
        result.setdefault(market, obj_id)
    return result


OBJECTIVE_TARGETS_DEFAULT_KEY = "*"


def normalize_objective_targets(raw) -> dict | None:
    """Validate the DSL `objective_targets` value -> {MARKET (upper-cased) or "*": target
    on a 0-1 scale}, or None when absent/empty.

    Shape: {"EN-US": 90, "EN-PH": 0.9, "*": 85} - keys are markets as the cache's
    objective -> market table spells them (matched case-insensitively), "*" covers every
    other objective of the project; values are on the 0-100 or the 0-1 scale (same
    normalisation as Mercury's own targets: > 1 means a percentage). Anything else
    raises ValueError: a target the config asks for but can't apply must fail the item,
    never be ignored."""
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(f"objective_targets must be an object, got {type(raw).__name__}")
    out = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"objective_targets has an empty or non-string key: {key!r}")
        # bool is an int subclass: reject it explicitly (true would read as 1 -> 100%).
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"objective_targets[{key!r}] must be a number, got {value!r}")
        target = _normalise_target(value)
        if target is None or not 0 < target <= 1:
            raise ValueError(
                f"objective_targets[{key!r}] = {value!r} is out of range "
                "(expected 0 < target <= 100, or <= 1 on the 0-1 scale)"
            )
        norm_key = key.strip().upper()
        if norm_key in out:
            raise ValueError(f"objective_targets has duplicate key {key!r} (keys are case-insensitive)")
        out[norm_key] = target
    return out or None


def _apply_target_fallback(pipeline_project_id: str, mercury_targets: dict, objective_targets) -> dict:
    """Fill the objectives Mercury gives no Quality target with the DSL `objective_targets`
    fallback (2026-11, FOB-668). Mercury always wins: an objective that already has a
    cached target is never touched. The market of each objective comes from cache B
    (keyed by objective_id, so two objectives sharing a market both get it); an
    objective with no market in the cache can only take the "*" default.

    Returns a new {objective_id: target} dict; `mercury_targets` is not modified."""
    fallback = normalize_objective_targets(objective_targets)
    if not fallback:
        return dict(mercury_targets)
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return dict(mercury_targets)

    objective_market = {
        obj_id: (str(market).strip().upper() if market is not None else None)
        for obj_id, market in lookup_market_objectives(pipeline_project_id).items()
    }
    objective_ids = {
        r[0] for r in _query(
            "SELECT project_objective_id FROM project_objective WHERE mercury_project_id = ?",
            (project,),
        )
    } | set(objective_market)

    unknown = sorted(
        k for k in fallback
        if k != OBJECTIVE_TARGETS_DEFAULT_KEY and k not in set(objective_market.values())
    )
    if unknown:
        logger.warning(
            "objective_targets for %s: market(s) %s match no objective of project %s "
            "(cache markets: %s) - ignored",
            pipeline_project_id, unknown, project,
            sorted({m for m in objective_market.values() if m}),
        )

    merged = dict(mercury_targets)
    filled = {}
    for obj_id in sorted(objective_ids):
        if merged.get(obj_id) is not None:
            continue
        market = objective_market.get(obj_id)
        target = fallback.get(market) if market else None
        if target is None:
            target = fallback.get(OBJECTIVE_TARGETS_DEFAULT_KEY)
        if target is not None:
            merged[obj_id] = target
            filled[obj_id] = (market, target)
    if filled:
        logger.info(
            "objective_targets fallback for %s: %d objective(s) without a Mercury Quality "
            "target filled from the DSL: %s",
            pipeline_project_id, len(filled),
            ", ".join(f"{oid} ({m or '*'}={t:.2f})" for oid, (m, t) in filled.items()),
        )
    return merged


def lookup_objective_targets(pipeline_project_id: str, objective_targets=None) -> dict:
    """{objective_id: target} on a 0-1 scale for every objective of the project.

    `objective_targets` is the segment's raw DSL `objective_targets` value (see
    normalize_objective_targets): it only fills objectives Mercury has no target for."""
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return {}
    rows = _query(
        "SELECT project_objective_id, target FROM objective_target WHERE mercury_project_id = ?",
        (project,),
    )
    targets = {r[0]: r[1] for r in rows if r[1] is not None}
    return _apply_target_fallback(pipeline_project_id, targets, objective_targets)


def lookup_project_name(pipeline_project_id: str) -> str | None:
    """The project's display name from Mode's project registry (cache table D), or None
    if unresolved (no cache, project absent, or the query is still <<FILL IN>>/unvalidated).

    Authoritative source for `project_name` as written by ql_sync.write_ql_table; callers
    fall back to the masterfile's `_project_name` column only when this returns None."""
    project = _mercury_of(pipeline_project_id)
    if project is None:
        return None
    rows = _query(
        "SELECT project_name FROM project_registry WHERE mercury_project_id = ?",
        (project,),
    )
    return rows[0][0] if rows and rows[0][0] else None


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
    project's objectives in exactly one objective (after the po_status tie-break, same
    as the resolver's "contributor"/"contributor_status" rules). Raters that would need
    the queue signal (or stay ambiguous) are simply absent - this view is only the
    report-time fallback for pre-freezing parquet."""
    columns = ["rater_id", "project_objective_id", "project_objective_name"]
    resolver = get_resolver(pipeline_project_id)
    rows = []
    for rater, assigned in resolver.rater_assignments.items():
        narrowed = narrow_by_status(assigned, resolver.objective_status)
        if len(narrowed) == 1:
            rows.append((rater, *next(iter(narrowed))))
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


def target_map_df(pipeline_project_id, objective_targets=None) -> pd.DataFrame:
    """Columns: project_objective_id (string), target (float64, 0-1 scale).

    Same content as lookup_objective_targets(), DSL `objective_targets` fallback
    included - this view is what every level_*.sql target panel joins."""
    columns = ["project_objective_id", "target"]
    rows = list(lookup_objective_targets(pipeline_project_id, objective_targets).items())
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
