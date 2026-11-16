"""STAGING - Falcon-based contributor -> market resolution (post-Mercury).

Mercury is being deprecated: there will be no mercury_project_id, no project objectives
and no CTA assignments to resolve against. This module stages the replacement procedure
built on the Falcon tables reachable through Mode, WITHOUT touching the production
resolver (objective_cache.ObjectiveResolver) or anything the pipeline freezes into the
eval rows. Nothing in main.py / transform_rawdata.py imports it: the only consumer is
utils/falcon_staging_compare.py, which resolves the already-written eval rows with this
procedure and compares the outcome with the market production froze.

Procedure (output is a MARKET, not a project objective - Falcon has no objectives):

  Project identity. A pipeline project is identified in Falcon by its staffing group
  (preferred) or, where Falcon leaves that blank, by project name - and the name
  vocabulary differs per table (combined_rosters.project_project_name vs
  maxbill_hours.project). The pipeline_project_id -> identity map is a STAGING file,
  pipeline_lib/sql/mode_falcon/falcon_project_map.csv (one row per pipeline segment;
  list cells are '|'-separated), deliberately kept out of the masterfile until the
  procedure is validated.

  Direct path. combined_rosters: (SRT id, project) -> market.

  Queue disambiguation. maxbill_hours rows of the project -> max_bill_id ->
  queue_details_db (the project's queues) ; max_bill_id -> billing_language/location
  -> markets_db -> market. Gives a project-scoped queue -> {markets} map (a shared
  queue can sit under several max_bill_ids, hence several markets).

  Waterfall (each resolution names its rule, like the production resolver):
    contributor              rater's roster rows in the project carry exactly one market
    contributor_queue_mismatch   same, but the queue is known and maps elsewhere
                             (still resolved to the roster market - flagged for review)
    contributor_queue        several roster markets, the queue's markets leave one
    contributor_active       still ambiguous: drop Termed roster rows, one market left
                             (contributor_queue_active when the queue is also needed)
    queue                    rater not on the roster, the queue maps to one market
    single_market            the project has exactly one market overall
    unmapped_*               no_falcon_project | ambiguous | ambiguous_queue |
                             unknown_rater
  Roster status is only ever a tie-break after the queue, never a filter (same
  philosophy as po_status in production).

  Market signal (DSL `market_signal`, pipeline_lib/market_signal.py): a per-row market from
  a raw column. mode "disambiguate" - tried before the queue, only when the roster leaves
  more than one market or the rater is not on it:
    contributor_signal       several roster markets, the signal picks one of them
    signal                   rater not on the roster, signal used
    contributor_signal_mismatch  single roster market, signal says otherwise (roster wins)
  mode "source" - the signal wins whenever it normalises to a known market:
    contributor              signal == the rater's only roster market (agreement)
    contributor_signal       signal is one of the rater's roster markets
    signal_override          signal not among the rater's roster markets (signal wins)
    signal                   rater not on the roster
  A blank / unrecognised signal falls back to the waterfall above in both modes.

Storage. Staging data never goes on the SharePoint tree: the Mode pull is written to
`.cache/falcon_staging/` (override FALCON_STAGING_CACHE_DIR) as one CSV per query plus
a manifest; lookups load those CSVs into in-memory dicts (no sqlite - the volumes are
small and nothing here runs per-iteration).

Mode. Uses MODE_FALCON_REPORT_TOKEN if set, else the pipeline's MODE_REPORT_TOKEN
(slots 0..2). Patching those slots is harmless for production (`--cache-sync` re-patches
every slot it uses before running), but do not run a staging refresh concurrently with
a production cache refresh.
"""
from __future__ import annotations

import csv
import json
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pipeline_lib import market_signal as ms
from pipeline_lib.lookups.mode_client import ModeClient
from pipeline_lib.lookups.objective_cache import _norm_id, _norm_queue

logger = logging.getLogger(__name__)

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "mode_falcon"
PROJECT_MAP_PATH = SQL_DIR / "falcon_project_map.csv"
CACHE_DIR = Path(os.getenv("FALCON_STAGING_CACHE_DIR", _REPO_ROOT / ".cache" / "falcon_staging"))
MANIFEST_FILE = "manifest.json"

UNMAPPED = "UNMAPPED"
LIST_SEP = "|"


@dataclass(frozen=True)
class FalconSpec:
    name: str
    sql_file: str
    columns: tuple[str, ...]
    query_index: int

    def load_sql(self) -> str:
        return (SQL_DIR / self.sql_file).read_text(encoding="utf-8")

    @property
    def csv_path(self) -> Path:
        return CACHE_DIR / f"falcon_{self.name}.csv"


SPEC_ROSTER = FalconSpec(
    "roster", "falcon_roster.sql",
    ("srt_id", "market", "staffing_group", "roster_project_name", "roster_status", "role",
     "roster_po_id", "roster_po_name"), 0,
)
SPEC_QUEUE_MARKET = FalconSpec(
    "queue_market", "falcon_queue_market.sql",
    ("max_bill_id", "staffing_group", "maxbill_project_name", "billing_language", "location",
     "market", "queue_id", "queue_name", "queue_type", "shared"), 1,
)
SPEC_PROGRAM = FalconSpec(
    "program", "falcon_program.sql",
    ("project_display_name", "alias", "staffing_group", "project_status"), 2,
)
SPECS = (SPEC_ROSTER, SPEC_QUEUE_MARKET, SPEC_PROGRAM)


# ── Normalisation ───────────────────────────────────────────────────────────

def norm_market(value) -> str | None:
    """Falcon market codes are mostly LL-CC already; a few roster cells use '_' (JA_JP)."""
    if value is None or pd.isna(value):
        return None
    s = str(value).strip().upper().replace("_", "-").replace(" ", "")
    return s or None


def _norm_name(value) -> str | None:
    """Project names / staffing groups: case-insensitive, collapsed whitespace."""
    if value is None or pd.isna(value):
        return None
    s = " ".join(str(value).split()).lower()
    return s or None


def is_inactive_roster_status(status) -> bool:
    s = _norm_name(status)
    return bool(s) and s.startswith("termed")


# ── Refresh (Mode -> local CSV) ─────────────────────────────────────────────

def refresh(specs=SPECS) -> dict:
    """Pull every staging query from Mode into CACHE_DIR. Returns {name: rowcount}.

    Each CSV is written atomically; the manifest is written last. Raises on any
    failure (staging: a loud error is better than a silently stale comparison)."""
    token = os.getenv("MODE_FALCON_REPORT_TOKEN") or os.getenv("MODE_REPORT_TOKEN", "")
    client = ModeClient(token, label="falcon-staging")
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    counts = {}
    for spec in specs:
        df = client.run_sql(spec.load_sql(), query_index=spec.query_index)
        missing = [c for c in spec.columns if c not in df.columns]
        if missing:
            raise ValueError(f"falcon staging query '{spec.name}' is missing column(s) {missing}")
        df = df[list(spec.columns)]
        tmp = spec.csv_path.with_suffix(".csv.tmp")
        df.to_csv(tmp, index=False, quoting=csv.QUOTE_NONNUMERIC)
        os.replace(tmp, spec.csv_path)
        counts[spec.name] = len(df)
        logger.info("falcon staging: %s -> %d rows", spec.name, len(df))
    manifest = {"refreshed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "rows": counts}
    (CACHE_DIR / MANIFEST_FILE).write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    _load_tables.cache = None
    return counts


def manifest() -> dict | None:
    path = CACHE_DIR / MANIFEST_FILE
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _load_tables() -> dict[str, pd.DataFrame]:
    if getattr(_load_tables, "cache", None) is None:
        tables = {}
        for spec in SPECS:
            if not spec.csv_path.exists():
                raise FileNotFoundError(
                    f"falcon staging cache missing ({spec.csv_path}) - run with --refresh first"
                )
            tables[spec.name] = pd.read_csv(spec.csv_path, dtype=str, keep_default_na=True)
        _load_tables.cache = tables
    return _load_tables.cache


# ── Project map + resolver: the PRODUCTION implementation (market_resolution) ──
# Staging only supplies its own tables (.cache/falcon_staging), so staging and production
# can never diverge on the waterfall.
from pipeline_lib.lookups.market_resolution import (  # noqa: E402
    FalconIdentity, FalconMarketResolver, load_project_map,
)
from pipeline_lib.lookups import market_resolution as _mr  # noqa: E402


def known_markets() -> frozenset:
    return _mr.known_markets(_load_tables())


_RESOLVERS: dict = {}


def get_resolver(pipeline_project_id) -> FalconMarketResolver:
    pid = _norm_id(pipeline_project_id)
    if pid not in _RESOLVERS:
        _RESOLVERS[pid] = FalconMarketResolver(load_project_map().get(pid), _load_tables())
    return _RESOLVERS[pid]
