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
    ("srt_id", "market", "staffing_group", "roster_project_name", "roster_status", "role"), 0,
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
    known_markets.cache = None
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


# ── Project map ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class FalconIdentity:
    pipeline_project_id: str
    codename: str | None
    staffing_groups: frozenset
    roster_project_names: frozenset
    maxbill_project_names: frozenset

    @property
    def is_empty(self) -> bool:
        return not (self.staffing_groups or self.roster_project_names or self.maxbill_project_names)


def _split(cell) -> frozenset:
    if cell is None or pd.isna(cell):
        return frozenset()
    return frozenset(n for n in (_norm_name(p) for p in str(cell).split(LIST_SEP)) if n)


def load_project_map(path: Path = PROJECT_MAP_PATH) -> dict[str, FalconIdentity]:
    df = pd.read_csv(path, dtype=str)
    out = {}
    for row in df.itertuples(index=False):
        pid = _norm_id(row.pipeline_project_id)
        if not pid:
            continue
        if pid in out:
            raise ValueError(f"duplicate pipeline_project_id in {path.name}: {pid}")
        out[pid] = FalconIdentity(
            pipeline_project_id=pid,
            codename=None if pd.isna(row.codename) else row.codename,
            staffing_groups=_split(row.staffing_groups),
            roster_project_names=_split(row.roster_project_names),
            maxbill_project_names=_split(row.maxbill_project_names),
        )
    return out


# ── Resolver ────────────────────────────────────────────────────────────────

@dataclass
class _RosterEntry:
    markets: set = field(default_factory=set)
    active_markets: set = field(default_factory=set)


class FalconMarketResolver:
    """(rater_id, rating_queue_id, rating_queue_name) -> (market, rule), project-scoped.

    Per-project dicts are built once from the staging CSVs; resolutions are memoised.
    `rater_detail()` exposes what the decision was based on, for the comparison report.
    """

    def __init__(self, identity: FalconIdentity | None):
        self.identity = identity
        self._memo: dict = {}
        self.roster: dict[str, _RosterEntry] = {}
        self.queue_by_id: dict[str, set] = {}
        self.queue_by_name: dict[str, set] = {}
        self.project_markets: set = set()
        self.max_bill_ids: set = set()
        self.unmapped_max_bills: set = set()  # language/location missing from markets_db
        if identity is not None and not identity.is_empty:
            self._load()

    def _load(self) -> None:
        t = _load_tables()
        ident = self.identity

        r = t["roster"]
        sg = r["staffing_group"].map(_norm_name)
        nm = r["roster_project_name"].map(_norm_name)
        r = r[sg.isin(ident.staffing_groups) | nm.isin(ident.roster_project_names)]
        for srt, market, status in zip(r["srt_id"], r["market"], r["roster_status"]):
            srt, market = _norm_id(srt), norm_market(market)
            if not srt or not market:
                continue
            entry = self.roster.setdefault(srt, _RosterEntry())
            entry.markets.add(market)
            if not is_inactive_roster_status(status):
                entry.active_markets.add(market)
            self.project_markets.add(market)

        q = t["queue_market"]
        sg = q["staffing_group"].map(_norm_name)
        nm = q["maxbill_project_name"].map(_norm_name)
        q = q[sg.isin(ident.staffing_groups) | nm.isin(ident.maxbill_project_names)]
        self.max_bill_ids = set(q["max_bill_id"].dropna())
        for mb, market, qid, qname in zip(q["max_bill_id"], q["market"], q["queue_id"], q["queue_name"]):
            market = norm_market(market)
            if market is None:
                self.unmapped_max_bills.add(mb)
                continue
            self.project_markets.add(market)
            qid, qname = _norm_id(qid), _norm_queue(qname)
            if qid:
                self.queue_by_id.setdefault(qid, set()).add(market)
            if qname:
                self.queue_by_name.setdefault(qname, set()).add(market)

    # -- lookups -------------------------------------------------------------

    def queue_markets(self, queue_id=None, queue_name=None) -> tuple[set | None, str]:
        """Markets of a queue (id first, name fallback). None when the queue is unknown."""
        qid, qname = _norm_id(queue_id), _norm_queue(queue_name)
        if qid and qid in self.queue_by_id:
            return self.queue_by_id[qid], "id"
        if qname and qname in self.queue_by_name:
            return self.queue_by_name[qname], "name"
        if qid or qname:
            return None, "unknown"
        return None, "absent"

    def rater_detail(self, rater_id) -> _RosterEntry | None:
        return self.roster.get(_norm_id(rater_id))

    def normalize_signal(self, value, spec: ms.MarketSignalSpec | None) -> str | None:
        if spec is None:
            return None
        return ms.normalize(value, known_markets() | self.project_markets, spec.aliases)

    def resolve(self, rater_id, queue_id=None, queue_name=None, signal=None,
                spec: ms.MarketSignalSpec | None = None) -> tuple[str, str]:
        sig = self.normalize_signal(signal, spec)
        mode = spec.mode if spec is not None else None
        key = (_norm_id(rater_id), _norm_id(queue_id), _norm_queue(queue_name), sig, mode)
        hit = self._memo.get(key)
        if hit is None:
            hit = self._memo[key] = self._resolve(*key)
        return hit

    @staticmethod
    def _one(s: set) -> str | None:
        return next(iter(s)) if len(s) == 1 else None

    def _resolve(self, rater, qid, qname, sig=None, mode=None) -> tuple[str, str]:
        if self.identity is None or self.identity.is_empty:
            if sig:  # nothing to disambiguate against: the per-row market is all we have
                return sig, "signal"
            return UNMAPPED, "unmapped_no_falcon_project"
        q_markets, _ = self.queue_markets(qid, qname)
        entry = self.roster.get(rater) if rater else None
        on_roster = entry is not None and bool(entry.markets)

        if sig and mode == "source":
            if not on_roster:
                return sig, "signal"
            if sig in entry.markets:
                return sig, ("contributor" if len(entry.markets) == 1 else "contributor_signal")
            return sig, "signal_override"

        if on_roster:
            only = self._one(entry.markets)
            if only:
                if sig and sig != only:
                    return only, "contributor_signal_mismatch"
                if q_markets is not None and only not in q_markets:
                    return only, "contributor_queue_mismatch"
                return only, "contributor"
            if sig and sig in entry.markets:
                return sig, "contributor_signal"
            if q_markets is not None:
                m = self._one(entry.markets & q_markets)
                if m:
                    return m, "contributor_queue"
                m = self._one(entry.active_markets & q_markets)
                if m:
                    return m, "contributor_queue_active"
            m = self._one(entry.active_markets)
            if m:
                return m, "contributor_active"
            return UNMAPPED, "unmapped_ambiguous"

        if sig:
            return sig, "signal"
        if q_markets is not None:
            m = self._one(q_markets)
            if m:
                return m, "queue"
            return UNMAPPED, "unmapped_ambiguous_queue"

        m = self._one(self.project_markets)
        if m:
            return m, "single_market"
        return UNMAPPED, "unmapped_unknown_rater"


def known_markets() -> frozenset:
    """Market vocabulary for signal normalisation: every market the Falcon roster and the
    max-bill/markets_db join know about (account-wide, not project-scoped)."""
    if getattr(known_markets, "cache", None) is None:
        t = _load_tables()
        vals = pd.concat([t["roster"]["market"], t["queue_market"]["market"]]).map(norm_market)
        known_markets.cache = frozenset(v for v in vals.dropna() if v)
    return known_markets.cache


_RESOLVERS: dict = {}


def get_resolver(pipeline_project_id) -> FalconMarketResolver:
    pid = _norm_id(pipeline_project_id)
    if pid not in _RESOLVERS:
        _RESOLVERS[pid] = FalconMarketResolver(load_project_map().get(pid))
    return _RESOLVERS[pid]
