"""Contributor -> MARKET resolution on the Falcon tables (production, post-Mercury, 2026-11).

Mercury is deprecated: there is no project objective / CTA assignment to resolve against any
more. Decisions (2026-11-16):
  * the resolution is SRT id -> market, never -> project objective;
  * the Falcon roster (`combined_rosters`) is the source of truth, the queue and the DSL
    `market_signal` only disambiguate (or, with `market_signal.mode = "source"`, the raw
    column wins - Uolo, until its roster carries one row per CP);
  * the Mercury PO of the rater's roster row (`project_objective_id_for_reports`) is carried
    as INFORMATIONAL only (blank when absent/ambiguous) - it is never a key;
  * quality targets are per (project, market): Falcon `falcon_targets` -> DSL
    `objective_targets` -> frozen Mercury backup.

Project identity. Falcon has no mercury id: a pipeline segment is identified by staffing
group (preferred) or project name (per table) through the versioned
pipeline_lib/sql/mode_falcon/falcon_project_map.csv.

Waterfall (each resolution names its rule):
  contributor                  the rater's roster rows carry exactly one market
  contributor_queue_mismatch   same, the queue is known and maps elsewhere (roster wins, flagged)
  contributor_signal_mismatch  same, the market_signal says otherwise (roster wins, flagged)
  contributor_signal           several roster markets, the signal picks one
  contributor_queue            several roster markets, the queue's markets leave one
  contributor_queue_active / contributor_active   still ambiguous: drop Termed roster rows
  signal                       rater not on the roster, market_signal used
  signal_override              market_signal mode "source": signal not among the roster markets
  queue                        rater not on the roster, the queue maps to one market
  single_market                the project has exactly one market overall
  unmapped_*                   no_falcon_project | ambiguous | ambiguous_queue | unknown_rater
Roster status is only a tie-break after the queue, never a filter.

Storage (same two-tier model as the objective cache). The durable copy is one CSV per Mode
query (`falcon_<table>.csv`) plus `falcon_cache_manifest.json` (refreshed_at + per-file
rowcount/sha256, written last) under STATE_CACHE_DIR_PATH on the SharePoint tree.
`ensure_local_cache()` (every --auto) copies them to a local folder (.cache/falcon, override
FALCON_CACHE_DIR) only once every file matches the manifest, so a half-synced SharePoint set
never reaches the resolver; lookups read the local copy only. `refresh_cache()` (--cache-sync /
--auto --refresh-cache) is the only Mode round-trip.

Mercury target backup: `mercury_market_targets_frozen.csv` in the same cache folder, built
once by `build_mercury_target_backup()` from a utils/mercury_backup.py snapshot (Mercury
objective targets mapped to markets). Static - never refreshed.
"""
from __future__ import annotations

import csv
import glob
import hashlib
import json
import logging
import os
import shutil
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import pipeline_lib.config as cfg
from pipeline_lib import market_signal as ms
from pipeline_lib.lookups.mode_client import ModeClient

logger = logging.getLogger(__name__)

UNMAPPED = "UNMAPPED"
LIST_SEP = "|"

SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "mode_falcon"
PROJECT_MAP_PATH = SQL_DIR / "falcon_project_map.csv"
DURABLE_DIR = Path(cfg.STATE_CACHE_DIR_PATH)
LOCAL_DIR = Path(os.getenv("FALCON_CACHE_DIR", Path(__file__).resolve().parent.parent.parent / ".cache" / "falcon"))
MANIFEST_FILE = "falcon_cache_manifest.json"
MERCURY_TARGETS_FILE = "mercury_market_targets_frozen.csv"
OBJECTIVE_TARGETS_DEFAULT_KEY = "*"

# Target candidate preference (falcon_targets): market-level before agent-level.
_TARGET_LEVEL_RANK = {"market": 0, "agent": 1}
_PO_STATUS_RANK = {"open": 0, "paused": 1, "hidden": 2, "draft": 3, "closed": 4}


# ── Normalisation ───────────────────────────────────────────────────────────

def norm_id(value) -> str | None:
    """IDs as stable strings: strip, drop a float '.0' artefact, None for blanks."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    s = str(value).strip().strip('"')
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    return s or None


def norm_queue(value) -> str | None:
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    s = " ".join(str(value).split()).lower()
    return s or None


def norm_market(value) -> str | None:
    """Falcon market codes are mostly LL-CC already; a few roster cells use '_' (JA_JP)."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    s = str(value).strip().upper().replace("_", "-").replace(" ", "")
    return s or None


def _norm_name(value) -> str | None:
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    s = " ".join(str(value).split()).lower()
    return s or None


def _clean(value) -> str | None:
    """Display string (stripped, None for blanks/NA) - report fields only."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    s = " ".join(str(value).split())
    return s or None


def is_inactive_roster_status(status) -> bool:
    s = _norm_name(status)
    return bool(s) and s.startswith("termed")


def normalise_target(value) -> float | None:
    """Targets arrive on a mixed scale (0.85 and 85 mean the same): > 1 is a percentage."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(v):
        return None
    return v / 100.0 if v > 1 else v


# ── Mode specs ──────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class FalconSpec:
    name: str
    sql_file: str
    columns: tuple
    query_index: int

    def load_sql(self) -> str:
        return (SQL_DIR / self.sql_file).read_text(encoding="utf-8")

    @property
    def file_name(self) -> str:
        return f"falcon_{self.name}.csv"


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
SPEC_TARGETS = FalconSpec(
    "targets", "falcon_targets.sql",
    ("max_bill_id", "target_level", "target_type", "target_value", "is_active",
     "target_week_starting_date", "target_week_ending_date", "created_date_utc", "sub_project",
     "market", "target_id"), 3,
)
SPECS = (SPEC_ROSTER, SPEC_QUEUE_MARKET, SPEC_PROGRAM, SPEC_TARGETS)


# ── Two-tier cache ──────────────────────────────────────────────────────────

def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_manifest(folder: Path) -> dict | None:
    path = folder / MANIFEST_FILE
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        logger.warning("Falcon cache manifest unreadable: %s", path)
        return None


def refresh_cache(specs=SPECS, report_token: str | None = None) -> dict:
    """Mode -> durable CSVs (atomic per file) -> manifest (last) -> local copy.
    Raises on any failure: a half-refreshed set is never published (the manifest is
    written only after every CSV)."""
    token = report_token or os.getenv("MODE_REPORT_TOKEN", "")
    client = ModeClient(token, label="falcon-cache")
    DURABLE_DIR.mkdir(parents=True, exist_ok=True)
    files = {}
    for spec in specs:
        df = client.run_sql(spec.load_sql(), query_index=spec.query_index)
        missing = [c for c in spec.columns if c not in df.columns]
        if missing:
            raise ValueError(f"falcon query '{spec.name}' is missing column(s) {missing}")
        df = df[list(spec.columns)]
        path = DURABLE_DIR / spec.file_name
        tmp = path.with_suffix(".csv.tmp")
        df.to_csv(tmp, index=False, quoting=csv.QUOTE_NONNUMERIC)
        os.replace(tmp, path)
        files[spec.file_name] = {"rows": len(df), "sha256": _sha256(path)}
        logger.info("falcon cache: %s -> %d rows", spec.name, len(df))
    manifest = {"refreshed_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "files": files}
    tmp = DURABLE_DIR / (MANIFEST_FILE + ".tmp")
    tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    os.replace(tmp, DURABLE_DIR / MANIFEST_FILE)
    ensure_local_cache()
    return {k: v["rows"] for k, v in files.items()}


def ensure_local_cache() -> str:
    """Bring the local copy in line with the durable set. Returns a status string:
    'current' | 'rebuilt' | 'stale' (durable set inconsistent, local kept) | 'missing'."""
    durable = _read_manifest(DURABLE_DIR)
    local = _read_manifest(LOCAL_DIR)
    if durable is None:
        if local is None:
            logger.warning("No Falcon cache (durable or local): market resolution will be UNMAPPED - run --cache-sync")
            return "missing"
        logger.warning("No durable Falcon cache manifest - keeping the local copy (%s)", local.get("refreshed_at"))
        return "stale"
    if local is not None and local.get("refreshed_at") == durable.get("refreshed_at"):
        return "current"
    for name, meta in durable.get("files", {}).items():
        path = DURABLE_DIR / name
        if not path.exists() or _sha256(path) != meta.get("sha256"):
            logger.warning("Falcon cache: %s does not match the manifest (sync in progress?) - keeping the "
                           "previous local copy", name)
            return "stale"
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    for name in durable.get("files", {}):
        tmp = LOCAL_DIR / (name + ".tmp")
        shutil.copy2(DURABLE_DIR / name, tmp)
        os.replace(tmp, LOCAL_DIR / name)
    backup = DURABLE_DIR / MERCURY_TARGETS_FILE
    if backup.exists():
        shutil.copy2(backup, LOCAL_DIR / MERCURY_TARGETS_FILE)
    (LOCAL_DIR / MANIFEST_FILE).write_text(json.dumps(durable, indent=2), encoding="utf-8")
    _reset_memory()
    logger.info("Falcon cache: local copy rebuilt (refreshed_at %s)", durable.get("refreshed_at"))
    return "rebuilt"


def cache_refreshed_at() -> str | None:
    m = _read_manifest(LOCAL_DIR)
    return m.get("refreshed_at") if m else None


_TABLES: dict | None = None
_RESOLVERS: dict = {}


def _reset_memory() -> None:
    global _TABLES
    _TABLES = None
    _RESOLVERS.clear()


def load_tables(folder: Path | None = None) -> dict:
    """{spec name: DataFrame} from the local copy (empty frames when absent)."""
    global _TABLES
    if folder is None and _TABLES is not None:
        return _TABLES
    base = folder or LOCAL_DIR
    tables = {}
    for spec in SPECS:
        path = base / spec.file_name
        if path.exists():
            tables[spec.name] = pd.read_csv(path, dtype=str, keep_default_na=True)
        else:
            tables[spec.name] = pd.DataFrame(columns=list(spec.columns))
    mt = base / MERCURY_TARGETS_FILE
    tables["mercury_targets"] = (pd.read_csv(mt, dtype=str) if mt.exists()
                                 else pd.DataFrame(columns=["mercury_project_id", "market", "target"]))
    if folder is None:
        _TABLES = tables
    return tables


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
    if cell is None or (not isinstance(cell, str) and pd.isna(cell)):
        return frozenset()
    return frozenset(n for n in (_norm_name(p) for p in str(cell).split(LIST_SEP)) if n)


def load_project_map(path: Path = PROJECT_MAP_PATH) -> dict:
    df = pd.read_csv(path, dtype=str)
    out = {}
    for row in df.itertuples(index=False):
        pid = norm_id(row.pipeline_project_id)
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


def known_markets(tables: dict) -> frozenset:
    vals = pd.concat([tables["roster"]["market"], tables["queue_market"]["market"]]).map(norm_market)
    return frozenset(v for v in vals.dropna() if v)


# ── Resolver ────────────────────────────────────────────────────────────────

@dataclass
class _RosterEntry:
    markets: set = field(default_factory=set)
    active_markets: set = field(default_factory=set)
    pos: dict = field(default_factory=dict)  # market -> {(po_id, po_name)}: informational only
    rows: list = field(default_factory=list)  # (market, roster_status, roster_project_name): report only


class FalconMarketResolver:
    """(rater_id, rating_queue_id, rating_queue_name, market_signal) -> (market, rule).

    Project-scoped dicts built once from the tables; resolutions memoised."""

    def __init__(self, identity: FalconIdentity | None, tables: dict):
        self.identity = identity
        self._memo: dict = {}
        self.roster: dict = {}
        self.queue_by_id: dict = {}
        self.queue_by_name: dict = {}
        self.project_markets: set = set()
        self.max_bill_ids: set = set()
        self.unmapped_max_bills: set = set()
        self.queue_mb_by_id: dict = {}    # queue id   -> {(max_bill_id, market)}: report only
        self.queue_mb_by_name: dict = {}  # queue name -> {(max_bill_id, market)}: report only
        self.market_max_bills: dict = {}  # market -> {max_bill_id}: informational QL column
        self.max_bill_by_market: dict = {}  # market -> chosen max_bill_id (see _load)
        self._known = known_markets(tables)
        if identity is not None and not identity.is_empty:
            self._load(tables)

    def _load(self, t: dict) -> None:
        ident = self.identity
        r = t["roster"]
        r = r[r["staffing_group"].map(_norm_name).isin(ident.staffing_groups)
              | r["roster_project_name"].map(_norm_name).isin(ident.roster_project_names)]
        po_ids = r["roster_po_id"] if "roster_po_id" in r.columns else pd.Series(pd.NA, index=r.index)
        po_names = r["roster_po_name"] if "roster_po_name" in r.columns else pd.Series(pd.NA, index=r.index)
        for srt, market, status, po_id, po_name, rp_name in zip(r["srt_id"], r["market"], r["roster_status"],
                                                                po_ids, po_names, r["roster_project_name"]):
            srt, market = norm_id(srt), norm_market(market)
            if not srt or not market:
                continue
            entry = self.roster.setdefault(srt, _RosterEntry())
            entry.markets.add(market)
            entry.rows.append((market, _clean(status), _clean(rp_name)))
            if not is_inactive_roster_status(status):
                entry.active_markets.add(market)
            if isinstance(po_id, str) and po_id.strip():
                entry.pos.setdefault(market, set()).add(
                    (po_id.strip(), po_name.strip() if isinstance(po_name, str) else None))
            self.project_markets.add(market)

        q = t["queue_market"]
        q = q[q["staffing_group"].map(_norm_name).isin(ident.staffing_groups)
              | q["maxbill_project_name"].map(_norm_name).isin(ident.maxbill_project_names)]
        self.max_bill_ids = set(q["max_bill_id"].dropna())
        for mb, market, qid, qname in zip(q["max_bill_id"], q["market"], q["queue_id"], q["queue_name"]):
            market = norm_market(market)
            qid, qname = norm_id(qid), norm_queue(qname)
            if qid:
                self.queue_mb_by_id.setdefault(qid, set()).add((_clean(mb), market))
            if qname:
                self.queue_mb_by_name.setdefault(qname, set()).add((_clean(mb), market))
            if market is None:
                self.unmapped_max_bills.add(mb)
                continue
            if _clean(mb):
                self.market_max_bills.setdefault(market, set()).add(_clean(mb))
            self.project_markets.add(market)
            if qid:
                self.queue_by_id.setdefault(qid, set()).add(market)
            if qname:
                self.queue_by_name.setdefault(qname, set()).add(market)

        # max_bill_id per market (informational). Usually one max-bill per market; some
        # projects carry two (Stonecoal v4 3PD: one with queues, one "PG637" without, the
        # quality target sitting on either). Tie-break: the max-bill with an ACTIVE quality
        # target (so the column matches the row's target), then any target, then the one
        # with queues; still tied -> no value.
        with_queue = {mb for (mb, _m) in set().union(*self.queue_mb_by_id.values(), *self.queue_mb_by_name.values())}             if (self.queue_mb_by_id or self.queue_mb_by_name) else set()
        tg = t.get("targets")
        active, any_target = set(), set()
        if tg is not None and len(tg):
            mine = tg[tg["max_bill_id"].isin(self.max_bill_ids)]
            any_target = set(mine["max_bill_id"])
            active = set(mine.loc[mine["is_active"].fillna("").astype(str).str.strip().str.lower()
                                  .isin(("true", "1", "yes")), "max_bill_id"])
        self.max_bill_by_market = {}
        for market, mbs in self.market_max_bills.items():
            pick = mbs
            for pref in (active, any_target, with_queue):
                if len(pick) <= 1:
                    break
                narrowed = pick & pref
                if narrowed:
                    pick = narrowed
            if len(pick) == 1:
                self.max_bill_by_market[market] = next(iter(pick))

    # -- lookups -------------------------------------------------------------

    def queue_markets(self, queue_id=None, queue_name=None) -> tuple:
        qid, qname = norm_id(queue_id), norm_queue(queue_name)
        if qid and qid in self.queue_by_id:
            return self.queue_by_id[qid], "id"
        if qname and qname in self.queue_by_name:
            return self.queue_by_name[qname], "name"
        if qid or qname:
            return None, "unknown"
        return None, "absent"

    def queue_max_bills(self, queue_id=None, queue_name=None) -> list:
        """REPORT ONLY: the (max_bill_id, market) pairs behind the queue (id first, name
        fallback - same precedence as queue_markets); market None = max-bill without one."""
        qid, qname = norm_id(queue_id), norm_queue(queue_name)
        pairs = self.queue_mb_by_id.get(qid) if qid and qid in self.queue_mb_by_id else self.queue_mb_by_name.get(qname)
        return sorted(pairs or (), key=lambda p: (p[1] or "", p[0] or ""))

    def max_bill_of(self, market) -> str | None:
        """INFORMATIONAL: the project's Falcon max-bill for `market` (a max-bill is one
        market of one project; see the tie-break in _load for markets with two). None when
        the market has no max-bill, is UNMAPPED, or stays ambiguous."""
        return self.max_bill_by_market.get(norm_market(market)) if market else None

    def rater_detail(self, rater_id) -> _RosterEntry | None:
        return self.roster.get(norm_id(rater_id))

    def roster_objective(self, rater_id, market) -> tuple:
        """INFORMATIONAL: the Mercury PO of the rater's roster row in `market`;
        (None, None) when absent or ambiguous. Never used to resolve anything."""
        entry = self.roster.get(norm_id(rater_id))
        pos = entry.pos.get(market) if entry is not None and market else None
        if not pos or len(pos) != 1:
            return None, None
        return next(iter(pos))

    def normalize_signal(self, value, spec) -> str | None:
        if spec is None:
            return None
        return ms.normalize(value, self._known | self.project_markets, spec.aliases)

    def resolve(self, rater_id, queue_id=None, queue_name=None, signal=None, spec=None) -> tuple:
        sig = self.normalize_signal(signal, spec)
        mode = spec.mode if spec is not None else None
        key = (norm_id(rater_id), norm_id(queue_id), norm_queue(queue_name), sig, mode)
        hit = self._memo.get(key)
        if hit is None:
            hit = self._memo[key] = self._resolve(*key)
        return hit

    @staticmethod
    def _one(s: set):
        return next(iter(s)) if len(s) == 1 else None

    def _resolve(self, rater, qid, qname, sig=None, mode=None) -> tuple:
        if self.identity is None or self.identity.is_empty:
            if sig:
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


def get_resolver(pipeline_project_id) -> FalconMarketResolver:
    pid = norm_id(pipeline_project_id)
    if pid not in _RESOLVERS:
        _RESOLVERS[pid] = FalconMarketResolver(load_project_map().get(pid), load_tables())
    return _RESOLVERS[pid]


def mercury_of(pipeline_project_id) -> str | None:
    pid = norm_id(pipeline_project_id)
    return pid.rsplit("-", 1)[0] if pid and "-" in pid else pid


# ── Targets ─────────────────────────────────────────────────────────────────

def normalize_objective_targets(raw) -> dict | None:
    """DSL `objective_targets` -> {MARKET or "*": target 0-1}; None when absent. Raises on an
    invalid value (a target the config asks for but can't apply must fail the item)."""
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(f"objective_targets must be an object, got {type(raw).__name__}")
    out = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"objective_targets has an empty or non-string key: {key!r}")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"objective_targets[{key!r}] must be a number, got {value!r}")
        target = normalise_target(value)
        if target is None or not 0 < target <= 1:
            raise ValueError(f"objective_targets[{key!r}] = {value!r} is out of range "
                             "(expected 0 < target <= 100, or <= 1 on the 0-1 scale)")
        norm_key = key.strip().upper()
        if norm_key in out:
            raise ValueError(f"objective_targets has duplicate key {key!r} (keys are case-insensitive)")
        out[norm_key] = target
    return out or None


def falcon_market_targets(pipeline_project_ids, tables: dict | None = None, as_of=None) -> dict:
    """{market: target} from the Falcon quality targets (srt_ops target export since
    2026-11-25; formerly falcon_targets) for the projects' max-bills, as of `as_of` (the
    reporting week; today when None). metric_type quality (the query filters it),
    Placeholder rows dropped. Each target row is valid over
    [target_week_starting_date, target_week_ending_date] (a blank bound is open).

    Per market, by target level (market-level first; agent-level only when the market has
    no market-level row at all), then GENERIC rows (blank `sub_project`) before
    sub-project-specific ones (e.g. a max-bill's "Community Notes" row: same week, same
    created date, different value - it targets that sub-project, not the whole market;
    no pipeline segment is mapped to a Falcon sub_project yet):
      1. a row whose interval COVERS `as_of` - the latest-starting one when several overlap,
         then active before inactive, then the most recently created;
      2. otherwise the row whose interval is NEAREST to `as_of` (distance in days to the
         interval's closer bound, either side), then active, then most recently created -
         the table lags and has gaps, and a target close in time beats none."""
    t = tables or load_tables()
    targets, qm = t["targets"], t["queue_market"]
    if targets.empty or qm.empty:
        return {}
    pmap = load_project_map()
    sgs, names = set(), set()
    for pid in pipeline_project_ids:
        ident = pmap.get(norm_id(pid))
        if ident is not None:
            sgs |= ident.staffing_groups
            names |= ident.maxbill_project_names
    if not sgs and not names:
        return {}
    mb = qm[qm["staffing_group"].map(_norm_name).isin(sgs) | qm["maxbill_project_name"].map(_norm_name).isin(names)]
    # The max-bill scopes a target row to the project; the market is the target row's own
    # (srt_ops target export, 2026-11-25), the max-bill's market only as a fallback - old
    # cache CSVs from falcon_targets have no market column, and a max_bill_id is one market
    # anyway (verified: both agree on every quality row).
    mb = mb[["max_bill_id", "market"]].dropna().drop_duplicates()
    mb["market"] = mb["market"].map(norm_market)
    df = targets.merge(mb.rename(columns={"market": "_mb_market"}), on="max_bill_id", how="inner")
    if df.empty:
        return {}
    own = df["market"].map(norm_market) if "market" in df.columns else pd.Series(pd.NA, index=df.index)
    df["market"] = own.where(own.notna() & own.astype(str).str.strip().ne(""), df["_mb_market"])
    df = df[df["target_type"].fillna("").str.strip().str.lower() != "placeholder"].copy()
    df["value"] = df["target_value"].map(normalise_target)
    df = df[df["value"].notna() & (df["value"] > 0)]
    if df.empty:
        return {}
    as_of = pd.Timestamp(as_of if as_of is not None else datetime.now().date()).normalize()
    start = pd.to_datetime(df["target_week_starting_date"], errors="coerce")
    end = pd.to_datetime(df["target_week_ending_date"], errors="coerce")
    df["start"] = start
    # Days from as_of to the interval (0 = covered); a blank bound is open on that side.
    before = (start - as_of).dt.days.where(start.notna() & (start > as_of), 0)
    after = (as_of - end).dt.days.where(end.notna() & (end < as_of), 0)
    df["distance"] = before + after
    df["level_rank"] = df["target_level"].fillna("").str.strip().str.lower().map(_TARGET_LEVEL_RANK).fillna(9)
    # Old cache CSVs predate the column: every row then counts as generic.
    sub_project = df["sub_project"] if "sub_project" in df.columns else pd.Series(pd.NA, index=df.index)
    df["sub_rank"] = sub_project.fillna("").astype(str).str.strip().ne("").astype(int)
    df["active_rank"] = (df["is_active"].fillna("").str.strip().str.lower() != "true").astype(int)
    df["created"] = pd.to_datetime(df["created_date_utc"], errors="coerce")
    # Last key (value) only makes a residual exact tie deterministic.
    df = df.sort_values(["market", "level_rank", "sub_rank", "distance", "start", "active_rank", "created", "value"],
                        ascending=[True, True, True, True, False, True, False, True], na_position="last")
    return dict(df.groupby("market")["value"].first())


def mercury_backup_targets(pipeline_project_ids, tables: dict | None = None) -> dict:
    t = tables or load_tables()
    mt = t["mercury_targets"]
    if mt.empty:
        return {}
    mids = {mercury_of(p) for p in pipeline_project_ids}
    sub = mt[mt["mercury_project_id"].isin(mids)]
    out = {}
    for market, target in zip(sub["market"].map(norm_market), sub["target"].map(normalise_target)):
        if market and target is not None:
            out[market] = max(out.get(market, 0.0), target)
    return out


def lookup_market_targets(pipeline_project_ids, objective_targets=None, markets=(), tables=None,
                          as_of=None) -> tuple:
    """Per-market quality targets: Falcon -> DSL `objective_targets` (explicit market, then
    "*") -> frozen Mercury backup. Returns ({market: target}, {market: source}).
    `as_of` is the reporting week the Falcon target must be valid for (see
    falcon_market_targets; today when None) - pass it, or a reprocessed past week gets
    today's target.
    `markets` are extra markets to cover (e.g. those present in the data), so the DSL "*"
    default reaches markets no other source knows about."""
    if isinstance(pipeline_project_ids, str):
        pipeline_project_ids = [pipeline_project_ids]
    falcon = falcon_market_targets(pipeline_project_ids, tables, as_of=as_of)
    dsl = normalize_objective_targets(objective_targets) or {}
    mercury = mercury_backup_targets(pipeline_project_ids, tables)
    universe = {m for m in (set(falcon) | set(mercury) | {k for k in dsl if k != OBJECTIVE_TARGETS_DEFAULT_KEY}
                            | {norm_market(x) for x in markets}) if m and m != UNMAPPED}
    targets, sources = {}, {}
    for m in sorted(universe):
        if m in falcon:
            targets[m], sources[m] = falcon[m], "falcon"
        elif m in dsl:
            targets[m], sources[m] = dsl[m], "dsl"
        elif OBJECTIVE_TARGETS_DEFAULT_KEY in dsl:
            targets[m], sources[m] = dsl[OBJECTIVE_TARGETS_DEFAULT_KEY], "dsl_default"
        elif m in mercury:
            targets[m], sources[m] = mercury[m], "mercury_backup"
    return targets, sources


def target_map_df(pipeline_project_ids, objective_targets=None, markets=(), as_of=None) -> pd.DataFrame:
    """DuckDB `target_map` view for the QL runner: (market, target, target_source), as of
    the reporting week `as_of`."""
    targets, sources = lookup_market_targets(pipeline_project_ids, objective_targets, markets, as_of=as_of)
    return pd.DataFrame({"market": list(targets), "target": [targets[m] for m in targets],
                         "target_source": [sources[m] for m in targets]},
                        columns=["market", "target", "target_source"]).astype(
        {"market": "string", "target": "float64", "target_source": "string"})


def build_mercury_target_backup(backup_dir) -> int:
    """One-shot: Mercury Quality targets (per objective) of a utils/mercury_backup.py snapshot
    -> per (mercury project, market), written to the durable cache folder. When several
    objectives share a market the live-est objective wins (Open > Paused > Hidden > Draft >
    Closed), then the highest target."""
    d = Path(backup_dir) / "derived"
    tg = pd.read_csv(d / "objective_cache_objective_target.csv", dtype=str)
    mo = pd.read_csv(d / "objective_cache_market_objective.csv", dtype=str)
    df = tg.merge(mo[["project_objective_id", "market", "po_status"]], on="project_objective_id", how="inner")
    df["target"] = df["target"].map(normalise_target)
    df["market"] = df["market"].map(norm_market)
    df["rank"] = df["po_status"].fillna("").str.strip().str.lower().map(_PO_STATUS_RANK).fillna(9)
    df = df[df["target"].notna() & df["market"].notna()]
    df = (df.sort_values(["mercury_project_id", "market", "rank", "target"], ascending=[True, True, True, False])
            .drop_duplicates(["mercury_project_id", "market"]))
    out = df[["mercury_project_id", "market", "target", "project_objective_id", "po_status"]]
    DURABLE_DIR.mkdir(parents=True, exist_ok=True)
    out.to_csv(DURABLE_DIR / MERCURY_TARGETS_FILE, index=False)
    LOCAL_DIR.mkdir(parents=True, exist_ok=True)
    out.to_csv(LOCAL_DIR / MERCURY_TARGETS_FILE, index=False)
    _reset_memory()
    return len(out)


# ── Transform-time freezing ─────────────────────────────────────────────────

# ── Market-resolution traceability report ──────────────────────────────────
#
# *_market-resolution_<ts>.jsonl, written next to each raw file by
# transform_rawdata.generate_report() (it replaced the Mercury-era *_po-resolution_*.jsonl on
# 2026-11-25). One entry per distinct (rater, queue id, queue name, signal) of the item, built
# from the FINAL frozen values (market/market_rule as written to the eval, workflow_map
# overrides included) plus the Falcon facts the resolver had in front of it. Report only:
# nothing here is ever read back by the resolution.

RESOLUTION_SCHEMA_VERSION = 2
RESOLUTION_FILE_TAG = "market-resolution"
LEGACY_RESOLUTION_FILE_TAG = "po-resolution"
# Key of the detail list in the transformer's etl stats (stripped before the queue CSV).
DETAIL_KEY = "market_resolution_detail"


def resolution_file_name(rawfilename: str, timestamp: str) -> str:
    return f"{rawfilename}_{RESOLUTION_FILE_TAG}_{timestamp}.jsonl"


def resolution_files(folder, rawfilename: str) -> list:
    """Existing resolution sidecars of a raw file: current tag and the Mercury-era one."""
    base = os.path.join(glob.escape(str(folder)), glob.escape(rawfilename))
    return sorted(set(glob.glob(f"{base}_{RESOLUTION_FILE_TAG}_*.jsonl"))
                  | set(glob.glob(f"{base}_{LEGACY_RESOLUTION_FILE_TAG}_*.jsonl")))


def write_resolution_file(path, detail: list) -> None:
    """JSON lines, written to a .tmp then swapped in."""
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        for entry in detail:
            f.write(json.dumps(entry, default=str, ensure_ascii=False) + "\n")
    os.replace(tmp, path)

# Rules worth a human look: the roster disagrees with the queue/signal, or nothing resolved.
REVIEW_RULES = frozenset({"contributor_queue_mismatch", "contributor_signal_mismatch", "signal_override"})


def needs_review(rule) -> bool:
    rule = rule or ""
    return rule in REVIEW_RULES or rule.startswith("unmapped")


def _fmt(markets) -> str:
    return "/".join(sorted(m for m in markets if m)) or "-"


def explain_rule(rule, market=None, roster=(), active=(), queue=None, signal=None) -> str:
    """Plain-language reason for a (market, rule) outcome, for the report."""
    r, q = _fmt(roster), _fmt(queue or ())
    return {
        "contributor": f"single roster market {market}",
        "contributor_queue_mismatch": f"single roster market {market} kept; the rating queue maps to {q}",
        "contributor_signal_mismatch": f"single roster market {market} kept; the market signal says {signal}",
        "contributor_signal": f"roster markets {r}; the market signal picked {market}",
        "contributor_queue": f"roster markets {r}; the rating queue ({q}) left {market}",
        "contributor_queue_active": f"roster markets {r}; queue ({q}) + non-Termed roster rows left {market}",
        "contributor_active": f"roster markets {r}; {market} is the only non-Termed one",
        "signal": f"not on the roster; market {market} from the market signal",
        "signal_override": f"market signal {market} overrides the roster ({r})",
        "queue": f"not on the roster; the rating queue maps to {market} only",
        "single_market": f"not on the roster, no usable queue; the project has one market ({market})",
        "workflow_map": f"market {market} from the workflow_map roster column (overrides the resolver)",
        "source_market": f"market {market} given by the source file (no resolver call)",
        "unmapped_no_falcon_project": "segment missing from falcon_project_map.csv (no Falcon identity)",
        "unmapped_ambiguous": f"roster markets {r} ({_fmt(active)} non-Termed); queue/signal could not pick one",
        "unmapped_ambiguous_queue": f"not on the roster; the rating queue maps to several markets ({q})",
        "unmapped_unknown_rater": "not on the roster; queue absent/unknown and the project has several markets",
    }.get(rule or "", f"rule {rule}")


def _scalar(row, name):
    v = row.get(name)
    return None if v is None or (not isinstance(v, str) and pd.isna(v)) else v


def resolution_detail_frame(resolver: FalconMarketResolver, df: pd.DataFrame, source: str = "transform") -> list:
    """Traceability entries from a frame carrying the frozen outcome: rater_id, market,
    market_rule and (when present) rating_queue_id, rating_queue_name, market_signal,
    project_objective_id/_name. One entry per distinct (rater, queue id, queue name, signal).
    `source` = "transform" (written at transform time) or "backfill" (rebuilt later from the
    frozen eval: the Falcon facts are then the CURRENT cache's, not those of the run)."""
    cols = ["rater_id", "rating_queue_id", "rating_queue_name", "market_signal", "market", "market_rule",
            "project_objective_id", "project_objective_name"]
    if df is None or df.empty or "rater_id" not in df.columns:
        return []
    d = df.reindex(columns=cols).astype(object)
    d = d.where(d.notna(), None).drop_duplicates(["rater_id", "rating_queue_id", "rating_queue_name", "market_signal"])
    out = []
    for row in d.to_dict("records"):
        rater = norm_id(row["rater_id"])
        qid, qname = norm_id(_scalar(row, "rating_queue_id")), _clean(_scalar(row, "rating_queue_name"))
        market, rule = _clean(_scalar(row, "market")), _clean(_scalar(row, "market_rule"))
        signal = _clean(_scalar(row, "market_signal"))
        entry = resolver.rater_detail(rater)
        q_markets, q_lookup = resolver.queue_markets(qid, qname)
        po_id, po_name = _clean(_scalar(row, "project_objective_id")), _clean(_scalar(row, "project_objective_name"))
        if po_id == UNMAPPED:
            po_id = po_name = None
        out.append({
            "schema_version": RESOLUTION_SCHEMA_VERSION,
            "rater_id": rater, "rating_queue_id": qid, "rating_queue_name": qname, "market_signal": signal,
            "market": market, "rule": rule, "max_bill_id": resolver.max_bill_of(market),
            "reason": explain_rule(rule, market, entry.markets if entry else (),
                                   entry.active_markets if entry else (), q_markets, signal),
            "needs_review": needs_review(rule),
            "project_objective_id": po_id, "project_objective_name": po_name,
            "roster": [{"market": m, "status": st, "project": pn}
                       for m, st, pn in sorted(set(entry.rows), key=lambda x: tuple(v or "" for v in x))]
                      if entry else [],
            "queue_lookup": q_lookup,
            "queue_markets": sorted(q_markets) if q_markets else [],
            "queue_max_bills": [{"max_bill_id": mb, "market": m} for mb, m in resolver.queue_max_bills(qid, qname)],
            "detail_source": source,
        })
    out.sort(key=lambda e: (e["market"] or "", e["rater_id"] or "", e["rating_queue_name"] or ""))
    return out


def max_bill_ids(pipeline_project_id, markets) -> list:
    """QL-time informational column: max_bill_id per market (None where unknown) from the
    CURRENT Falcon cache - not frozen into the eval, unlike the market itself."""
    resolver = get_resolver(pipeline_project_id)
    memo = {}
    out = []
    for m in markets:
        key = None if m is None or (not isinstance(m, str) and pd.isna(m)) else m
        if key not in memo:
            memo[key] = resolver.max_bill_of(key) if key and key != UNMAPPED else None
        out.append(memo[key])
    return out


def resolution_detail(resolver: FalconMarketResolver, resolved: dict, source: str = "transform") -> list:
    """Same entries from a {(rater, queue_id, queue_name, signal): (market, rule)} capture
    (PREAGGREGATED path, preaggregated_engine._ResolutionRecorder)."""
    rows = []
    for (rater, qid, qname, sig), (market, rule) in resolved.items():
        po_id, po_name = resolver.roster_objective(rater, market)
        rows.append({"rater_id": rater, "rating_queue_id": qid, "rating_queue_name": qname, "market_signal": sig,
                     "market": market, "market_rule": rule,
                     "project_objective_id": po_id, "project_objective_name": po_name})
    return resolution_detail_frame(resolver, pd.DataFrame(rows), source)


def resolution_summary(detail: list, max_review: int = 25) -> str:
    """Text block for the ingestion report: distinct raters per market and per rule, then
    the entries that need a look (mismatches, unmapped)."""
    if not detail:
        return ""
    d = pd.DataFrame(detail)
    lines = [f"{d['rater_id'].nunique():,} raters, {len(d):,} (rater, queue, signal) entries"]
    lines.append("Raters per market:")
    for m, n in d.groupby(d["market"].fillna("-"))["rater_id"].nunique().sort_values(ascending=False).items():
        lines.append(f"  {m:<12} {n:>6,}")
    lines.append("Raters per rule:")
    for r, n in d.groupby(d["rule"].fillna("-"))["rater_id"].nunique().sort_values(ascending=False).items():
        lines.append(f"  {r:<32} {n:>6,}{'   <- review' if needs_review(r) else ''}")
    rev = d[d["needs_review"]]
    if len(rev):
        lines.append(f"To review ({len(rev):,}):")
        for e in rev.head(max_review).to_dict("records"):
            lines.append(f"  {e['rater_id']} -> {e['market']} [{e['rule']}]: {e['reason']}")
        if len(rev) > max_review:
            lines.append(f"  ... {len(rev) - max_review:,} more in the .jsonl file")
    return "\n".join(lines) + "\n"
