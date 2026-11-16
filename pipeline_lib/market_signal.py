"""DSL `market_signal` - a per-row market read from a raw-data column (Falcon / post-Mercury).

Top-level `_project_config` key:

    "market_signal": {"column": "source.market", "mode": "source", "aliases": {"XX-YY": "LL-CC"}}

  column   raw column carrying the market of each row (required).
  mode     "disambiguate" (default) - the Falcon roster stays the source of truth; the signal
           only picks among several roster markets of the rater, or stands in for a rater
           who is not on the roster (it is tried before the queue: it is a per-row market,
           the queue only maps to a market set). A signal that contradicts a single-market
           roster is flagged (`contributor_signal_mismatch`), never applied.
           "source" - the signal is the market whenever it normalises to a known market; the
           roster waterfall is the fallback for blank / unrecognised values. For projects
           whose roster is known to be incomplete (Uolo, 2026-11: one roster row per
           contributor although contributors hold several CPs/markets); switch back to
           "disambiguate" once the roster is fixed - no code change.
  aliases  optional explicit value -> market rewrites, applied before normalisation.

The dispatcher copies the column into the stable `market_signal` column BEFORE the
transformer runs (see `attach`), so a module only has to keep that column in its output.
STAGING (2026-11): consumed by the Falcon staging resolver/compare only. The production
eval schema (`cfg.EVAL_DTYPES`) does not carry `market_signal` yet, so the column is dropped
at reindex and production output is unchanged even if a DSL declares the key.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

import pandas as pd

KEY = "market_signal"
COLUMN = "market_signal"
MODES = ("disambiguate", "source")

_MARKET_RE = re.compile(r"^[A-Z]{2,3}-[A-Z]{2}$")


@dataclass(frozen=True)
class MarketSignalSpec:
    column: str
    mode: str = "disambiguate"
    aliases: dict = field(default_factory=dict)


def parse_spec(project_config) -> MarketSignalSpec | None:
    """The validated spec, or None when the DSL doesn't declare it. Raises ValueError on an
    invalid declaration (a broken signal must fail the item, not silently fall back)."""
    raw = (project_config or {}).get(KEY)
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(f"{KEY} must be an object, got {type(raw).__name__}")
    column = raw.get("column")
    if not isinstance(column, str) or not column.strip():
        raise ValueError(f"{KEY}.column is required (the raw column holding the market)")
    mode = str(raw.get("mode", "disambiguate")).strip().lower()
    if mode not in MODES:
        raise ValueError(f"{KEY}.mode must be one of {MODES}, got {raw.get('mode')!r}")
    aliases = raw.get("aliases", {}) or {}
    if not isinstance(aliases, dict):
        raise ValueError(f"{KEY}.aliases must be an object")
    aliases = {_clean(k): _clean(v) for k, v in aliases.items() if _clean(k) and _clean(v)}
    return MarketSignalSpec(column=column.strip(), mode=mode, aliases=aliases)


def attach(df: pd.DataFrame, project_config, info: dict | None = None) -> pd.DataFrame:
    """Copy the declared raw column into `market_signal` (raw value, stripped). No-op when the
    DSL doesn't declare a signal; ValueError when the declared column is missing."""
    spec = parse_spec(project_config)
    if spec is None:
        return df
    if spec.column not in df.columns:
        raise ValueError(f"{KEY}: column '{spec.column}' not found in raw data")
    df[COLUMN] = df[spec.column].astype("string").str.strip()
    if info is not None:
        info[KEY] = {"column": spec.column, "mode": spec.mode,
                     "rows_with_value": int(df[COLUMN].fillna("").ne("").sum())}
    return df


def _clean(value) -> str | None:
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    s = str(value).strip().upper().replace("_", "-").replace(" ", "")
    return s or None


def normalize(value, known_markets, aliases=None) -> str | None:
    """Raw signal -> market code, or None when it can't be trusted.

    Upper-case, '_' -> '-', explicit aliases, then: a value in the known vocabulary is kept;
    a reversed code (country-language, e.g. 'PH-TL') whose flip is known is flipped. Anything
    else is None - never guessed."""
    s = _clean(value)
    if s is None:
        return None
    s = (aliases or {}).get(s, s)
    if not _MARKET_RE.match(s):
        return None
    if s in known_markets:
        return s
    a, b = s.split("-")
    flipped = f"{b}-{a}"
    if flipped in known_markets:
        return flipped
    return None
