"""Weekly rater exclusion file (FOB-551).

The project team may drop an optional file next to a week's raw data listing the
raters (SRT IDs, or CrowdGen UUIDs) whose rows must be left out of that week's quality
metrics - typically raters still in training who work in the production queues.

    <raw week folder>/_exclusion.csv | _exclusion.xlsx | Exclusion list WE0925.xlsx ...

Contract (see docs/pipeline.md "Rater exclusion file"):

* Name: ``^_?exclusion[^.]*\\.(csv|xlsx)$``, case-insensitive. Matched BEFORE the DSL
  ``files_filter``, so the file is never treated as raw data. Several files in one
  folder are combined (union of IDs) with a warning.
* Scope: the week folder it sits in - it applies to every raw file of that week.
* Reading: CSV as text (delimiter sniffed, UTF-8 then Latin-1); XLSX always the first
  sheet, cell types kept so a numeric cell can be checked for Excel precision loss.
  The header row is optional (row 0 is a header only if it doesn't hold a valid ID in
  the chosen ID column).
* ID normalisation: whitespace (NBSP too), leading ``'``/``#``, quotes and ``{}``
  braces stripped, trailing ``.0`` dropped; valid = numeric with > 10 digits, or UUID
  (lowercased). A numeric Excel cell with > 15 digits ending in zero is rejected:
  Excel keeps 15 significant digits, so its tail is gone.
* ID column: candidates are the columns where >= 80% of the non-blank values are valid
  IDs; several candidates are disambiguated by header name; still ambiguous (or no
  candidate) -> the item fails, listing every column with its coverage.
* Role column (optional): by header name or content. When present ONLY the IDs of the
  Training rows are extracted (``exclusion_roles`` in the DSL overrides the accepted
  values). Rows with any other role (Production, Termed, ...) are simply discarded:
  their IDs are never used as an allow-list or for anything else, so an ID that has
  both a Training and a Production row is excluded.
* Errors: an invalid ID in a kept row, or an unreadable/empty file, fails the item -
  silently ignoring a broken exclusion file would put the excluded raters back into
  the metrics without anyone noticing.

Everything here is pure (no pipeline state), so it is unit-testable in isolation.
"""

import csv
import hashlib
import io
import os
import re
import unicodedata

import pandas as pd

from pipeline_lib.project_transformers.transformer_utils import id_format_check

import logging
logger = logging.getLogger(__name__)


EXCLUSION_FILE_RE = re.compile(r"^_?exclusion[^.]*\.(csv|xlsx)$", re.IGNORECASE)

# Mixed into the snapshot's folder hash whenever a week folder holds an exclusion file,
# so folders that already contained one before this feature existed are rescanned once
# (and their raw files re-enqueued) instead of matching their old folder hash forever.
# Bump the suffix to force a rescan of every folder carrying an exclusion file.
SNAPSHOT_SALT = "rater-exclusion-v1"

ID_COVERAGE_MIN = 0.80
ROLE_CONTENT_MIN = 0.50
EXCEL_MAX_DIGITS = 15

DEFAULT_EXCLUDED_ROLES = ("training", "trainee", "in training")

# IDs listed by name in the queue row / ingestion report (the count is always complete):
# transform_info lands in the queue CSV, so the list stays bounded.
IDS_SHOWN = 200

# Values that identify a column as a role/status column by content.
ROLE_VOCABULARY = frozenset({
    "training", "trainee", "trainees", "in training", "nesting", "onboarding", "probation",
    "production", "prod", "in production", "graduated", "active", "inactive",
    "termed", "terminated", "offboarded", "released", "resigned", "removed",
    "on hold", "paused", "backup", "shadowing",
})

_ROLE_NAME_CONTAINS = ("role", "status", "stage", "ruolo")
_ROLE_NAME_EXACT = ("tag", "tags", "type")

_INVISIBLE_RE = re.compile(r"[\s ​‌‍﻿]+")
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)


class ExclusionFileError(Exception):
    """A broken exclusion file. Fails the queue item: the error code goes to
    ``transform_error``, the message to the ingestion report."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code
        self.message = message


# --- Discovery ---------------------------------------------------------------------

def is_exclusion_file(filename):
    return bool(EXCLUSION_FILE_RE.match(os.path.basename(str(filename))))


def find_exclusion_files(folder):
    """Sorted full paths of the exclusion files directly inside `folder` (no recursion:
    the scope is the week folder itself)."""
    if not folder or not os.path.isdir(folder):
        return []
    return [
        os.path.join(folder, name)
        for name in sorted(os.listdir(folder))
        if is_exclusion_file(name) and os.path.isfile(os.path.join(folder, name))
    ]


def folder_fingerprint(folder):
    """Content fingerprint of the week's exclusion file(s), "" when there are none.

    Stored in the snapshot next to each raw file's hash, so adding, editing or removing
    the exclusion file changes every raw file's identity and re-enqueues the whole week.
    "" is what every pre-feature snapshot implicitly carries, so a folder without an
    exclusion file never triggers a re-enqueue."""
    paths = find_exclusion_files(folder)
    if not paths:
        return ""
    hasher = hashlib.md5()
    for path in paths:
        hasher.update(os.path.basename(path).lower().encode("utf-8"))
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 16), b""):
                hasher.update(chunk)
    return hasher.hexdigest()


# --- Cell normalisation ------------------------------------------------------------

def _is_blank(value):
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    return isinstance(value, str) and not _INVISIBLE_RE.sub("", value)


def normalize_id(value):
    """Normalise one ID cell. Returns (id, status), status in
    {"valid", "blank", "invalid", "precision_lost"}; id is None unless valid.

    `value` keeps its spreadsheet type (int/float for numeric XLSX cells, str for CSV
    and text cells) - only a numeric cell can be checked for Excel precision loss."""
    if _is_blank(value):
        return None, "blank"
    if isinstance(value, bool):
        return None, "invalid"

    if isinstance(value, float):
        if not value.is_integer():
            return None, "invalid"
        value = int(value)
    if isinstance(value, int):
        digits = str(abs(value))
        if len(digits) > EXCEL_MAX_DIGITS and digits.endswith("0"):
            return None, "precision_lost"
        checked = id_format_check(value)
        return (digits, "valid") if not pd.isna(checked) else (None, "invalid")

    if not isinstance(value, str):  # dates, times, ... never an ID
        return None, "invalid"

    s = unicodedata.normalize("NFKC", value)
    s = _INVISIBLE_RE.sub("", s)
    s = s.lstrip("'#\"`").strip("'\"`")
    s = s.strip("{}")
    if re.fullmatch(r"\d+\.0+", s):
        s = s.split(".", 1)[0]
    if not s:
        return None, "blank"
    if _UUID_RE.fullmatch(s):
        return s.lower(), "valid"
    checked = id_format_check(s)
    if pd.isna(checked):
        return None, "invalid"
    return str(checked), "valid"


def normalize_role(value):
    if _is_blank(value):
        return ""
    s = unicodedata.normalize("NFKC", str(value)).lower()
    s = re.sub(r"[-_/]+", " ", s)
    return " ".join(s.split())


def _normalize_header(value):
    if _is_blank(value):
        return ""
    return re.sub(r"[^a-z0-9]", "", str(value).lower())


def _id_name_score(header):
    """Header-name rank used to break a tie between ID-column candidates."""
    if not header:
        return 0
    if header in ("srt", "srtid", "srtids", "srtworkerid"):
        return 4
    if "srt" in header:
        return 3
    if any(token in header for token in ("workerid", "raterid", "contributorid", "userid")):
        return 2
    if header == "id" or header.endswith("id"):
        return 1
    return 0


def _role_name_match(header):
    return bool(header) and (
        any(token in header for token in _ROLE_NAME_CONTAINS) or header in _ROLE_NAME_EXACT
    )


# --- File reading ------------------------------------------------------------------

def _read_csv_grid(path):
    raw = None
    for encoding in ("utf-8-sig", "latin1"):
        try:
            with open(path, "r", encoding=encoding, newline="") as f:
                raw = f.read()
            break
        except UnicodeDecodeError:
            continue
    if raw is None:
        raise ExclusionFileError("exclusion_file_unreadable", f"{os.path.basename(path)}: cannot decode the file")
    if not raw.strip():
        return []
    try:
        dialect = csv.Sniffer().sniff(raw[:8192], delimiters=",;\t|")
        delimiter = dialect.delimiter
    except csv.Error:
        delimiter = ","  # single-column files have nothing to sniff
    return [row for row in csv.reader(io.StringIO(raw), delimiter=delimiter)]


def _read_xlsx_grid(path):
    # header=None + dtype=object: every row is data and numeric cells stay int/float,
    # which is what normalize_id() needs to detect precision loss.
    df = pd.read_excel(path, sheet_name=0, header=None, dtype=object, engine="openpyxl")
    return df.values.tolist()


def _read_grid(path):
    """The file as a rectangular list of rows, blank rows/columns dropped."""
    try:
        rows = _read_csv_grid(path) if path.lower().endswith(".csv") else _read_xlsx_grid(path)
    except ExclusionFileError:
        raise
    except Exception as e:
        raise ExclusionFileError("exclusion_file_unreadable", f"{os.path.basename(path)}: {e}") from e

    rows = [list(r) for r in rows if any(not _is_blank(v) for v in r)]
    if not rows:
        return []
    width = max(len(r) for r in rows)
    rows = [r + [None] * (width - len(r)) for r in rows]
    keep_cols = [c for c in range(width) if any(not _is_blank(r[c]) for r in rows)]
    return [[r[c] for c in keep_cols] for r in rows]


# --- Single-file parsing -----------------------------------------------------------

def parse_exclusion_file(path, excluded_roles=DEFAULT_EXCLUDED_ROLES):
    """Parse one exclusion file. Returns (ids: set[str], info: dict). Raises
    ExclusionFileError when the file can't be trusted (see module docstring)."""
    name = os.path.basename(path)
    excluded_roles = {normalize_role(r) for r in excluded_roles if normalize_role(r)}
    grid = _read_grid(path)
    if not grid:
        raise ExclusionFileError("exclusion_file_empty", f"{name}: the file has no content")

    n_cols = len(grid[0])
    body = grid[1:] if len(grid) > 1 else grid  # detection ignores a possible header row
    row0_headers = [_normalize_header(v) for v in grid[0]]

    # 1. Role column first: an ID column never holds role values, and knowing the role
    #    column lets the ID coverage below look only at the rows that will actually be
    #    excluded - a roster's Production/Termed rows may well carry broken IDs.
    #    A name match needs at least one known role value (a "Status" column holding only
    #    Active/Inactive is not a role column); a content match needs 50%.
    role_col, role_best = None, None
    role_candidates = []
    for c in range(n_cols):
        values = [normalize_role(r[c]) for r in body if not _is_blank(r[c])]
        if not values:
            continue
        in_vocab = sum(1 for v in values if v in ROLE_VOCABULARY or v in excluded_roles)
        share = in_vocab / len(values)
        name_match = _role_name_match(row0_headers[c])
        if share >= ROLE_CONTENT_MIN or (name_match and in_vocab > 0):
            has_excluded = any(v in excluded_roles for v in values)
            role_candidates.append((has_excluded, share, name_match, -c))
    if role_candidates:
        role_best = max(role_candidates)
        role_col = -role_best[3]

    if role_col is not None:
        scope = [r for r in body if normalize_role(r[role_col]) in excluded_roles]
        if not scope:
            # Nobody to exclude: don't fail on an ID column we don't need.
            return set(), {
                "file": name,
                "sheet": "first sheet" if path.lower().endswith(".xlsx") else None,
                "id_column": None,
                "id_column_reason": "not needed - no row to exclude",
                "role_column": f"#{role_col + 1} '{grid[0][role_col]}'",
                "role_column_reason": "header name" if role_best[2] else f"content ({role_best[1]:.0%} role values)",
                "excluded_roles": sorted(excluded_roles),
                "ids_distinct": 0,
                "rows_read": len(body),
                "rows_blank_id": 0,
                "rows_dropped_by_role": len(body),
                "rows_blank_role": 0,
                "invalid_ids_in_dropped_rows": 0,
                "warnings": [
                    f"{name}: role column found but no row has role {sorted(excluded_roles)} - "
                    f"nobody is excluded (wrong file?)"
                ],
            }
    else:
        scope = body

    # 2. ID column: coverage on the rows in scope, header name only as a tie-break.
    coverage = []
    for c in range(n_cols):
        values = [r[c] for r in scope if not _is_blank(r[c])] if c != role_col else []
        valid = sum(1 for v in values if normalize_id(v)[1] == "valid")
        coverage.append(valid / len(values) if values else 0.0)

    def header_of(c):
        # Row 0 can only be a header for column c if it isn't itself a valid ID there.
        return "" if normalize_id(grid[0][c])[1] == "valid" else row0_headers[c]

    coverage_desc = ", ".join(
        f"#{c + 1} '{grid[0][c] if not _is_blank(grid[0][c]) else ''}' {coverage[c]:.0%}"
        for c in range(n_cols)
    )
    candidates = [c for c in range(n_cols) if coverage[c] >= ID_COVERAGE_MIN]
    if not candidates:
        precision_lost = sum(
            1 for r in scope for c in range(n_cols) if c != role_col and normalize_id(r[c])[1] == "precision_lost"
        )
        raise ExclusionFileError(
            "exclusion_file_no_id_column",
            f"{name}: no column has at least {ID_COVERAGE_MIN:.0%} valid IDs "
            f"(column, row-0 value, coverage: {coverage_desc})"
            + (f" - {precision_lost} cell(s) look like IDs truncated by Excel (more than "
               f"{EXCEL_MAX_DIGITS} digits ending in 0): store the IDs as text" if precision_lost else ""),
        )
    if len(candidates) == 1:
        id_col, id_reason = candidates[0], "only column with valid IDs"
    else:
        scored = sorted(((_id_name_score(header_of(c)), coverage[c], c) for c in candidates), reverse=True)
        best_score = scored[0][0]
        tied = [c for score, _, c in scored if score == best_score]
        if best_score == 0 or len(tied) > 1:
            raise ExclusionFileError(
                "exclusion_file_ambiguous_id_column",
                f"{name}: several columns look like ID columns and the header names don't "
                f"tell them apart - keep a single ID column or name it 'SRT ID' "
                f"(column, row-0 value, coverage: {coverage_desc})",
            )
        id_col, id_reason = scored[0][2], f"header name '{grid[0][scored[0][2]]}'"

    has_header = normalize_id(grid[0][id_col])[1] != "valid"
    data = grid[1:] if has_header else grid
    role_reason = None
    if role_col is not None:
        role_reason = f"header name '{grid[0][role_col]}'" if role_best[2] and has_header             else f"content ({role_best[1]:.0%} role values)"

    # 3. Rows.
    ids = set()
    stats = {
        "rows_read": len(data),
        "rows_blank_id": 0,
        "rows_dropped_by_role": 0,
        "rows_blank_role": 0,
        "invalid_ids_in_dropped_rows": 0,
    }
    invalid_kept = []
    for row in data:
        if role_col is not None:
            role = normalize_role(row[role_col])
            if not role:
                stats["rows_blank_role"] += 1
                continue
            if role not in excluded_roles:
                stats["rows_dropped_by_role"] += 1
                if normalize_id(row[id_col])[1] in ("invalid", "precision_lost"):
                    stats["invalid_ids_in_dropped_rows"] += 1
                continue
        rater_id, status = normalize_id(row[id_col])
        if status == "blank":
            stats["rows_blank_id"] += 1
        elif status == "valid":
            ids.add(rater_id)
        else:
            invalid_kept.append((row[id_col], status))

    if invalid_kept:
        sample = ", ".join(
            f"'{v}'" + (" (Excel precision lost)" if s == "precision_lost" else "")
            for v, s in invalid_kept[:10]
        )
        raise ExclusionFileError(
            "exclusion_file_invalid_id",
            f"{name}: {len(invalid_kept)} invalid ID(s) in rows that should be excluded: {sample}"
            + (" ..." if len(invalid_kept) > 10 else "")
            + ". Fix the file (IDs must be complete, not in Excel scientific notation).",
        )

    warnings = []
    if not ids:
        warnings.append(f"{name}: no valid ID to exclude in the file")

    info = {
        "file": name,
        "sheet": "first sheet" if path.lower().endswith(".xlsx") else None,
        "id_column": f"#{id_col + 1} '{grid[0][id_col]}'" if has_header else f"#{id_col + 1} (no header)",
        "id_column_reason": id_reason,
        "role_column": (f"#{role_col + 1} '{grid[0][role_col]}'" if has_header else f"#{role_col + 1}") if role_col is not None else None,
        "role_column_reason": role_reason,
        "excluded_roles": sorted(excluded_roles) if role_col is not None else None,
        "ids_distinct": len(ids),
        **stats,
        "warnings": warnings,
    }
    return ids, info


# --- Week-level loading ------------------------------------------------------------

class WeekExclusions:
    """The union of every exclusion file found in one week folder."""

    def __init__(self, ids, files_info, warnings):
        self.ids = frozenset(ids)
        self.files_info = files_info
        self.warnings = list(warnings)

    def __bool__(self):
        return bool(self.files_info)

    def report(self):
        return {
            "files": self.files_info,
            "ids_distinct": len(self.ids),
            "warnings": list(self.warnings),
        }


def load_week_exclusions(folder, project_config=None):
    """Load and combine the exclusion files of a week folder. Returns a WeekExclusions
    (falsy when the folder has none). Raises ExclusionFileError for a broken file.

    DSL keys (top level of _project_config, both optional):
      exclusion_roles          : role values that mean "exclude" (default Training/
                                 trainee/in training), only used when a role column exists
      requires_exclusion_file  : warn in the report when a week has no exclusion file
    """
    project_config = project_config or {}
    roles = project_config.get("exclusion_roles") or DEFAULT_EXCLUDED_ROLES
    if isinstance(roles, str):
        roles = [roles]

    paths = find_exclusion_files(folder)
    warnings = []
    if not paths:
        if project_config.get("requires_exclusion_file"):
            warnings.append("this project requires a weekly exclusion file and none was found in the week folder")
        return WeekExclusions(set(), [], warnings)
    if len(paths) > 1:
        warnings.append(
            f"{len(paths)} exclusion files in the week folder - their IDs are combined: "
            f"{[os.path.basename(p) for p in paths]}"
        )

    all_ids, files_info = set(), []
    for path in paths:
        ids, info = parse_exclusion_file(path, roles)
        all_ids |= ids
        files_info.append(info)
        warnings.extend(info.pop("warnings"))
    return WeekExclusions(all_ids, files_info, warnings)


def _normalize_rater_series(series):
    """Comparable form of an eval rater_id column (string, trimmed, lowercased so a
    UUID matches regardless of case, no float '.0' tail)."""
    s = series.astype("string").str.strip().str.lower()
    return s.str.replace(r"^(\d+)\.0+$", r"\1", regex=True)


def apply_exclusions(df, exclusions, column="rater_id"):
    """Drop the rows of `df` whose `column` is an excluded ID.

    Returns (filtered_df, stats): rows_excluded, raters_excluded / ids_excluded (the
    distinct excluded IDs actually found in `df`) and ids_not_found (IDs of the file never
    seen in `df` - a typo, or simply a rater with no audited work in this file)."""
    stats = {"rows_excluded": 0, "raters_excluded": 0, "ids_excluded": [], "ids_not_found": []}
    if not exclusions or not exclusions.ids or df is None or df.empty or column not in df.columns:
        if exclusions and exclusions.ids:
            stats["ids_not_found"] = sorted(exclusions.ids)
        return df, stats

    rater = _normalize_rater_series(df[column])
    mask = rater.isin(exclusions.ids).fillna(False).astype(bool)
    seen = set(rater[mask].dropna().unique())
    stats["rows_excluded"] = int(mask.sum())
    stats["raters_excluded"] = len(seen)
    stats["ids_excluded"] = sorted(seen)
    stats["ids_not_found"] = sorted(exclusions.ids - seen)
    return df.loc[~mask].copy(), stats
