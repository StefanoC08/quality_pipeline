import pandas as pd
from pandas.errors import ParserError
import numpy as np
import csv
import glob
import json
import re
import os
import ast
import hashlib
from datetime import datetime, timedelta, timezone
from pipeline_lib.config import DATASET_HEADER, DATA_LOG_DIR_PATH, START_DATE_DEFAULT, QL_LEVELS
from pipeline_lib.config import EVAL_DTYPES
from pipeline_lib.config import SNAPSHOT_FILE_PATH
from pipeline_lib.queues import SnapshotManager
from pipeline_lib.lookups.queue_lookup import lookup_queue_names, lookup_queue_ids

# --- Logger
import logging
logger = logging.getLogger(__name__)

# Recognised _project_metric values (case-insensitive; drives the QL `score` primary
# metric selection in pipeline_lib/sql/levels/level_*.sql). Anything else - including
# blank/None - falls back to the accuracy/agreement behaviour, silently for blank/None
# but with a warning for a genuinely unrecognised value (see get_project_metadata()).
KNOWN_PROJECT_METRICS = {
    "accuracy", "agreement", "f1", "precision", "recall",
    "exact agreement", "relative agreement",
    "exact", "relative",  # short aliases accepted by the same SQL CASE (level_*.sql)
    "f1-score", "f1 score",  # common masterfile spelling, also aliased in the SQL CASE
}


# --- Load Project Masterfile DF

def load_project_info(filepath, sheet_name="Project List", active_only=False, include_deprecated=False):
    # include_deprecated: keep Deprecated rows too (historical reprocessing of a segment
    # deprecated after the week, e.g. utils/cutover_regression.py --include-deprecated).
    # Hidden rows stay excluded. The live pipeline never sets it.
    logger.debug(f"Loading Project Masterfile (active_only parameter:{active_only})")
    try:
        df = pd.read_excel(filepath, sheet_name=sheet_name, engine='openpyxl')
    except PermissionError:
        msg = f"project_master_list.xlsx is locked (open in Excel?) - close it and retry: {filepath}"
        logger.error(msg)
        raise PermissionError(msg) from None

    underscore_columns = [col for col in df.columns if col.startswith("_")]
    df_selected = df[underscore_columns].copy()
    df_selected.columns = [col[1:] for col in df_selected.columns] # Removes prefix _

    # Granularity: the grain the project's SOURCE DATA arrives at (the entry level of
    # the QL ladder - Label is the finest). Human-maintained list column; normalised to
    # lowercase to match config.QL_LEVELS. Unknown values are warned and treated as NA.
    if "Granularity" in df.columns:
        gran = df["Granularity"].astype("string").str.strip().str.lower()
        unknown = gran.dropna()[~gran.dropna().isin(QL_LEVELS)]
        if len(unknown):
            logger.warning("Masterfile Granularity value(s) outside %s: %s", QL_LEVELS, sorted(set(unknown)))
            gran = gran.where(gran.isin(QL_LEVELS))
        df_selected["granularity"] = gran
    else:
        df_selected["granularity"] = pd.NA

    df = df_selected.copy()

    # Registry model (project_master_list.xlsx): one row per project-segment with
    # explicit mercury/segment columns. The pipeline identity is the full segment id
    # and its format is an INVARIANT: <mercury_project_id>-<segment>, always, even for
    # single-segment projects (segment 0). Exposed as `project_id` for every downstream
    # consumer; rows violating the invariant are excluded loudly (processing them would
    # scatter malformed ids into queues, filenames and frozen parquet columns).
    if "pipeline_full_segment_id" in df.columns:
        df["project_id"] = df["pipeline_full_segment_id"].astype(str).str.strip()
        df["pipeline_segment"] = df["pipeline_segment"].fillna(0).astype(int).astype(str)

        # Mercury ids are 18-char Salesforce ids; the object prefix VARIES (a01, a0A, ...)
        # so it is not part of the invariant.
        expected = df["mercury_project_id"].astype(str).str.strip() + "-" + df["pipeline_segment"]
        well_formed = df["project_id"].str.fullmatch(r"[A-Za-z0-9]{18}-\d+") & (df["project_id"] == expected)
        if (~well_formed).any():
            bad = df.loc[~well_formed, "project_id"].tolist()
            logger.error(
                "Masterfile rows EXCLUDED - pipeline_full_segment_id must be "
                "<mercury_project_id>-<segment> and match the mercury/segment columns: %s", bad,
            )
            print(f"[ERROR] Masterfile rows excluded (malformed full segment id): {bad}")
            df = df[well_formed]

        # Soft guard on the raw folder convention: <project_id>_<clean_name>_<segment_name>.
        # Non-conforming names are only WARNED about (the row still loads) - but folder
        # discovery is a prefix match on <project_id>_, so those folders won't be found
        # until the masterfile column is regenerated.
        if "raw_folder_name" in df.columns:
            rfn = df["raw_folder_name"].astype(str).str.strip()
            conforming = pd.Series(
                [name.startswith(pid + "_") or name in ("", "nan", "None")
                 for name, pid in zip(rfn, df["project_id"])],
                index=df.index,
            )
            if (~conforming).any():
                bad_rfn = df.loc[~conforming, "project_id"].tolist()
                logger.warning(
                    "%d masterfile raw_folder_name value(s) do not start with '<project_id>_' "
                    "(convention: <mercury>-<segment>_<clean_name>_<segment_name>) - folder "
                    "discovery will not find them: %s%s",
                    len(bad_rfn), bad_rfn[:5], "..." if len(bad_rfn) > 5 else "",
                )
    else:
        # Legacy masterfile (project_masterfile.xlsx): derive the explicit columns from
        # the old n<digit> segment-suffix convention so downstream code sees one model.
        s = df["project_id"].astype(str).str.strip()
        parsed = s.str.extract(r'^(.*)n(\d)$')
        df["mercury_project_id"] = parsed[0].fillna(s)
        df["pipeline_segment"] = parsed[1].fillna("0")
        df["pipeline_full_segment_id"] = df["project_id"]
    if "pipeline_segment_name" not in df.columns:
        df["pipeline_segment_name"] = pd.NA
    if "project_target" not in df.columns:
        # Targets moved to the objective cache (Mode); no masterfile fallback available.
        df["project_target"] = pd.NA

    excluded = ["Hidden"] if include_deprecated else ["Hidden", "Deprecated"]
    df = df[~df["project_status"].isin(excluded)] # Do not include Hidden or Deprecated projects

    if active_only:
        df = df[df["project_status"] == "Active"]  # Use only active projects

    logger.debug(f"Returning Project List")
    return df

def filter_inactive_projects(new_entries_df, project_df):
    active_projects = project_df[project_df["project_status"] == "Active"]
    merged_df = new_entries_df.merge(active_projects[["project_id"]], on="project_id", how="inner")
    return merged_df


# --- Extract File Pattern from Project Config
def get_project_metadata(project_id, project_list):

    project_rows = project_list.loc[project_list["project_id"] == project_id]
    if project_rows.empty:
        logger.error(f"Project ID '{project_id}' not found in project list")
        print(f"[ERROR] Project ID '{project_id}' not found in project list")
        return None

    project_row = project_rows.iloc[0]

    metadata = {}
    metadata["project_id"] = project_row.get("project_id")
    metadata["mercury_project_id"] = project_row.get("mercury_project_id")
    metadata["pipeline_segment"] = str(project_row.get("pipeline_segment", "0"))
    metadata["pipeline_segment_name"] = project_row.get("pipeline_segment_name")
    metadata["project_name"] = project_row.get("project_name")
    metadata["project_codename"] = project_row.get("project_codename")
    metadata["project_config"] = project_row.get("project_config")
    metadata["project_status"] = project_row.get("project_status")
    metadata["project_is_active"] = project_row.get("project_is_active", False).astype(bool)
    metadata["raw_folder_name"] = project_row.get("raw_folder_name", None)

    # Source-data grain (QL ladder entry level). Missing -> assume the finest ('label')
    # with a warning: granular processing is the safe default.
    granularity = project_row.get("granularity")
    if granularity is None or pd.isna(granularity):
        logger.warning("No Granularity set in the masterfile for %s - assuming 'label'", project_id)
        granularity = "label"
    metadata["granularity"] = str(granularity)

    start_date = pd.to_datetime(project_row.get("project_start_date"), errors='coerce')
    data_start_date = pd.to_datetime(START_DATE_DEFAULT)
    
    metadata["project_start_date"] = (
        start_date
        if pd.notna(start_date) and start_date >= data_start_date
        else data_start_date
    )
    

    end_date = project_row.get("project_end_date", None)
    if end_date is None or pd.isna(end_date):
        metadata["project_end_date"] = None
    else:
        metadata["project_end_date"] = pd.to_datetime(end_date, errors='coerce')

    # Target: gone from the new registry (it comes from the objective cache); parse it
    # only when a legacy masterfile still provides one, otherwise None.
    raw_target = project_row.get("project_target", None)
    target_goal = None
    if raw_target is not None and not pd.isna(raw_target):
        try:
            if isinstance(raw_target, str) and raw_target.strip().endswith('%'):
                target_goal = float(raw_target.strip().replace('%', '')) / 100.0
            else:
                target_goal = float(raw_target)
                if target_goal > 1:
                    target_goal = target_goal / 100.0
        except (TypeError, ValueError):
            logger.error(f"Invalid project_target for '{project_id}': {raw_target!r}")
    metadata["project_target"] = target_goal

    metadata["project_methodology"] = project_row.get("project_methodology", None)
    raw_metric = project_row.get("project_metric", None)
    metadata["project_metric"] = raw_metric
    metric_str = (
        ""
        if raw_metric is None or (isinstance(raw_metric, float) and pd.isna(raw_metric))
        else str(raw_metric).strip()
    )
    if metric_str and metric_str.lower() not in KNOWN_PROJECT_METRICS:
        logger.warning(
            "unknown _project_metric '%s' for '%s' - score falls back to accuracy/agreement",
            metric_str, project_id,
        )
    metadata["project_data_type"] = project_row.get("project_data_type", None)
    metadata["project_base"] = project_row.get("project_base", None)

    project_config = project_row.get("project_config", "")
    if isinstance(project_config, float) and np.isnan(project_config):
        project_config = {}
    else:
        project_config = str(project_config)
        if project_config == "":
            project_config = {}
        else:
            try:
                project_config = json.loads(project_config)
            except json.JSONDecodeError:
                logger.error("JSON Parsing error")
                project_config = {}

    metadata["project_config"] = project_config

    return metadata


def extract_file_pattern(files_filter_dict):

    starts = files_filter_dict.get("begins_with", "")
    ends = files_filter_dict.get("ends_with", "")
    contains = files_filter_dict.get("contains", [])
    # Optional DSL key (default absent/false = unchanged case-sensitive behaviour). When
    # true, begins_with/contains/ends_with are all matched case-insensitively via the
    # inline (?i) regex flag - re.compile() (the caller, rawdata_fetch.py) honours it
    # with no other change needed on its side.
    case_insensitive = bool(files_filter_dict.get("match_case_insensitive", False))

    # Normalize contains
    if isinstance(contains, str):
        contains = [contains]
    elif not isinstance(contains, list):
        contains = []

    pattern = "(?i)^" if case_insensitive else "^"

    # Start pattern
    if starts:
        pattern += re.escape(starts)
    else:
        pattern += ".*"

    # Contains
    for item in contains:
        pattern += ".*" + re.escape(item)

    # End pattern: a string, or a list of alternatives (e.g. [".csv", ".xlsx"] when a
    # source switches export format) - any of them may close the name.
    if isinstance(ends, (list, tuple)):
        ends = [e for e in ends if isinstance(e, str) and e]
        if ends:
            pattern += ".*(?:" + "|".join(re.escape(e) for e in ends) + ")$"
        else:
            pattern += ".*$"
    elif ends:
        pattern += ".*" + re.escape(ends) + "$"
    else:
        pattern += ".*$"
    
    logger.debug(f"Pattern extracted. Metadata: {files_filter_dict} >>> Pattern: {pattern}")
    return pattern



def get_project_target(project_id, project_list):
    match = project_list[project_list["project_id"] == project_id]
    if match.empty:
        logger.error(f"Get-Project-Target: Project ID '{project_id}' not found in project list")
        return None
    
    raw_target = match["project_target"].iloc[0]
    if raw_target is None or pd.isna(raw_target):
        # No masterfile target in the new registry: the objective cache is the source.
        return None

    try:
        # String with %
        if isinstance(raw_target, str) and raw_target.strip().endswith('%'):
            return float(raw_target.strip().replace('%', '')) / 100.0

        # If numeric string (decimal)
        target = float(raw_target)

        # If > 1, probably in percent format (eg. 90)
        if target > 1:
            return target / 100.0
        return target

    except Exception as e:
        logger.error(f"Get-Project-Target: Invalid target format for project '{project_id}': {raw_target} ({e})")
        return None


def get_project_methodology(project_id, project_list):
    match = project_list[project_list["project_id"] == project_id]
    if match.empty:
        logger.error(f"Get-Project-Methodology: Project ID '{project_id}' not found in project list")
        return None
    
    project_methodology = match.iloc[0]["project_methodology"]
    #methodology_map = {
    #    "Audits": "audit",
    #    "Spot-check": "audit",
    #    "Golden Sets": "audit",
    #    "Quiz Sets": "audit",
    #    "Multi-Review": "multi",
    #    "Rubric": "rubric"
    #}

    #result = methodology_map.get(project_methodology)
    result = project_methodology
    if result is None:
        logger.error(f"Unknown project methodology '{project_methodology}' for project ID '{project_id}'")
    return result

def get_project_base(project_id, project_list):
    match = project_list[project_list["project_id"] == project_id]
    if match.empty:
        logger.error(f"Get-Project-Base: Project ID '{project_id}' not found in project list")
        return None
    
    project_base = match.iloc[0]["project_base"]

    if project_base is None:
        logger.error(f"Unknown project methodology '{project_base}' for project ID '{project_id}'")
    return project_base


CONSENSUS_RULES = ("majority", "plurality", "plurality_median", "precomputed")
AGREEMENT_UNITS = ("label", "job")


def _get_dsl_choice(project_id, project_list, key, allowed, default):
    """Optional top-level DSL key restricted to `allowed`. An invalid value raises: a silently
    ignored scoring option would change every score."""
    match = project_list[project_list["project_id"] == project_id]
    if match.empty:
        return default
    raw = match.iloc[0].get("project_config")
    if raw is None or (isinstance(raw, float) and pd.isna(raw)) or str(raw).strip() == "":
        return default
    try:
        config = raw if isinstance(raw, dict) else json.loads(str(raw))
    except json.JSONDecodeError:
        return default
    value = config.get(key, default) if isinstance(config, dict) else default
    if value not in allowed:
        raise ValueError(f"invalid {key} {value!r} for project {project_id} (expected one of {allowed})")
    return value


def get_project_consensus_rule(project_id, project_list):
    """DSL `consensus_rule`: "majority" (default, strict >50%) or "plurality" (unique top response) or "plurality_median" (plurality, ties broken towards the median) or "precomputed" (base ordm only: the transformer supplies the consensus in auditor_response)."""
    return _get_dsl_choice(project_id, project_list, "consensus_rule", CONSENSUS_RULES, "majority")


def get_project_agreement_unit(project_id, project_list):
    """DSL `agreement_unit`: "label" (default) or "job" (a job agrees only if all labels agree)."""
    return _get_dsl_choice(project_id, project_list, "agreement_unit", AGREEMENT_UNITS, "label")


def get_project_objective_targets(project_id, project_list):
    """Raw DSL `objective_targets` ({market or "*": target}) or None. Validated and applied
    by objective_cache.normalize_objective_targets / _apply_target_fallback (QL time):
    fills the objectives Mercury has no Quality target for."""
    match = project_list[project_list["project_id"] == project_id]
    if match.empty:
        return None
    raw = match.iloc[0].get("project_config")
    if raw is None or (isinstance(raw, float) and pd.isna(raw)) or str(raw).strip() == "":
        return None
    try:
        config = raw if isinstance(raw, dict) else json.loads(str(raw))
    except json.JSONDecodeError:
        return None
    return config.get("objective_targets") if isinstance(config, dict) else None


def load_roster_list(filepath):
    if not os.path.exists(filepath):
        logging.warning(f"Roster file not found: {filepath}")
        return {}
    
    df = load_df_from_filepath(filepath)
    df.columns = [col.strip().lower() for col in df.columns]

    # Identifies market column
    market_pattern = re.compile(r"^[A-Z]{2}-[A-Z]{2}$", re.IGNORECASE)
    market_col = None
    for col in df.columns:
        if "market" in col.lower():
            # Half values should be market codes (EN-US ecc.)
            vals = df[col].dropna().astype(str)
            matches = [bool(market_pattern.match(v)) for v in vals]
            if sum(matches) >= len(vals)//2:
                market_col = col
                break
    
    # Identifies column contributor_id/SRT ID
    srt_col = None
    possible = ["srt", "id", "contributor", "rater"]
    for col in df.columns:
        if any(x in col.lower() for x in possible):
            vals = df[col].dropna().astype(str)
            # Half values should be long numeric strings (>=10 digits)
            num_matches = [bool(re.match(r"^[#']?\d{10,}$", v)) for v in vals]
            if sum(num_matches) >= len(vals)//2:
                srt_col = col
                break
    
    if market_col is None or srt_col is None:
        logging.error("Roster file missing required columns (market or contributor ID)")
        return {}

    # Normalize SRT ID (removes quotes and #)
    def normalize_id(s):
        return re.sub(r"^[#']", '', str(s))

    df[srt_col] = df[srt_col].apply(normalize_id)

    # Dedupe
    unique_pairs = df[[srt_col, market_col]].drop_duplicates()

    # Creates dictionary
    srt_market_dict = dict(zip(unique_pairs[srt_col], unique_pairs[market_col]))

    return srt_market_dict


def load_email_list(filepath):
    if not os.path.exists(filepath):
        logging.warning(f"Email map file not found: {filepath}")
        return {}
    
    df = load_df_from_filepath(filepath)
    df.columns = [col.strip().lower() for col in df.columns]

    email_pattern = re.compile(r"^[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}$", re.IGNORECASE)
    email_col = None

    email_name_hints = ["email", "e-mail", "mail"]
    candidate_cols = sorted(
        df.columns,
        key=lambda c: (0 if any(h in c for h in email_name_hints) else 1)
    )

    for col in candidate_cols:
        vals = df[col].dropna().astype(str).str.strip()
        if len(vals) == 0:
            continue
        matches = [bool(email_pattern.match(v)) for v in vals]
        if sum(matches) >= len(vals) // 2:
            email_col = col
            break

    # --- Identify SRT/Contributor ID column ---
    srt_col = None
    possible = ["srt", "id", "contributor", "rater"]
    for col in df.columns:
        if any(x in col for x in possible):
            vals = df[col].dropna().astype(str).str.strip()
            if len(vals) == 0:
                continue
            # Half values should be long numeric strings (>=10 digits), optionally prefixed by # or '
            num_matches = [bool(re.match(r"^[#']?\d{10,}$", v)) for v in vals]
            if sum(num_matches) >= len(vals) // 2:
                srt_col = col
                break

    if email_col is None or srt_col is None:
        logging.error("Email list file missing required columns (email or contributor ID)")
        return {}

    # --- Normalize ---
    def normalize_id(s):
        return re.sub(r"^[#']", "", str(s).strip())

    def normalize_email(s):
        return str(s).strip().lower()

    df[srt_col] = df[srt_col].apply(normalize_id)
    df[email_col] = df[email_col].apply(normalize_email)

    # keep only plausible emails (extra safety)
    df = df[df[email_col].apply(lambda x: bool(email_pattern.match(x)))]

    # --- Dedupe ---
    unique_pairs = df[[email_col, srt_col]].drop_duplicates()

    # --- Build dict: email -> srtid ---
    email_srt_dict = dict(zip(unique_pairs[email_col], unique_pairs[srt_col]))

    return email_srt_dict


# DATES

def get_friday_of_week(date):
    try:
        date = pd.to_datetime(date, errors='coerce')

        if pd.isna(date):
            raise ValueError("Invalid or missing date")

        weekday = date.weekday()  # 0=Mon, ..., 6=Sun
        custom_weekday = (weekday + 2) % 7
        days_to_friday = (6 - custom_weekday) % 7

        return date + timedelta(days=days_to_friday)

    except Exception as e:
        print(f"get_friday_of_week: invalid input '{date}' — {e}")
        return pd.NaT

def generate_we_dates(start_date, end_date=None):
    first_friday = get_friday_of_week(start_date)
    today = pd.Timestamp.today()

    if not end_date or pd.isna(end_date):
        end_date = today-timedelta(weeks=0)
    else:
        end_date = pd.to_datetime(end_date)

    end_friday = get_friday_of_week(end_date)
    return [first_friday + timedelta(weeks=i) for i in range(((end_friday - first_friday).days // 7) + 1)] # type:ignore



# Extracts list of weekendings from transformed dataframes' data

def get_content_weeks(submission_date_series):
    if submission_date_series is None or submission_date_series.empty:
        logger.warning(f"Submission date series is None or empty. Returning empty array")
        return []
    dates = pd.to_datetime(submission_date_series, errors='coerce')
    weekending_dates = dates.map(get_friday_of_week)
    unique_dates = weekending_dates.dropna().unique()
    return sorted([d.strftime("%Y-%m-%d") for d in unique_dates])



# TRANSFORMED FILES FUNCTIONS

def clean_filename(orig_filename, max_len=21):
    cleaned = re.sub(r'[^a-zA-Z0-9]', '', orig_filename)
    if max_len:
        cleaned = cleaned[:max_len].ljust(max_len, "0")
    return cleaned


def generate_transformed_filename(project_id, data_week, orig_filename, content_week=None):
    new_name_no_ext = os.path.splitext(orig_filename)[0]
    cleaned = clean_filename(new_name_no_ext)
    max_middle_len = 21
    #max_middle_len = 58 - len(base) - len(suffix)
    short_clean_name = cleaned[:max_middle_len].ljust(max_middle_len, "0")
    week_str = pd.to_datetime(data_week).strftime("%Y-%m-%d")
    base = f"{project_id}_{week_str}_{short_clean_name}_"

    if content_week:
        # Parquet
        content_week_str = pd.to_datetime(content_week).strftime("%Y%m%d")
        suffix = f"C{content_week_str}.parquet"
    else:
        # UQ (CSV)
        suffix = "UQ.csv"
    
    filename = f"{base}{suffix}"
    return filename



# FILE HANDLING

def load_df_from_filepath(file_path, sheet_name=None):
    SUSPICIOUS_PATTERNS = [
        #r'Object flaw,\s*artifacts',
        r'\\"',
        r'\\,"',
        r'//',
    ]
    def _header_looks_suspicious(df: pd.DataFrame) -> bool:
        cols = ",".join(map(str, df.columns))
        return any(re.search(p, cols) for p in SUSPICIOUS_PATTERNS)
    
    
    logger.debug(f"Loading dataframe from path: {file_path}")
    if not os.path.exists(file_path):
        logger.error(f"Unable to load dataframe from filepath. File not found {file_path}")
        raise FileNotFoundError(f"File not found: {file_path}")
    
    _, ext = os.path.splitext(file_path.lower())

    try:
        if ext == ".csv":
            encodings = ("utf-8", "latin1")
            last_err = None

            # 1) Prova strict
            for enc in encodings:
                try:
                    logger.debug(f"CSV strict read (engine=c, {enc})")
                    df = pd.read_csv(
                        file_path, dtype=str, keep_default_na=False, index_col=False,
                        encoding=enc, engine="c", quotechar='"', on_bad_lines="error"
                    )
                    if _header_looks_suspicious(df):
                        print(f"DEBUG-header looks suspicious: {df.head(5)}")
                        logger.warning("Suspicious header detected → retrying permissive parser")
                        raise ParserError("Suspicious header")
                    
                    return df
                except (UnicodeDecodeError, ParserError) as e:
                    logger.info(f"Strict read failed/suspicious ({enc}): {e}")
                    last_err = e

            # 2) Fallback permissive
            for enc in encodings:
                try:
                    logger.debug(f"CSV permissive read (engine=python, escape='\\\\', {enc})")
                    
                    return pd.read_csv(
                        file_path, dtype=str, keep_default_na=False, index_col=False,
                        encoding=enc, engine="python", quotechar='"',
                        escapechar='\\', on_bad_lines="error"
                    )
                except (UnicodeDecodeError, ParserError) as e:
                    logger.info(f"Permissive read failed with {enc}: {e}")
                    last_err = e

            raise ValueError(f"Unable to parse CSV (strict/permissive failed): {last_err}")


        elif ext in (".xlsx", ".xls"):
            logger.debug("Loading Excel file")

            if sheet_name is not None:
                # Caller named an explicit sheet (e.g. AGGREGATE module_config.sheet_name) -
                # no silent fallback here, a missing sheet is a real config/delivery error.
                logger.debug(f"Loading explicit sheet '{sheet_name}'")
                return pd.read_excel(
                    file_path,
                    sheet_name=sheet_name,
                    engine="openpyxl",
                    dtype=str,
                    keep_default_na=False
                )

            try:
                logger.debug("Trying to load sheet 'spotcheck_data'")
                return pd.read_excel(
                    file_path,
                    sheet_name="spotcheck_data",
                    engine="openpyxl",
                    dtype=str,
                    keep_default_na=False
                )
            except ValueError as e:
                # ValueError is sheet doesn't exist
                logger.warning(
                    "Sheet 'spotcheck_data' not found, falling back to sheet[0]"
                )
                logger.debug(f"Excel fallback reason: {e}")

                return pd.read_excel(
                    file_path,
                    sheet_name=0,
                    engine="openpyxl",
                    dtype=str,
                    keep_default_na=False
                )

        else:
            logger.error(f"Unsupported file type: {ext}")
            raise ValueError(f"Unsupported file type: {ext}")

    except Exception as e:
        logger.error(f"Failed to load file {file_path}: {e}")
        raise ValueError(f"Failed to load file {file_path}: {e}")
    


def save_df_to_filepath(df, output_path):
    logger.debug(f"Saving dataframe to path: {output_path}")
    df.to_csv(
        output_path,
        index=False,
        sep=",",
        encoding="utf-8-sig",
        quoting=csv.QUOTE_MINIMAL,
        lineterminator="\n"
    )

def has_at_least_one_data_row(file_path, unreadable=None):
    # `unreadable`: optional list; a file that raises on read (transient sync/lock errors,
    # e.g. [Errno 22]) is appended to it so the caller can tell "unreadable" from "empty".
    try:
        if file_path.lower().endswith(".csv"):
            df_sample = pd.read_csv(file_path, nrows=2)
        elif file_path.lower().endswith((".xls", ".xlsx")):
            df_sample = pd.read_excel(file_path, nrows=2)
        else:
            return False  # unsupported extension
        return len(df_sample) >= 1
    except Exception as e:
        logging.warning(f"Error reading file {file_path}: {e}")
        if unreadable is not None:
            unreadable.append(os.path.basename(file_path))
        return False

# PROJECT FOLDERS AND WEEK FOLDERS

def get_project_folder(project_id, rawdata_root):
    logger.debug(f"Getting Project Folder of Project ID: {project_id}")
    if not isinstance(project_id, str) or not project_id.strip():
        logger.error(f"Invalid project ID provided: {project_id}")
        raise ValueError("Invalid project ID provided.")
    try:
        folders = [f for f in os.listdir(rawdata_root) if os.path.isdir(os.path.join(rawdata_root, f))]
    except FileNotFoundError:
        logger.error(f"Root folder not found: {rawdata_root}")
        raise FileNotFoundError(f"Root folder not found: {rawdata_root}")

    # Raw folder naming convention: <pipeline_project_id>_<clean_name>_<segment_name>,
    # i.e. the folder always starts with the full <mercury>-<segment> id followed by an
    # underscore. Discovery is a plain prefix match - no id translation.
    folder_prefix = f"{project_id}_"
    project_folders = [f for f in folders if f.startswith(folder_prefix)]
    exists = bool(project_folders)
    logger.debug(f"Project ID: {project_id} - Project Folder exists {exists}")

    if not exists:
        return {
            "exists": False,
            "name": None,
            "path": None
        }

    # Take the first matching folder (assuming project_id is unique)
    project_folder_name = project_folders[0]
    project_folder_path = os.path.join(rawdata_root, project_folder_name)
    logger.debug(f"Project ID: {project_id} - Project Folder name {project_folder_name}")

    # Return project folder name and path
    return {
        "exists": True,
        "name": project_folder_name,
        "path": project_folder_path
    }
    
def get_week_folder(data_week, project_id, rawdata_root):
    logger.debug(f"Getting Week folder for project id: {project_id}, data week: {data_week}")
    if data_week is None:
        logger.error(f"Missing 'data_week'. Expected a string or datetime. Provided: {data_week}")
        raise ValueError("Missing 'data_week'. Expected a string or datetime.")

    try:
        data_week_dt = pd.to_datetime(data_week)
    except Exception:
        logger.error(f"Invalid 'data_week'. Could not convert to datetime. Provided: {data_week}")
        raise ValueError("Invalid 'data_week'. Could not convert to datetime.")
    
    # Convert date to 'YYYY.MM.DD' and prepend 'WE '
    data_week_str = data_week_dt.strftime("%Y.%m.%d")
    week_folder_name = "WE " + data_week_str

    project_folder_info = get_project_folder(project_id, rawdata_root)
    if not project_folder_info["exists"]:
        logger.debug(f"Project-week folder does not exist.")
        return {
            "exists": None,
            "name": None,
            "path": None
        }
    
    project_folder_name = project_folder_info["name"]
    week_folder_path = os.path.join(rawdata_root, project_folder_name, week_folder_name)
    logger.debug(f"Returning project-week folder for: {project_id} - {week_folder_name}")
    return {
        "exists": bool(os.path.isdir(week_folder_path)),
        "name": week_folder_name,
        "path": week_folder_path
    }


# LIST HANDLING

def parse_file_list(val):
    logger.debug(f"Parsing list: {val}")
    if isinstance(val, list):
        return val
    if isinstance(val, str):
        try:
            return ast.literal_eval(val)
        except Exception as e:
            logger.error(f"Failed to parse string to list: {e} -> {val}")
            #print(f"[ERROR] Failed to parse string to list: {e} -> {val}")
    return []

def compare_files_list(prev, curr):
    logger.debug(f"Comparing file lists: {prev} - {curr}")
    prev_files = parse_file_list(prev)
    curr_files = parse_file_list(curr)
    
    # A file's identity is its content hash plus the week's rater exclusion fingerprint
    # (rater_exclusion.folder_fingerprint): editing the exclusion file re-enqueues every
    # raw file of the week. Snapshots predating the key read it as "" - the same value a
    # folder without an exclusion file carries - so they never cause a spurious re-enqueue.
    def _identity(f):
        return (f["hash"], f.get("exclusion_hash", "") or "")

    new_files = []
    prev_hashes = set(_identity(f) for f in prev_files)
    for f in curr_files:
        if _identity(f) not in prev_hashes:
            logger.debug(f"Hash is different for file: {f} hash:{f['hash']} - not in prev hashes:{prev_hashes}")
            #print(f"Hash is different for file: {f} hash:{f['hash']} - not in prev hashes:{prev_hashes}")
            #print(f"[DEBUG] {prev_files} VS {curr_files}")
            new_files.append(f)
    return new_files


# DATASET TYPE UTILS
def get_dataset_type(file_path):
    dataset_type = DATASET_HEADER

    if not os.path.exists(file_path):
        #logger.error(f"File not found: {file_path}")
        return None

    try:
        if file_path.lower().endswith(".csv"):
            df = pd.read_csv(file_path, nrows=0, dtype=str)

        elif file_path.lower().endswith((".xls", ".xlsx")):
            # Try spotcheck_data sheet first
            try:
                df = pd.read_excel(
                    file_path,
                    sheet_name="spotcheck_data",
                    nrows=0,
                    dtype=str,
                    engine="openpyxl"
                )
            except ValueError:
                # Sheet does not exist: fallback
                df = pd.read_excel(
                    file_path,
                    sheet_name=0,
                    nrows=0,
                    dtype=str,
                    engine="openpyxl"
                )
        else:
            return None

    except Exception:
        return None

    header = df.columns.str.strip().tolist()

    for dtype, required_cols in dataset_type.items():
        if set(required_cols).issubset(header):
            return dtype

    return None


def check_dataset_type(file_path, dataset_type):
    if dataset_type == "ANY":
        return True

    dtype = get_dataset_type(file_path)
    if dtype is None:
        logger.error(f"No dataset type returned for file: {file_path}")
        return None
    return True if dtype == dataset_type else False



def convert_to_eval(df: pd.DataFrame, project_base=None, project_methodology=None, project_metric=None, project_target=None,
                    mercury_project_id=None, segment=None, schema=list(EVAL_DTYPES.keys())) -> pd.DataFrame:
    eval_df =df.copy()

    # mercury_project_id / segment come from the registry (explicit columns in
    # project_master_list.xlsx, passed through project_metadata). The legacy fallback
    # parses the old "<projectid>n<segment>" suffix convention out of project_id.
    if mercury_project_id is not None and segment is not None:
        eval_df["mercury_project_id"] = str(mercury_project_id)
        eval_df["segment"] = str(segment)
    else:
        s = eval_df["project_id"].astype("string").str.strip()
        parsed = s.str.extract(r'^(.*)[n](\d)$')
        eval_df["mercury_project_id"] = parsed[0].fillna(s)
        eval_df["segment"] = parsed[1].fillna("0").astype(str)

    # Rating queue columns: emitted by the TRANSFORMERS with these names (each dataset
    # declares what is a rating queue vs an audit queue - see the module docs). Missing
    # columns are added as NA; then the id<->name gaps are filled via the Mode queue
    # lookup cache.
    if "rating_queue_id" not in eval_df.columns:
        eval_df["rating_queue_id"] = pd.NA
    else:
        eval_df["rating_queue_id"] = eval_df["rating_queue_id"].astype("string")
        # rimuovo spazi, apici ed estraggo solo la parte numerica (es. " 1234 " -> "1234", "'5678'" -> "5678")
        eval_df["rating_queue_id"] = eval_df["rating_queue_id"].str.strip().str.replace(r"[^0-9]", "", regex=True).replace("", pd.NA)

    if "rating_queue_name" not in eval_df.columns:
        eval_df["rating_queue_name"] = pd.NA

    # Seleziona le righe che hanno rating_queue_id valorizzato ma rating_queue_name = NaN
    # e popola il nome con un lookup massivo sui soli id distinti (no lookup per riga)
    missing_queue_name = eval_df["rating_queue_name"].isna() & eval_df["rating_queue_id"].notna()
    if missing_queue_name.any():
        id_to_name = lookup_queue_names(eval_df.loc[missing_queue_name, "rating_queue_id"].unique())
        looked_up_names = eval_df.loc[missing_queue_name, "rating_queue_id"].astype(str).map(id_to_name)
        resolved_names = looked_up_names.notna()
        if resolved_names.any():
            eval_df.loc[looked_up_names.index[resolved_names], "rating_queue_name"] = \
                looked_up_names.loc[resolved_names].astype("string")
        if (~resolved_names).any():
            unresolved_ids = eval_df.loc[looked_up_names.index[~resolved_names], "rating_queue_id"]
            logger.warning(
                "Queue-name lookup left %d row(s) unresolved for queue id(s): %s",
                int((~resolved_names).sum()),
                sorted(unresolved_ids.astype(str).unique().tolist()),
            )

    # Seleziona le righe che hanno rating_queue_name valorizzato ma rating_queue_id = NaN
    # e popola l'id con un lookup massivo sui soli nomi distinti (no lookup per riga)
    missing_queue_id = eval_df["rating_queue_id"].isna() & eval_df["rating_queue_name"].notna()
    if missing_queue_id.any():
        name_to_id = lookup_queue_ids(eval_df.loc[missing_queue_id, "rating_queue_name"].unique())
        looked_up_ids = eval_df.loc[missing_queue_id, "rating_queue_name"].astype(str).map(name_to_id)
        resolved_ids = looked_up_ids.notna()
        if resolved_ids.any():
            eval_df.loc[looked_up_ids.index[resolved_ids], "rating_queue_id"] = \
                looked_up_ids.loc[resolved_ids].astype("string")
        if (~resolved_ids).any():
            unresolved_names = eval_df.loc[looked_up_ids.index[~resolved_ids], "rating_queue_name"]
            logger.warning(
                "Queue-id lookup left %d row(s) unresolved for queue name(s): %s",
                int((~resolved_ids).sum()),
                sorted(unresolved_names.astype(str).unique().tolist()),
            )

    # normalizza a stringa prima di salvare per evitare colonne a tipo misto e parquet incoerenti
    eval_df["rating_queue_id"] = eval_df["rating_queue_id"].astype("string")


    # Detect scoring methodology (rubric_penalties VS weighted_labels)
    if "rubric" in eval_df.columns:
        scoring_methodology = "rubric_penalty"
    else:
        scoring_methodology = "weighted_labels"

    remapping = {
        "project_id": "pipeline_project_id",
        # AUDIT and MULTI
        "parent_label": "label",
        "is_correct": "is_label_correct",
    }
    if scoring_methodology == "rubric_penalty":
        # HALO
        remapping["overall_score"] = "job_manual_score"
        remapping["rubric"] = "label"
        remapping["rubric_score"] = "rubric_credit"
        remapping["factor"] = "weight"

    eval_df.rename(columns=remapping, inplace=True)

    # HALO/GALA and the "outcome" branch of mod_generic produce a float
    # job_overall_correct (1.0/0.0, or a continuous manual score when
    # use_manual_score_as_override is set); fold it into job_override_score
    # so every module reports the job-level override through a single numeric column.
    if "job_overall_correct" in eval_df.columns:
        eval_df["job_override_score"] = pd.to_numeric(eval_df["job_overall_correct"], errors="coerce")
        eval_df.drop(columns=["job_overall_correct"], inplace=True)

    eval_df["scoring_methodology"] = scoring_methodology
    eval_df["pipeline_base"] = project_base
    eval_df["pipeline_methodology"] = project_methodology
    eval_df["pipeline_metric"] = project_metric
    eval_df["pipeline_project_target"] = project_target
    eval_df = eval_df.reindex(columns=schema)

    # Dates/weeks are datetime64 at this point (broadcast from a single Timestamp)
    # format to a clean ISO date string before the generic dtype cast below, otherwise
    # astype("string") on a datetime64 column yields "YYYY-MM-DD 00:00:00".
    for col in ("reporting_week", "content_week", "job_date"):
        if col in eval_df.columns and pd.api.types.is_datetime64_any_dtype(eval_df[col]):
            eval_df[col] = eval_df[col].dt.strftime("%Y-%m-%d")

    # Enforce a fixed dtype per column so every eval parquet file shares the same
    # physical schema, regardless of which columns the source module populated.
    for col, dtype in EVAL_DTYPES.items():
        if col in eval_df.columns:
            try:
                if dtype in ("float64", "int64"):
                    # pd.NA (e.g. inherited from a nullable boolean/string column)
                    # can't be cast directly to numpy float64/int64; coerce first.
                    eval_df[col] = pd.to_numeric(eval_df[col], errors="coerce")
                eval_df[col] = eval_df[col].astype(dtype)
            except (TypeError, ValueError):
                logger.error(f"Failed to cast eval column '{col}' to dtype '{dtype}'")
                raise

    return eval_df


def resolve_project_module(package: str, project_id: str) -> str:
    """Resolve the module name for a project's dedicated transformer file.

    Filename convention: mod_<pipeline_project_id>_<Codename>.py, where the pipeline id
    is the full <mercury>-<segment> form and the codename is alphanumeric (the bare
    mod_<pipeline_project_id>.py is also accepted). The hyphen is fine here: modules are
    loaded via importlib, which - unlike the `import` statement - has no identifier
    restriction on the name.

    Raises ImportError when nothing matches or more than one codename variant exists.
    """
    import importlib.util

    spec = importlib.util.find_spec(package)
    if spec is None or not spec.submodule_search_locations:
        raise ImportError(f"Package '{package}' not found")
    package_dir = list(spec.submodule_search_locations)[0]

    bare = f"mod_{project_id}"
    if os.path.exists(os.path.join(package_dir, bare + ".py")):
        return f"{package}.{bare}"

    matches = sorted(
        os.path.basename(p)[:-3]
        for p in glob.glob(os.path.join(package_dir, f"mod_{project_id}_*.py"))
    )
    if not matches:
        raise ImportError(
            f"No module file mod_{project_id}[_<codename>].py found in {package_dir}"
        )
    if len(matches) > 1:
        raise ImportError(
            f"Ambiguous module files for project {project_id} in {package_dir}: {matches}"
        )
    return f"{package}.{matches[0]}"


# HASH UTILS

def hash_header(file_path):
    hasher = hashlib.md5()

    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Hash_Header - File not found: {file_path}")

    if file_path.lower().endswith('.csv'):
        df = pd.read_csv(file_path, nrows=0, dtype=str)
    elif file_path.lower().endswith(('.xls', '.xlsx')):
        df = pd.read_excel(file_path, nrows=0, dtype=str)
    else:
        raise ValueError(f"Hash_Header - Unsupported file type: {file_path}")
    
    # Hash of sorted columns
    sorted_columns = sorted(df.columns.astype(str))
    header_string = '|'.join(sorted_columns).strip()
    md5_hash = hashlib.md5(header_string.encode('utf-8')).hexdigest()

    return md5_hash


def hash_file(file_path):
    hasher = hashlib.md5()
    
    # Filename
    filename = os.path.basename(file_path)
    hasher.update(filename.encode('utf-8'))
    
    # File size
    size = os.path.getsize(file_path)
    hasher.update(str(size).encode('utf-8'))

    # File modification time (mtime)
    #mtime = int(os.path.getmtime(file_path))
    #hasher.update(str(mtime).encode('utf-8'))

    # File chunks
    #with open(file_path, 'rb') as f:
    #    while chunk := f.read(8192):
    #        hasher.update(chunk)
        
    return hasher.hexdigest()


def log_directory_contents(df):
    dir_log_file = os.path.join(DATA_LOG_DIR_PATH, "directory_log.csv")

    if os.path.exists(dir_log_file):
        df.to_csv(dir_log_file, mode='a', header=False, index=False)
    else:
        df.to_csv(dir_log_file, mode='w', header=True, index=False)


def cleanup_snapshot_queue(keep_last_n=10):
    logger.debug(f"Cleaning up snapshot queue (keep_last_n={keep_last_n})")
    manager = SnapshotManager(SNAPSHOT_FILE_PATH)
    result = manager.prune(keep_last_n=keep_last_n)
    logger.info(
        f"Snapshot queue cleanup: kept {result['kept_ids']} snapshot_id(s), "
        f"removed {result['removed_ids']} snapshot_id(s) / {result['removed_rows']} row(s)"
    )
    return result


def hash_directory_fast(folder_path, is_active):
    hasher = hashlib.md5()
    base_folder = os.path.basename(folder_path)
    hasher.update(base_folder.encode("utf-8", errors="ignore"))
    hasher.update(str(is_active).encode("utf-8"))

    valid_ext = {".csv", ".xlsx", ".xls"}
    file_info = []

    # For logging
    log_dir_content_df = pd.DataFrame(columns=["timestamp", "root", "dirs", "files"])

    for root, dirs, files in os.walk(folder_path):
        # Logging directory content
        log_dir_timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
        log_dir_content_df = pd.concat([log_dir_content_df, pd.DataFrame([{"timestamp": log_dir_timestamp, "root": root, "dirs": dirs, "files": files}])], ignore_index=True)

        for filename in files:
            ext = os.path.splitext(filename)[1].lower()
            if ext not in valid_ext:
                continue

            full_path = os.path.join(root, filename)
            relative_path = os.path.relpath(full_path, folder_path)

            try:
                size = os.path.getsize(full_path)
                
                #mtime = os.path.getmtime(full_path)
                #dt = datetime.fromtimestamp(mtime)
                #mtime_hour = dt.replace(minute=0, second=0, microsecond=0).timestamp()
                #entry = f"{relative_path}:{size}:{int(mtime_hour)}"

                entry = f"{relative_path}:{size}"
                file_info.append(entry)
            except OSError:
                continue  # skip inaccessible files

    for entry in sorted(file_info):  # ensure consistent order
        hasher.update(entry.encode("utf-8", errors="ignore"))
    
    # Log directory content
    #log_directory_contents(log_dir_content_df)

    return hasher.hexdigest()






################## NOT USED

"""
def hash_directory_metadata(folder_path, project_is_active):
    try:
        hasher = hashlib.md5()

        # List all files
        files = [
            f for f in os.listdir(folder_path)
            if os.path.isfile(os.path.join(folder_path, f))
        ]

        # Sort to ensure consistent hash
        files.sort()

        for fname in files:
            full_path = os.path.join(folder_path, fname)
            try:
                stat = os.stat(full_path)
                size = stat.st_size
                mtime = int(stat.st_mtime)

                # Use filename, size, mtime
                fingerprint = f"{fname}|{size}|{mtime}\n"
                hasher.update(fingerprint.encode("utf-8"))
            except Exception as e:
                # Log error but continue
                logger.warning(f"Error reading file {fname} for directory hash: {e}")
                continue

        hasher.update(f"ACTIVE={project_is_active}\n".encode("utf-8"))
        return hasher.hexdigest()

    except Exception as e:
        logger.error(f"Failed to hash directory metadata for {folder_path}: {e}")
        return "error_hash"
"""


"""
def hash_dir(folder_path, file_info_list=None):
    hasher = hashlib.md5()

    folder_name = os.path.basename(folder_path)
    parent_name = os.path.basename(os.path.dirname(folder_path))

    hasher.update(folder_name.encode("utf-8", errors="ignore"))
    hasher.update(parent_name.encode("utf-8", errors="ignore"))

    if file_info_list:
        hasher.update(str(len(file_info_list)).encode("utf-8"))

        for info in sorted(file_info_list, key=lambda x: x["filename"]):
            hasher.update(info["filename"].encode("utf-8", errors="ignore"))
            hasher.update(info["hash"].encode("utf-8", errors="ignore"))

    return hasher.hexdigest()
"""



# Reporting
"""
def generate_rawdata_report(current_snapshot_df, project_df, savepath):
    
    summary_df = current_snapshot_df[
        ['project_id', 'project_name', 'data_week', 'file_number', 'valid_files_number']
    ].copy()

    summary_df['has_valid_data'] = summary_df['valid_files_number'] > 0

    summary_grouped = summary_df.groupby('project_id', as_index=False).agg(
        project_name=('project_name', 'first'),
        week_count=('data_week', 'count'),
        total_files=('file_number', 'sum'),
        total_valid_files=('valid_files_number', 'sum'),
        weeks_with_data=('has_valid_data', 'sum') 
    )

    top_valid_week_df = summary_df[summary_df['has_valid_data']].copy()
    top_valid_week_df = (
        top_valid_week_df.sort_values(['project_id', 'data_week'], ascending=[True, False])
        .drop_duplicates('project_id')
        [['project_id', 'data_week']]
        .rename(columns={'data_week': 'last_valid_data_week'})
    )

    summary_merged = summary_grouped.merge(
        project_df[['project_id', 'project_status', 'notes', 'data_type', 'project_start_date']],
        on='project_id',
        how='left'
    ).merge(
        top_valid_week_df,
        on='project_id',
        how='left'
    )

    
    summary_merged['data_coverage'] = summary_merged.apply(
        lambda row: row['weeks_with_data'] / row['week_count'] if row['week_count'] != 0 else 0,
        axis=1
    )

    summary_merged = summary_merged[[
        'project_id', 
        'project_name', 
        'project_start_date', 
        'last_valid_data_week', 
        'week_count', 
        'weeks_with_data', 
        'data_coverage', 
        'project_status', 
        'data_type', 
        'notes',
        'total_files',
        'total_valid_files'
    ]]

    current_date = pd.Timestamp.today()
    current_weekending = get_friday_of_week(current_date)
    summary_merged["current_week"] = current_weekending

    summary_merged.to_csv(savepath, index=False)
"""


"""
def extract_zip_file(folder_path):
    logging.debug(f"Extracting zip file: {folder_path}")
    for filename in os.listdir(folder_path):
        if not filename.lower().endswith(".zip"):
            continue

        zip_path = os.path.join(folder_path, filename)

        try:
            with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                zip_ref.extractall(path=folder_path)

            os.remove(zip_path)
            print(f"Extracted and removed: {filename}")

        except Exception as e:
            print(f"Failed to extract {filename}: {e}")
"""
