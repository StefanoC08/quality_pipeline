# Project a01Hs00001ocUa3IAE-0 - Ogden (Main)
#
# Raw export shape (2026-08): flat "queue export" CSV — jobStatus/jobTitle plus
# contributor_data_*/auditor_data_* columns. This replaced an older nested
# "responses" JSON + "latest.judgment.qN" export the previous version of this
# module was written against; that scoring logic no longer applies and has been
# removed.

import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


# --- Column mapping: raw source names → internal names ---

COLUMN_MAP = {
    "jobTitle"                     : "audit_queue_name",
    "contributor_data_job_id"      : "job_id",
    "contributor_data_actor_id"    : "rater_id",
    "contributor_data_rating_date" : "job_date",
    "contributor_data_queue_id"    : "rating_queue_id",
    "contributor_data_queue_name"  : "rating_queue_name",
}

# The raw export has no auditor-identity column at all (only the auditor's
# judgment answers, in auditor_data_*) — placeholder pending a real source.
PLACEHOLDER_AUDITOR_ID = "999999999999"

BASE_COLS = ["audit_queue_name", "job_date", "job_id", "rater_id", "auditor_id",
             "rating_queue_id", "rating_queue_name"]


# --- Helpers ---

def _strip_id_prefix(val):
    """contributor_data_job_id/actor_id are exported as '#<digits>' — id_format_check
    only accepts bare digit strings, so the '#' must go before validation."""
    if pd.isna(val):
        return val
    return str(val).lstrip("#")


def _clean(val):
    """Lowercase and strip a value; return None if null or empty."""
    if pd.isna(val) or str(val).strip() == "":
        return None
    return str(val).strip().lower()


def _to_int(val):
    """Coerce a possibly-float/str numeric value to int; None if not numeric/blank."""
    if pd.isna(val):
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


# --- Outcome functions: (contributor_val, auditor_val) -> (rater_response, auditor_response, is_correct) ---
# Returned response strings are None (-> row dropped, "not evaluated") when either
# side's raw value falls outside its documented domain (including blank/NaN).

_REVIEWABLE_CONTRIBUTOR_MAP = {1: "yes", 2: "no", 3: "no"}
_REVIEWABLE_AUDITOR_MAP     = {"yes": "yes", "language_issue": "no", "rendering_issue": "no"}

def _outcome_reviewable(contributor_val, auditor_val):
    r = _REVIEWABLE_CONTRIBUTOR_MAP.get(_to_int(contributor_val))
    a = _REVIEWABLE_AUDITOR_MAP.get(_clean(auditor_val))
    if r is None or a is None:
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


_INTENSITY_MAP = {1: "not_at_all", 2: "somewhat", 3: "very"}

def _outcome_intensity(contributor_val, auditor_val):
    r = _INTENSITY_MAP.get(_to_int(contributor_val))
    a = _clean(auditor_val)
    if r is None or a is None or a not in _INTENSITY_MAP.values():
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


# 3 ("neither objectionable nor benign") is deliberately absent -> not evaluated.
_VERDICT_MAP = {1: "objectionable", 2: "objectionable", 4: "benign", 5: "benign"}

def _outcome_verdict(contributor_val, auditor_val):
    r = _VERDICT_MAP.get(_to_int(contributor_val))
    a = _VERDICT_MAP.get(_to_int(auditor_val))
    if r is None or a is None:
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


# --- Label config ---
# binary_positive: the "positive" response value used for TP/FP/FN/TN confusion_type
# on binary labels; None for the 3-way intensity labels (not_at_all/somewhat/very).

LABELS = [
    {"contributor_col": "contributor_data_is_reviewable",     "auditor_col": "auditor_data_reviewability_audit",     "label_name": "is_reviewable",    "outcome_fn": _outcome_reviewable, "weight": 0.0, "binary_positive": "yes"},
    {"contributor_col": "contributor_data_is_inappropriate",  "auditor_col": "auditor_data_inappropriate",           "label_name": "is_inappropriate", "outcome_fn": _outcome_intensity,  "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_is_misleading",     "auditor_col": "auditor_data_misleading_scam",         "label_name": "is_misleading",    "outcome_fn": _outcome_intensity,  "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_is_offensive",      "auditor_col": "auditor_data_offensive_upsetting",     "label_name": "is_offensive",     "outcome_fn": _outcome_intensity,  "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_final_question",    "auditor_col": "auditor_data_overall_recommendation",  "label_name": "final_question",   "outcome_fn": _outcome_verdict,    "weight": 1.0, "binary_positive": "objectionable"},
]


# --- Main transform ---

def adhoc_transform(df, stats):

    # Rename columns to internal names
    df.rename(columns=COLUMN_MAP, inplace=True, errors="ignore")

    # Keep only submitted (fully audited) jobs
    stats["skipped_not_submitted"] = int((df["jobStatus"].str.upper() != "SUBMITTED").sum())
    df = df[df["jobStatus"].str.upper() == "SUBMITTED"].copy()
    if df.empty:
        logger.warning("No rows remain after filtering for jobStatus == 'SUBMITTED'.")
        return df

    df["auditor_id"] = PLACEHOLDER_AUDITOR_ID

    # Drop rows with invalid or missing dates
    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    # Drop rows where any ID is malformed
    df["job_id"]     = df["job_id"].apply(_strip_id_prefix).apply(tu.id_format_check)
    df["rater_id"]   = df["rater_id"].apply(_strip_id_prefix).apply(tu.id_format_check)
    df["auditor_id"] = df["auditor_id"].apply(tu.id_format_check)
    mask_invalid_id  = df[["job_id", "rater_id", "auditor_id"]].isnull().any(axis=1)
    stats["skipped_invalid_id"] = int(mask_invalid_id.sum())
    df = df[~mask_invalid_id].copy()
    if df.empty:
        stats["rows_final"] = 0
        return df

    # Produce one chunk of rows per label, then concatenate into long format
    chunks = []
    for lc in LABELS:
        c_col, a_col = lc["contributor_col"], lc["auditor_col"]
        results = [lc["outcome_fn"](c, a) for c, a in zip(df[c_col], df[a_col])]
        rater_r, auditor_r, is_correct_r = zip(*results)

        chunk = df[BASE_COLS].copy()
        chunk["parent_label"]     = lc["label_name"]
        chunk["rater_response"]   = list(rater_r)
        chunk["auditor_response"] = list(auditor_r)
        chunk["is_correct"]       = pd.array(list(is_correct_r), dtype="boolean")
        chunk["weight"]           = lc["weight"]
        chunk["is_label_binary"]  = lc["binary_positive"] is not None
        chunks.append(chunk)

    df = pd.concat(chunks, ignore_index=True)

    # Drop rows where outcome is undefined (missing/out-of-domain value on either side)
    mask_undefined = df["is_correct"].isna()
    stats["skipped_outcome_undefined"] = int(mask_undefined.sum())
    df = df[~mask_undefined].copy()

    # confusion_type: TP/FP/FN/TN, binary labels only
    positive_map  = {lc["label_name"]: lc["binary_positive"] for lc in LABELS if lc["binary_positive"] is not None}
    expected_pos  = df["parent_label"].map(positive_map)
    is_binary     = df["parent_label"].isin(positive_map.keys())
    rater_pos     = is_binary & (df["rater_response"] == expected_pos)
    auditor_pos   = is_binary & (df["auditor_response"] == expected_pos)

    df["confusion_type"] = pd.NA
    df.loc[is_binary & rater_pos & auditor_pos,   "confusion_type"] = "TP"
    df.loc[is_binary & rater_pos & ~auditor_pos,  "confusion_type"] = "FP"
    df.loc[is_binary & ~rater_pos & auditor_pos,  "confusion_type"] = "FN"
    df.loc[is_binary & ~rater_pos & ~auditor_pos, "confusion_type"] = "TN"

    stats["rows_final"] = len(df)
    return df


def transform(df, project_metadata):
    stats = {}
    stats["etl_module"] = "ADHOC-a01Hs00001ocUa3IAE-0"
    stats["rows_before_transformation"] = len(df)

    df = adhoc_transform(df, stats)
    stats["rows_after_transformation"] = len(df)

    return df, stats
