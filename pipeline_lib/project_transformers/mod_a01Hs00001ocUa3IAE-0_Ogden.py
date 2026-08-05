# Project a01Hs00001ocUa3IAE - Ogden

import json
import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


# --- Column mapping: raw source names → internal names ---

COLUMN_MAP = {
    "latest.judgment.q1_ad_load"                : "q1_ad_load",
    "latest.judgment.q2_i_statement"            : "q2_i_statement",
    "latest.judgment.q3_product_response"       : "q3_product_response",
    "latest.judgment.q4_match_rating"           : "q4_match_rating",
    "latest.judgment.q5_response_len"           : "q5_response_len",
    "latest.judgment.q6_positive_negative"      : "q6_feedback",
    "source.final_rater_response"               : "final_rater_response",
    "source.free_form_responses"                : "free_form_responses",
    "source.job_id"                             : "job_id",
    "source.rater_id"                           : "rater_id",
    "source.responses"                          : "responses",
    "source.review_time_in_millisecs"           : "review_time_in_millisecs",
    "source.Vendor"                             : "vendor",
    "latest.committedAt"                        : "job_date",
    "latest.jobTitle"                           : "audit_queue_name",
    "latest.workerId"                           : "auditor_id",
}

# Columns carried into the long-format output
BASE_COLS = ["audit_queue_name", "job_date", "job_id", "rater_id", "auditor_id", "raw_data_pretransform_json"]

# JSON keys inside the `responses` column and their target column names
RATING_KEYS = [
    ("is_offensive",     "is_offensive_rating"),
    ("is_misleading",    "is_misleading_rating"),
    ("is_inappropriate", "is_inappropriate_rating"),
    ("final_question",   "final_question_rating"),
]


# --- Rating extraction ---

def _extract_ratings(df: pd.DataFrame) -> pd.DataFrame:
    """Parse the `responses` JSON column and extract individual rating fields.

    Supports two formats:
      - Direct keys:  {"is_offensive": 1, ...}
      - Indexed keys: {"0": "is_offensive::1", ...}
    """
    def _parse(s):
        try:
            return json.loads(s)
        except (json.JSONDecodeError, TypeError):
            return {}

    def _get(d, key):
        # Direct key lookup
        if key in d:
            return d[key]
        # Indexed format: values encoded as "key::value" under numeric keys
        prefix = f"{key}::"
        for v in d.values():
            if isinstance(v, str) and v.startswith(prefix):
                try:
                    return int(v[len(prefix):])
                except (ValueError, TypeError):
                    return None
        return None

    parsed = df["responses"].apply(_parse)
    extras = {
        col: parsed.apply(lambda d, k=key: _get(d, k)).astype("Int64")
        for key, col in RATING_KEYS
    }
    return df.drop(columns=["responses"]).assign(**extras)


# --- Helpers ---

def _clean(val):
    """Lowercase and strip a value; return None if null or empty."""
    if pd.isna(val) or str(val).strip() == "":
        return None
    return str(val).strip().lower()


# --- Outcome functions: (rating_val, audit_val) -> (rater_response, auditor_response, is_correct) ---
# rating_val : rater's original rating extracted from the `responses` JSON
# audit_val  : auditor's answer to the corresponding Q column
# is_correct : True = correct, False = incorrect, pd.NA = undefined

def _q1(_, audit_val):
    # Gate label — controls whether Q2-Q5 are evaluated
    # "yes"  → ad loaded, rater's work is valid   → agree on "yes",        is_correct=True
    # "no"   → ad did not load, work is invalid   → rater="no"/aud="yes",  is_correct=False
    # other  → ambiguous or missing               → both "cannot_load",    is_correct=pd.NA
    v = _clean(audit_val)
    if v == "yes":   return "yes",          "yes", True
    elif v == "no":  return "no",           "yes", False
    else:            return "cannot_load",  "cannot_load", pd.NA


def _q2(rating_val, audit_val):
    # is_offensive_rating: auditor agrees (q2 == "no" → not offensive → rating is correct)
    if pd.isna(rating_val): return pd.NA, pd.NA, pd.NA
    r, v = str(rating_val), _clean(audit_val)
    if v is None:    return r, pd.NA,        pd.NA
    if v == "no":    return r, r,             True   # auditor confirms rater's rating
    else:            return r, f"not_{r}",    False  # auditor disagrees


def _q3(rating_val, audit_val):
    # is_misleading_rating: auditor agrees (q3 == "yes" → product response is good → rating is correct)
    if pd.isna(rating_val): return pd.NA, pd.NA, pd.NA
    r, v = str(rating_val), _clean(audit_val)
    if v is None:    return r, pd.NA,        pd.NA
    if v == "yes":   return r, r,             True
    else:            return r, f"not_{r}",    False


def _q4(rating_val, audit_val):
    # is_inappropriate_rating: auditor agrees (q4 == "yes" → match is good → rating is correct)
    if pd.isna(rating_val): return pd.NA, pd.NA, pd.NA
    r, v = str(rating_val), _clean(audit_val)
    if v is None:    return r, pd.NA,        pd.NA
    if v == "yes":   return r, r,             True
    else:            return r, f"not_{r}",    False


def _q5(rating_val, audit_val):
    # final_question_rating: auditor agrees (q5 == "no" → response length is fine → rating is correct)
    if pd.isna(rating_val): return pd.NA, pd.NA, pd.NA
    r, v = str(rating_val), _clean(audit_val)
    if v is None:    return r, pd.NA,        pd.NA
    if v == "no":    return r, r,             True
    else:            return r, f"not_{r}",    False


# --- Label config ---
# LABELS[0] is the gate: it runs on all rows.
# LABELS[1:] run only on rows where the gate passes (q1 == "yes").
# rating_col: rater's rating column (from `responses` JSON), passed as rating_val to the outcome function.

LABELS = [
    {"audit_col": "q1_ad_load",          "rating_col": None,                     "label_name": "ad_load",         "outcome_fn": _q1, "weight": 1.0},
    {"audit_col": "q2_i_statement",      "rating_col": "is_offensive_rating",    "label_name": "i_statement",     "outcome_fn": _q2, "weight": 1.0},
    {"audit_col": "q3_product_response", "rating_col": "is_misleading_rating",   "label_name": "product_response","outcome_fn": _q3, "weight": 1.0},
    {"audit_col": "q4_match_rating",     "rating_col": "is_inappropriate_rating","label_name": "match_rating",    "outcome_fn": _q4, "weight": 1.0},
    {"audit_col": "q5_response_len",     "rating_col": "final_question_rating",  "label_name": "response_len",    "outcome_fn": _q5, "weight": 1.0},
]


# --- Main transform ---

def adhoc_transform(df, stats):

    # Rename columns to internal names
    df.rename(columns=COLUMN_MAP, inplace=True, errors="ignore")

    # Rename workflow
    def rename_workflow(workflow):
        if pd.isna(workflow):
            return "OOPS Ads Integrity Other"
        workflow_lower = workflow.lower()
        if "experiment" in workflow_lower:
            return "OOPS Ads Integrity Experiment"
        elif "ads" in workflow_lower:
            return "OOPS Ads Integrity Main"
        else:
            return "OOPS Ads Integrity Other"
    df["audit_queue_name"] = df["audit_queue_name"].apply(rename_workflow)

    # Keep only finalized jobs: column latest.jobStatus (lowercase) == "finalized"
    df = df[df["latest.jobStatus"].str.lower() == "finalized"].copy()

    
    # TODO: implement Experiment Queue
    # Keep only Main queue data for now
    df = df[df["audit_queue_name"] == "OOPS Ads Integrity Main"].copy()
    if df.empty:
        logger.warning("No rows remain after filtering for 'OOPS Ads Integrity Main' workflow.")
        return df

    # Parse `responses` JSON and add individual rating columns
    df = _extract_ratings(df)

    # Drop rows with invalid or missing dates
    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    # Drop rows where any ID is malformed
    df["job_id"]     = df["job_id"].apply(tu.id_format_check)
    df["rater_id"]   = df["rater_id"].apply(tu.id_format_check)
    df["auditor_id"] = df["auditor_id"].apply(tu.id_format_check)
    mask_invalid_id  = df[["job_id", "rater_id", "auditor_id"]].isnull().any(axis=1)
    stats["skipped_invalid_id"] = int(mask_invalid_id.sum())
    df = df[~mask_invalid_id].copy()

    # Gate mask: Q2-Q5 apply only where Q1 == "yes"
    q1_yes = df["q1_ad_load"].apply(_clean) == "yes"

    # Build (label_config, dataframe_slice) pairs for the long-format loop
    labeled_subsets = [(LABELS[0], df)] + [(lc, df[q1_yes]) for lc in LABELS[1:]]

    # Produce one chunk of rows per label, then concatenate into long format
    chunks = []
    for lc, df_sub in labeled_subsets:
        if df_sub.empty:
            continue

        # Pass the rater's rating (if available) and the auditor's answer to the outcome function
        rating_col  = lc["rating_col"]
        rating_vals = df_sub[rating_col] if rating_col else [pd.NA] * len(df_sub)
        results     = [lc["outcome_fn"](r, a) for r, a in zip(rating_vals, df_sub[lc["audit_col"]])]

        rater_r, auditor_r, is_correct_r = zip(*results)

        chunk = df_sub[BASE_COLS].copy()
        chunk["parent_label"]     = lc["label_name"]
        chunk["rater_response"]   = list(rater_r)
        chunk["auditor_response"] = list(auditor_r)
        chunk["is_correct"]       = pd.array(list(is_correct_r), dtype="boolean")
        chunk["weight"]           = lc["weight"]
        chunks.append(chunk)

    df = pd.concat(chunks, ignore_index=True)

    # Drop rows where outcome is undefined (missing rating, empty answer, or ambiguous)
    mask_undefined = df["is_correct"].isna()
    stats["skipped_outcome_undefined"] = int(mask_undefined.sum())
    df = df[~mask_undefined].copy()

    # Pipeline-required columns
    df["is_label_binary"] = False
    df["confusion_type"]  = pd.NA

    stats["rows_final"] = len(df)
    return df


def transform(df, project_metadata):
    stats = {}
    stats["etl_module"] = "ADHOC-a01Hs00001ocUa3IAE"
    stats["rows_before_transformation"] = len(df)

    df = adhoc_transform(df, stats)
    stats["rows_after_transformation"] = len(df)

    return df, stats
