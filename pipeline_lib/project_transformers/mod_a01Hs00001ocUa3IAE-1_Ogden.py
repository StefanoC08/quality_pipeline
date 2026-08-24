# Project a01Hs00001ocUa3IAE-1 - Ogden (Experimental)
#
# Raw export shape (2026-08): flat "queue export" CSV like the Main segment
# (jobStatus/jobTitle plus contributor_data_*/auditor_data_* columns), but a
# distinct schema: no queue_id/queue_name, contributor fields are
# conflict_v2/incongruent_v2/misleading_v2/offensive_v2/trustworthy_v2/
# is_rejected/job_type instead of Main's is_offensive/is_misleading/
# is_inappropriate, and auditor_data_* carries extra fields.
#
# No mapping spec was provided for this segment (unlike Main) — the pairings
# and value maps below are INFERRED from the actual 2026.08.14 export by
# checking which fields are always populated together, which are mutually
# exclusive, and the correlation direction between each contributor 1-5 score
# and its auditor counterpart. See the notes on each label below for the
# specific evidence/assumption.
#
# 2026-08 client clarification: Q2-Q6 all use the SAME GROUPED comparison as
# final_question (objectionable vs benign) for SCORING, not a 5-way exact match.
# The severity/trust labels below now each produce two rows: the original 5-way
# exact-match label (weight 0, kept for informational/diagnostic granularity)
# and a "_grouped" label (weight 1, this is what counts toward the score).
#
# Key finding: the auditor form branches into two mutually-exclusive variants
# per job (an A/B test, consistent with this being the "Experimental" segment):
#   - variant A (~181/355 rows): auditor_data_ad_trustworthiness,
#     auditor_data_conflicts_personal_beliefs, auditor_data_offensive_or_inappropriate
#   - variant B (~172/355 rows): auditor_data_inappropriate, auditor_data_offensive_upsetting
# auditor_data_misleading_scam / overall_recommendation / reviewability_audit are
# asked in both variants. The contributor side always fills all of conflict_v2/
# misleading_v2/offensive_v2/trustworthy_v2/final_question regardless of variant.
# auditor_data_inappropriate (variant B only) has no contributor counterpart at
# all in this segment and is left unscored/unmapped below.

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
}

# The raw export has no auditor-identity column at all (only the auditor's
# judgment answers, in auditor_data_*) — placeholder pending a real source.
PLACEHOLDER_AUDITOR_ID = "999999999999"

BASE_COLS = ["audit_queue_name", "job_date", "job_id", "rater_id", "auditor_id"]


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

# Same field/pairing as Main (contributor_data_is_reviewable domain observed as
# {1,2} here vs {1,2,3} in Main; 3 kept in the map for safety, unobserved so far).
_REVIEWABLE_CONTRIBUTOR_MAP = {1: "yes", 2: "no", 3: "no"}
_REVIEWABLE_AUDITOR_MAP     = {"yes": "yes", "language_issue": "no", "rendering_issue": "no"}

def _outcome_reviewable(contributor_val, auditor_val):
    r = _REVIEWABLE_CONTRIBUTOR_MAP.get(_to_int(contributor_val))
    a = _REVIEWABLE_AUDITOR_MAP.get(_clean(auditor_val))
    if r is None or a is None:
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


# contributor_data_{conflict,misleading,offensive}_v2 and *_final_question are all
# on the SAME 1-5 polarity confirmed by correlation against their auditor
# counterparts: 1/2 = severe/objectionable, 4/5 = mild/benign (same direction as
# Main's final_question, NOT Main's ascending is_offensive/is_misleading scale).
_SEVERITY_MAP = {1: "a_great_deal", 2: "a_lot", 3: "a_moderate_amount", 4: "not_much", 5: "not_at_all"}

def _outcome_severity(contributor_val, auditor_val):
    r = _SEVERITY_MAP.get(_to_int(contributor_val))
    a = _clean(auditor_val)
    if r is None or a is None or a not in _SEVERITY_MAP.values():
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


# Grouped ("_grouped" label) version of the above: reuses _VERDICT_MAP for the
# numeric contributor side, and a text->bucket map for the auditor's free-text
# answer. "a_moderate_amount" is deliberately absent from the map -> not
# evaluated, same as final_question's neutral value 3.
_SEVERITY_AUDITOR_GROUP_MAP = {
    "a_great_deal": "objectionable",
    "a_lot": "objectionable",
    "not_much": "benign",
    "not_at_all": "benign",
}

def _outcome_severity_grouped(contributor_val, auditor_val):
    r = _VERDICT_MAP.get(_to_int(contributor_val))
    a = _SEVERITY_AUDITOR_GROUP_MAP.get(_clean(auditor_val))
    if r is None or a is None:
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


# contributor_data_trustworthy_v2 <-> auditor_data_ad_trustworthiness (variant A
# only — no auditor trustworthiness field exists for variant B rows, so this
# label is undefined/dropped there). Same 1=worst/5=best direction as above.
_TRUST_MAP = {1: "not_at_all_trustworthy", 2: "not_that_trustworthy", 3: "moderately_trustworthy",
              4: "very_trustworthy", 5: "extremely_trustworthy"}

def _outcome_trust(contributor_val, auditor_val):
    r = _TRUST_MAP.get(_to_int(contributor_val))
    a = _clean(auditor_val)
    if r is None or a is None or a not in _TRUST_MAP.values():
        return pd.NA, pd.NA, pd.NA
    return r, a, (r == a)


# Grouped ("_grouped" label) version of the above, same pattern as severity
# ("moderately_trustworthy" is the excluded neutral value).
_TRUST_AUDITOR_GROUP_MAP = {
    "not_at_all_trustworthy": "objectionable",
    "not_that_trustworthy": "objectionable",
    "very_trustworthy": "benign",
    "extremely_trustworthy": "benign",
}

def _outcome_trust_grouped(contributor_val, auditor_val):
    r = _VERDICT_MAP.get(_to_int(contributor_val))
    a = _TRUST_AUDITOR_GROUP_MAP.get(_clean(auditor_val))
    if r is None or a is None:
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
# on binary labels; None for the 5-way severity/trust labels.
# Each severity/trust question produces two label rows: the plain one (5-way exact
# match, weight 0, informational) and a "_grouped" one (objectionable/benign,
# weight 1 — this is what counts toward the score), per the 2026-08 client
# clarification that Q2-Q6 all use the same grouped comparison as final_question.
# "offensive_v2_auditor_answer" is a precomputed column (see adhoc_transform) that
# coalesces the two variant-specific auditor fields for the same underlying question.

LABELS = [
    {"contributor_col": "contributor_data_is_reviewable",  "auditor_col": "auditor_data_reviewability_audit", "label_name": "is_reviewable",  "outcome_fn": _outcome_reviewable, "weight": 1.0, "binary_positive": "yes"},

    {"contributor_col": "contributor_data_misleading_v2",  "auditor_col": "auditor_data_misleading_scam",      "label_name": "misleading_v2",         "outcome_fn": _outcome_severity,         "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_misleading_v2",  "auditor_col": "auditor_data_misleading_scam",      "label_name": "misleading_v2_grouped", "outcome_fn": _outcome_severity_grouped, "weight": 1.0, "binary_positive": "objectionable"},

    {"contributor_col": "contributor_data_offensive_v2",   "auditor_col": "offensive_v2_auditor_answer",       "label_name": "offensive_v2",         "outcome_fn": _outcome_severity,         "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_offensive_v2",   "auditor_col": "offensive_v2_auditor_answer",       "label_name": "offensive_v2_grouped", "outcome_fn": _outcome_severity_grouped, "weight": 1.0, "binary_positive": "objectionable"},

    {"contributor_col": "contributor_data_conflict_v2",    "auditor_col": "auditor_data_conflicts_personal_beliefs", "label_name": "conflict_v2",         "outcome_fn": _outcome_severity,         "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_conflict_v2",    "auditor_col": "auditor_data_conflicts_personal_beliefs", "label_name": "conflict_v2_grouped", "outcome_fn": _outcome_severity_grouped, "weight": 1.0, "binary_positive": "objectionable"},

    {"contributor_col": "contributor_data_trustworthy_v2", "auditor_col": "auditor_data_ad_trustworthiness",   "label_name": "trustworthy_v2",         "outcome_fn": _outcome_trust,         "weight": 0.0, "binary_positive": None},
    {"contributor_col": "contributor_data_trustworthy_v2", "auditor_col": "auditor_data_ad_trustworthiness",   "label_name": "trustworthy_v2_grouped", "outcome_fn": _outcome_trust_grouped, "weight": 1.0, "binary_positive": "objectionable"},

    {"contributor_col": "contributor_data_final_question", "auditor_col": "auditor_data_overall_recommendation", "label_name": "final_question", "outcome_fn": _outcome_verdict,  "weight": 1.0, "binary_positive": "objectionable"},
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

    # Variant A/B auditor form: "offensive" is asked as offensive_upsetting in one
    # variant and folded into offensive_or_inappropriate in the other — the two are
    # mutually exclusive per row, so coalesce into a single column to compare
    # against contributor_data_offensive_v2.
    df["offensive_v2_auditor_answer"] = (
        df["auditor_data_offensive_upsetting"].combine_first(df["auditor_data_offensive_or_inappropriate"])
    )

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
    stats["etl_module"] = "ADHOC-a01Hs00001ocUa3IAE-1"
    stats["rows_before_transformation"] = len(df)

    df = adhoc_transform(df, stats)
    stats["rows_after_transformation"] = len(df)

    return df, stats
