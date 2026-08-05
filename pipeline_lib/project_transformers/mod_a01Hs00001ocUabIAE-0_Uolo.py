# Project a01Hs00001ocUabIAE — UCI

import numpy as np
import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


COLUMN_MAP = {
    "source.decision":                   "source_decision",
    "source.job_id":                     "job_id",
    "source.actor_id":                   "rater_id",
    "latest.workerId":                   "auditor_id",
    "source.date":                       "job_date",
    "latest.jobTitle":                   "audit_queue_name",
    "latest.judgment.qa_central_claim":  "qa_central_claim",
    "latest.judgment.qa_claim_rating":   "qa_claim_rating",
    "latest.judgment.qa_evidence_found": "qa_evidence_found",
}

BASE_COLS    = ["audit_queue_name", "job_date", "job_id", "rater_id", "auditor_id", "raw_data_pretransform_json"]
LABEL_NAME   = "misinfo_detection"
POSITIVE_VAL = "misinfo"
VALID_VALUES = {"misinfo", "not_misinfo"}


# `source.decision` carries the rater's verdict. Its vocabulary has changed once already:
# from WE 2026-06-26 the vendor ships values pre-normalised to misinfo/not_misinfo/unclear.
# The older vocabulary spells tokens with spaces and slashes ('no claim',
# 'false/partly false', 'no evidence') where this map used underscores, so those values
# never matched and collapsed into the "unclear" default - which meant no row could ever be
# classified as misinfo, and every TP/FP was structurally impossible. Keys are matched
# through _norm_decision() so spacing and case can't break the lookup again, and both
# vocabularies are kept side by side so historical weeks keep transforming.
_RATER_DECISION_MAP = {
    # --- vendor vocabulary up to WE 2026-06-19 ---
    "true":                            "not_misinfo",
    "no_claim":                        "not_misinfo",
    "satire/opinion":                  "not_misinfo",
    "false":                           "misinfo",
    "partly_false":                    "misinfo",
    "false/partly_false":              "misinfo",
    "unverified":                      "unclear",
    "no_evidence":                     "unclear",
    "cannot_determine_wrong_language": "unclear",
    "cannot_determine_not_accessible": "unclear",
    # --- vendor vocabulary from WE 2026-06-26 (already normalised upstream) ---
    "not_misinfo":                     "not_misinfo",
    "misinfo":                         "misinfo",
    "unclear":                         "unclear",
}

# Claim values _derive_auditor_response() knows how to interpret. Anything outside this set
# falls through to "unclear"; counted so a taxonomy change on the auditor side can't hide
# the same way the rater-side one did.
_KNOWN_AUDITOR_CLAIMS = {
    "cannot_determine_accessible",
    "cannot_determine_language",
    "no",
    "yes_satire_opinion",
    "yes_verifiable",
}


def _norm_decision(val):
    """Normalise a raw decision token so spacing/case variants hit the same map key."""
    return str(val).strip().lower().replace(" ", "_")


def _derive_rater_response(val):
    """Map source.decision raw values to misinfo / not_misinfo / unclear.

    Returns None for tokens absent from the map, so an unknown value is counted as a
    mapping gap instead of being absorbed into the legitimate "unclear" bucket. Either way
    the row is discarded downstream, so this changes reporting only, not the output."""
    if pd.isna(val) or str(val).strip() == "":
        return "unclear"
    return _RATER_DECISION_MAP.get(_norm_decision(val))


def _derive_auditor_response(row):
    """Derive the auditor label from qa_central_claim + qa_claim_rating + qa_evidence_found."""
    def _clean(v):
        if pd.isna(v) or str(v).strip() == "":
            return None
        return str(v).strip().lower()

    claim = _clean(row.get("qa_central_claim"))

    if claim in ("cannot_determine_accessible", "cannot_determine_language"):
        return "unclear"
    if claim == "no":
        return "not_misinfo"
    if claim == "yes_satire_opinion":
        return "not_misinfo"
    if claim == "yes_verifiable":
        rating = _clean(row.get("qa_claim_rating"))
        if rating in ("partly_false", "false"):
            return "misinfo"
        if rating == "true":
            return "not_misinfo"
        if rating == "unverified":
            return "unclear"
        # blank rating: check evidence_found
        return "unclear"
    return "unclear"


def adhoc_transform(df, stats):
    df.rename(columns=COLUMN_MAP, inplace=True, errors="ignore")

    if "audit_queue_name" not in df.columns:
        df["audit_queue_name"] = "default_workflow"
    
    # Rows carrying no rater verdict at all. Counted, not just filtered, so the ingest
    # report's row funnel balances instead of showing them as unaccounted-for losses.
    empty_decision = df["source_decision"].isna() | (df["source_decision"].astype(str).str.strip() == "")
    stats["skipped_empty_decision"] = int(empty_decision.sum())
    df = df[~empty_decision].copy()

    df["rater_response"] = df["source_decision"].apply(_derive_rater_response)

    # Tokens the map doesn't recognise. This is how a vendor taxonomy change announces
    # itself - without this counter every row collapses into "unclear", gets discarded as an
    # invalid decision, and the run looks like a generic empty-output failure.
    unmapped_rater = df["rater_response"].isna()
    stats["unmapped_rater_decision"] = int(unmapped_rater.sum())
    if unmapped_rater.any():
        offenders = sorted(df.loc[unmapped_rater, "source_decision"].astype(str).str.strip().unique())
        stats["unmapped_rater_decision_values"] = offenders[:20]
        logger.warning(
            f"Unrecognised source.decision values on {int(unmapped_rater.sum())} rows: {offenders[:20]}"
        )

    df["auditor_response"] = df.apply(_derive_auditor_response, axis=1)

    # Same exposure on the auditor side: an unrecognised claim also collapses to "unclear".
    # Observation only - the derivation itself is untouched.
    if "qa_central_claim" in df.columns:
        claims = df["qa_central_claim"].astype(str).str.strip().str.lower()
        unknown_claim = ~claims.isin(_KNOWN_AUDITOR_CLAIMS | {"", "nan", "none"})
        stats["unmapped_auditor_claim"] = int(unknown_claim.sum())
        if unknown_claim.any():
            logger.warning(
                f"Unrecognised qa_central_claim values on {int(unknown_claim.sum())} rows: "
                f"{sorted(claims[unknown_claim].unique())[:20]}"
            )

    missing = [c for c in BASE_COLS + ["rater_response", "auditor_response"] if c not in df.columns]
    if missing:
        stats["transform_error"] = f"missing_columns: {missing}"
        return pd.DataFrame()

    # Dates
    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    # Remove " from job_id to avoid issues with ID format check
    df["job_id"] = df["job_id"].str.replace('"', '', regex=False)
    df["job_id"] = df["job_id"].apply(tu.id_format_check)
    
    # Remove " from rater_id to avoid issues with ID format check
    df["rater_id"]   = df["rater_id"].str.replace('"', '', regex=False)
    df["rater_id"]   = df["rater_id"].apply(tu.id_format_check)
    
    #Skip format check on worker_id
    # df["auditor_id"] = df["auditor_id"].apply(tu.id_format_check)
    
    mask_invalid_id  = df[["job_id", "rater_id"]].isnull().any(axis=1)
    stats["skipped_invalid_id"] = int(mask_invalid_id.sum())
    df = df[~mask_invalid_id].copy()

    valid_mask = df["rater_response"].isin(VALID_VALUES) & df["auditor_response"].isin(VALID_VALUES)
    stats["discarded_invalid_decision"] = int((~valid_mask).sum())
    df = df[valid_mask].copy()

    # Outcome
    df["parent_label"]    = LABEL_NAME
    df["is_correct"]      = (df["rater_response"] == df["auditor_response"]).astype("boolean")
    df["is_label_binary"] = True
    df["weight"]          = 1.0

    # Confusion matrix (vectorised)
    r_pos = df["rater_response"]   == POSITIVE_VAL
    a_pos = df["auditor_response"] == POSITIVE_VAL
    df["confusion_type"] = np.select(
        [r_pos & a_pos, r_pos & ~a_pos, ~r_pos & a_pos],
        ["TP",          "FP",           "FN"],
        default="TN"
    )

    keep = BASE_COLS + ["parent_label", "rater_response", "auditor_response",
                        "is_correct", "is_label_binary", "confusion_type", "weight"]
    df = df[[c for c in keep if c in df.columns]].copy()

    stats["rows_final"] = len(df)

    #print first 10 rows
    logger.info(f"First 10 rows of transformed data:\n{df.head(10)}")
    return df


def transform(df, project_metadata):
    stats = {"etl_module": "ADHOC-a01Hs00001ocUabIAE"}
    stats["rows_before_transformation"] = len(df)
    df = adhoc_transform(df, stats)
    stats["rows_after_transformation"] = len(df)
    return df, stats
