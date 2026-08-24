# Project a01Hs00001ocUabIAE — UCI

import numpy as np
import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


COLUMN_MAP = {
    "source.job_id":         "job_id",
    "source.actor_id":       "rater_id",
    "latest.workerId":       "auditor_id",
    "source.date":           "job_date",
    "latest.jobTitle":       "audit_queue_name",
    "source.decision":       "rater_decision",
    "source.final_decision": "auditor_decision",
}

BASE_COLS    = ["audit_queue_name", "job_date", "job_id", "rater_id", "auditor_id"]
LABEL_NAME   = "misinfo"
POSITIVE_VAL = "misinfo"
VALID_VALUES = {"misinfo", "not_misinfo"}

# The client's precomputed "Consensus" column (TP/FP/FN/TN) is being retired by the vendor and
# can no longer be relied on as the source of truth. confusion_type is rebuilt here from the two
# underlying verdicts instead: source.decision (the rater's own decision) vs source.final_decision
# (the auditor's decision on the same job) — verified against real data (WE 2026.07.31/08.07/08.14)
# to reproduce the old Consensus column exactly, row for row, including "Unclear" whenever either
# side is "unclear". Both columns ship normalised to misinfo/not_misinfo/unclear only from WE
# 2026.06.26 on; a value outside that vocabulary is discarded and counted, not silently coerced, so
# a future vendor vocabulary change is visible instead of collapsing rows.

# Weeks WE 2026.05.01 - WE 2026.06.19 (the only pre-July weeks with real data) shipped a different,
# pre-rename raw vocabulary in the same two columns — verified against those weeks' actual files.
# Map it onto the same misinfo/not_misinfo/unclear buckets so old and new weeks process identically.
LEGACY_DECISION_MAP = {
    "false/partly false": "misinfo",
    "no claim":           "not_misinfo",
    "satire/opinion":     "not_misinfo",
    "true":               "not_misinfo",
    "no evidence":        "unclear",
    "unverified":         "unclear",
}


def _normalise_legacy_decision(value):
    if value.startswith("cannot_determine"):
        return "unclear"
    return LEGACY_DECISION_MAP.get(value, value)


def adhoc_transform(df, stats):
    df.rename(columns=COLUMN_MAP, inplace=True, errors="ignore")

    if "audit_queue_name" not in df.columns:
        df["audit_queue_name"] = "default_workflow"

    missing = [c for c in BASE_COLS + ["rater_decision", "auditor_decision"] if c not in df.columns]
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

    # Normalise so spacing/case variants can't miss the known vocabulary.
    df["rater_response"]   = df["rater_decision"].astype(str).str.strip().str.lower()
    df["auditor_response"] = df["auditor_decision"].astype(str).str.strip().str.lower()

    # Fold the pre-July raw vocabulary onto misinfo/not_misinfo/unclear before the known-value check.
    df["rater_response"]   = df["rater_response"].apply(_normalise_legacy_decision)
    df["auditor_response"] = df["auditor_response"].apply(_normalise_legacy_decision)

    known = VALID_VALUES | {"unclear"}
    unmapped = ~df["rater_response"].isin(known) | ~df["auditor_response"].isin(known)
    stats["unmapped_decision_values"] = int(unmapped.sum())
    if unmapped.any():
        offenders = sorted(
            set(df.loc[unmapped, "rater_response"]) | set(df.loc[unmapped, "auditor_response"]) - known
        )
        stats["unmapped_decision_values_sample"] = offenders[:20]
        logger.warning(f"Unrecognised decision values on {int(unmapped.sum())} rows: {offenders[:20]}")

    # "unclear" on either side carries no usable ground truth for the confusion matrix.
    valid_mask = df["rater_response"].isin(VALID_VALUES) & df["auditor_response"].isin(VALID_VALUES)
    stats["discarded_invalid_decision"] = int((~valid_mask).sum())
    df = df[valid_mask].copy()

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
