# Project a01Hs00001ocUabIAE — UCI

import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


COLUMN_MAP = {
    "source.job_id":    "job_id",
    "source.actor_id":  "rater_id",
    "latest.workerId":  "auditor_id",
    "source.date":      "job_date",
    "latest.jobTitle":  "audit_queue_name",
    "Consensus":        "consensus",
}

BASE_COLS  = ["audit_queue_name", "job_date", "job_id", "rater_id", "auditor_id"]
LABEL_NAME = "misinfo"

# `consensus` (raw "Consensus") is the client-computed TP/FP/FN/TN confusion outcome and is
# now the single source of truth for rater_response/auditor_response/is_correct/confusion_type
# — no independent derivation from source.decision / qa_central_claim / qa_claim_rating
# anymore. Values outside this map (e.g. "Unclear", blank) carry no usable ground truth and
# are discarded (see discarded_invalid_consensus below).
CONSENSUS_MAP = {
    "TP": ("misinfo",     "misinfo",     True),
    "FP": ("misinfo",     "not_misinfo", False),
    "FN": ("not_misinfo", "misinfo",     False),
    "TN": ("not_misinfo", "not_misinfo", True),
}
RATER_RESPONSE_BY_CONSENSUS   = {k: v[0] for k, v in CONSENSUS_MAP.items()}
AUDITOR_RESPONSE_BY_CONSENSUS = {k: v[1] for k, v in CONSENSUS_MAP.items()}
IS_CORRECT_BY_CONSENSUS       = {k: v[2] for k, v in CONSENSUS_MAP.items()}


def adhoc_transform(df, stats):
    df.rename(columns=COLUMN_MAP, inplace=True, errors="ignore")

    if "audit_queue_name" not in df.columns:
        df["audit_queue_name"] = "default_workflow"

    if "consensus" not in df.columns:
        stats["consensus_column_missing"] = True
        stats["transform_error"] = "missing_columns: ['consensus']"
        logger.error("Consensus column missing from raw data; cannot derive rater/auditor responses.")
        return pd.DataFrame()

    missing = [c for c in BASE_COLS if c not in df.columns]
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

    # Normalise so spacing/case variants (and stray quoting) can't miss the map keys.
    df["consensus"] = df["consensus"].astype(str).str.strip().str.upper()
    valid_mask = df["consensus"].isin(CONSENSUS_MAP)
    stats["discarded_invalid_consensus"] = int((~valid_mask).sum())
    df = df[valid_mask].copy()

    # Outcome — all four columns come straight from the consensus value, table-driven.
    df["rater_response"]   = df["consensus"].map(RATER_RESPONSE_BY_CONSENSUS)
    df["auditor_response"] = df["consensus"].map(AUDITOR_RESPONSE_BY_CONSENSUS)
    df["is_correct"]       = df["consensus"].map(IS_CORRECT_BY_CONSENSUS).astype("boolean")
    df["confusion_type"]   = df["consensus"]

    df["parent_label"]    = LABEL_NAME
    df["is_label_binary"] = True
    df["weight"]          = 1.0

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
