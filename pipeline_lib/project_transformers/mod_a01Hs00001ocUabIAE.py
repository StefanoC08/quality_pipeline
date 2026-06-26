# Project a01Hs00001ocUabIAE — UCI

import numpy as np
import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


COLUMN_MAP = {
    "source.decision":    "rater_response",
    "QA_Label_2":         "auditor_response",
    "source.job_id":      "job_id",
    "source.actor_id":    "rater_id",
    "latest.workerId":    "auditor_id",
    "source.date":        "job_date",
    "latest.jobTitle":    "workflow",
}

BASE_COLS    = ["workflow", "job_date", "job_id", "rater_id", "auditor_id"]
LABEL_NAME   = "misinfo_detection"
POSITIVE_VAL = "misinfo"
VALID_VALUES = {"misinfo", "not_misinfo"}


def adhoc_transform(df, stats):
    df.rename(columns=COLUMN_MAP, inplace=True, errors="ignore")

    if "workflow" not in df.columns:
        df["workflow"] = "default_workflow"

    missing = [c for c in BASE_COLS + ["rater_response", "auditor_response"] if c not in df.columns]
    if missing:
        stats["transform_error"] = f"missing_columns: {missing}"
        return pd.DataFrame()

    # Dates
    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    # IDs
    df["job_id"]     = df["job_id"].apply(tu.id_format_check)
    df["rater_id"]   = df["rater_id"].apply(tu.id_format_check)
    #Skip format check on worker_id
    # df["auditor_id"] = df["auditor_id"].apply(tu.id_format_check)
    mask_invalid_id  = df[["job_id", "rater_id"]].isnull().any(axis=1)
    stats["skipped_invalid_id"] = int(mask_invalid_id.sum())
    df = df[~mask_invalid_id].copy()

    # Normalise decisions
    df["rater_response"]   = df["rater_response"].astype(str).str.strip().str.lower()
    df["auditor_response"] = df["auditor_response"].astype(str).str.strip().str.lower()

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
                        "is_correct", "is_label_binary", "confusion_type", "weight",
                        "raw_data_pretransform_json"]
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
