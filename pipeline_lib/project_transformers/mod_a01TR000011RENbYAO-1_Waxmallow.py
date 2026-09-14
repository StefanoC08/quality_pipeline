# Project a01TR000011RENbYAO-1 — Waxmallow (Falcon Whatsapp External Ratings, segment "QF")
#
# Source: weekly "JOB_REPORT-*.csv" export from the internal QF platform (dataset_type "ANY" —
# the real header has neither `jobAlias` nor `source.job_id`, which is what config.py's "QF"
# DATASET_HEADER entry declares; that entry was written before any real QF export existed and
# doesn't match this one, so header validation is skipped here rather than "corrected" for a
# type no other project uses).
#
# Shape: one row per (unit, worker) judgment — NOT one row per job. The raw `jobId` column is a
# job-template id shared by every worker who touched the same unit (verified on a real export:
# 420 rows, 20 distinct units, only 1 distinct jobId) — useless as our job identity. `unitId`
# (a UUID) is what maps 1:1 onto the actual video (`source.video_url`), confirmed on the same
# sample (20 distinct unitId <-> 20 distinct video_url, no collisions either way) — used as
# job_id here instead of the shorter `unitDisplayId`, since it's already the UUID format
# transformer_utils.id_format_check accepts pipeline-wide, and is a safer global identity than a
# short per-project local index.
#
# Ground truth: the row whose `latest.workerEmail` matches module_config["auditor_email"] is the
# auditor for that unit — NOT a multi-rater consensus (which is why this stays base "audit", not
# "ordm": ordm's fact derivation computes ground truth as a majority vote across every rater on
# the job, which would ignore the designated auditor entirely). The auditor's own row is excluded
# from scoring (never compared against itself); every other worker's row on the same unit is
# compared against the auditor's `mos_quality_score` with a configurable tolerance (default ±1),
# folded directly into `is_correct` here since fact_audit.sql has no numeric-tolerance concept —
# only fact_ordm.sql does, and that one is the wrong tool for this project (see above). This means
# labels_exact/labels_relative stay 0.0 for this project (audit-only limitation, documented in
# fact_audit.sql) — fine, since the masterfile's project metric is "Accuracy", not
# "exact/relative agreement".
#
# `latest.judgment.mos_quality_score` is used directly rather than parsing the sibling
# `latest.judgmentRawJsonWithUrl` JSON blob — verified to carry the identical value
# (`{"mos_quality_score":{"value":"2"},...}` vs the flattened "2") on the same sample, with far
# less parsing risk.
#
# Only `latest.jobStatus == module_config["required_job_status"]` (default "SUBMITTED") rows carry
# a judged mos value — the sample's "JUDGABLE" rows are unjudged placeholders (always NaN mos).

import pandas as pd
from pipeline_lib.project_transformers import transformer_utils as tu

import logging
logger = logging.getLogger(__name__)


UNIT_ID_COLUMN = "unitId"
RATER_ID_COLUMN = "latest.workerId"
WORKER_EMAIL_COLUMN = "latest.workerEmail"
JOB_STATUS_COLUMN = "latest.jobStatus"
MOS_COLUMN = "latest.judgment.mos_quality_score"
JOB_DATE_COLUMN = "latest.createdAt"

LABEL_NAME = "mos"
REQUIRED_COLUMNS = [
    UNIT_ID_COLUMN, RATER_ID_COLUMN, WORKER_EMAIL_COLUMN,
    JOB_STATUS_COLUMN, MOS_COLUMN, JOB_DATE_COLUMN,
]

DEFAULT_AUDITOR_EMAIL = "sirisha.juvvala@gmail.com"
DEFAULT_TOLERANCE = 1.0
DEFAULT_REQUIRED_JOB_STATUS = "SUBMITTED"


def adhoc_transform(df, stats, mod_config):
    auditor_email = str(mod_config.get("auditor_email", DEFAULT_AUDITOR_EMAIL)).strip().lower()
    tolerance = float(mod_config.get("tolerance", DEFAULT_TOLERANCE))
    required_job_status = str(mod_config.get("required_job_status", DEFAULT_REQUIRED_JOB_STATUS)).strip().lower()
    stats["auditor_email"] = auditor_email
    stats["tolerance"] = tolerance
    stats["required_job_status"] = required_job_status

    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        stats["transform_error"] = f"missing_columns: {missing}"
        return pd.DataFrame()

    df = df[REQUIRED_COLUMNS].rename(columns={
        UNIT_ID_COLUMN: "job_id",
        RATER_ID_COLUMN: "rater_id",
        WORKER_EMAIL_COLUMN: "worker_email",
        JOB_STATUS_COLUMN: "job_status",
        MOS_COLUMN: "mos",
        JOB_DATE_COLUMN: "job_date",
    }).copy()

    # Only a completed judgment carries a real mos value - unjudged rows (e.g. "JUDGABLE") are
    # always NA and would otherwise just be re-dropped by the mos check below, but filtering on
    # status first keeps that drop reason visible separately in the ingestion report.
    rows_before_status = len(df)
    df = df[df["job_status"].astype(str).str.strip().str.lower() == required_job_status].copy()
    stats["skipped_not_required_status"] = rows_before_status - len(df)

    df["mos"] = pd.to_numeric(df["mos"], errors="coerce")
    rows_before_mos = len(df)
    df = df[df["mos"].notna()].copy()
    stats["skipped_missing_mos"] = rows_before_mos - len(df)

    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    df["job_id"] = df["job_id"].apply(tu.id_format_check)
    df["rater_id"] = df["rater_id"].apply(tu.id_format_check)
    mask_invalid_id = df[["job_id", "rater_id"]].isnull().any(axis=1)
    stats["skipped_invalid_id"] = int(mask_invalid_id.sum())
    df = df[~mask_invalid_id].copy()

    # Defensive - the sample export never had a duplicate (job_id, rater_id) pair, but nothing
    # guarantees that holds for every future delivery.
    df.drop_duplicates(subset=["job_id", "rater_id"], keep="last", inplace=True)

    if df.empty:
        stats["transform_error"] = "df_empty_after_filtering"
        return pd.DataFrame()

    is_auditor = df["worker_email"].astype(str).str.strip().str.lower() == auditor_email

    auditor_rows = df.loc[is_auditor, ["job_id", "rater_id", "mos"]].rename(
        columns={"rater_id": "auditor_id", "mos": "auditor_mos"}
    )
    duplicate_auditor_mask = auditor_rows.duplicated(subset=["job_id"], keep=False)
    stats["duplicate_auditor_rows_per_job"] = int(duplicate_auditor_mask.sum())
    # Deterministic tie-break if a unit ever gets audited twice - keep the first.
    auditor_rows = auditor_rows.drop_duplicates(subset=["job_id"], keep="first")

    # The auditor's own judgment is ground truth, never scored against itself.
    contributor_rows = df.loc[~is_auditor].copy()

    merged = contributor_rows.merge(auditor_rows, on="job_id", how="inner")
    stats["skipped_no_auditor_for_job"] = len(contributor_rows) - len(merged)

    if merged.empty:
        stats["transform_error"] = "df_empty_after_filtering"
        return pd.DataFrame()

    merged["parent_label"] = LABEL_NAME
    merged["rater_response"] = merged["mos"].astype("Int64").astype(str)
    merged["auditor_response"] = merged["auditor_mos"].astype("Int64").astype(str)
    merged["is_correct"] = (merged["mos"] - merged["auditor_mos"]).abs().le(tolerance).astype("boolean")
    merged["is_label_binary"] = False
    merged["confusion_type"] = pd.NA
    merged["weight"] = 1.0
    # No real queue/workflow concept in this export.
    merged["audit_queue_name"] = "default_workflow"
    merged["rating_queue_id"] = pd.NA
    merged["rating_queue_name"] = pd.NA

    keep = [
        "job_date", "rater_id", "auditor_id", "job_id",
        "rating_queue_id", "rating_queue_name", "audit_queue_name",
        "parent_label", "rater_response", "auditor_response",
        "is_correct", "is_label_binary", "confusion_type", "weight",
    ]
    df = merged[keep].reset_index(drop=True)

    stats["rows_final"] = len(df)
    return df


def transform(df, project_metadata):
    stats = {"etl_module": "ADHOC-a01TR000011RENbYAO-1"}

    project_config = project_metadata.get("project_config", {}) or {}
    module_config = project_config.get("module_config", {}) or {}

    stats["rows_before_transformation"] = len(df)
    df = adhoc_transform(df, stats, module_config)
    stats["rows_after_transformation"] = len(df) if df is not None else 0

    return df, stats
