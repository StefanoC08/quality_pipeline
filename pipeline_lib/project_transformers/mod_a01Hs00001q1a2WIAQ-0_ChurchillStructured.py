"""AGGREGATE reshape module for Crawling Structured Description (a01Hs00001q1a2WIAQ).

Same source format as mod_a01Hs00001q1a2VIAQ.py (Crawling Correctness-Media): pre-aggregated
agreement stats between double-reviewers, produced externally (not per-job granular data):
  - structured_description_appen_overall_stats_prod_daily_*.csv / _weekly_*.csv : project-level totals
  - structured_description_appen_rater_stats_prod_daily_*.csv                   : per-reviewer totals

Both shapes carry the same 3 "question_<name>_agreement" columns (a 0-1 double-review
agreement rate) plus review-count columns. Neither file carries a job/label-level
breakdown, a target, or a confusion matrix - several fields below are therefore
best-effort approximations, documented inline where they are computed.

Note: the masterfile's _project_base for this project is currently "Audit" (from the
separate, unrelated annotation_structured_description_all_last_day_audits_*.csv
rater-vs-auditor pipeline). This "structured_description_appen" family is a rater-vs-rater
double-review agreement, structurally the same as the "multi" projects - flagged to the
user as a possible masterfile mismatch, but irrelevant to this module: the audit and multi
OLAP schemas share the exact same column names, so the output below is valid either way.
"""

import glob
import os
import re

import numpy as np
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH

FILE_PREFIX = "structured_description_appen"

# No market/queue breakdown is available in these exports - the whole project is
# reported as a single workflow bucket.
WORKFLOW = "default_workflow"

# Shared between overall_stats and rater_stats. Each becomes its own parent_label row
# in the per-label reports (smr-rater-label / uqv2-quality-rater).
QUESTION_AGREEMENT_COLUMNS = [
    "question_right_product_page_agreement",
    "question_title_agreement",
    "question_description_agreement",
]


def _label_name(column):
    return column[len("question_"):-len("_agreement")]


def _week_folder(project_id, weekdatestr):
    week = pd.to_datetime(weekdatestr, errors="coerce")
    return pu.get_week_folder(week, project_id, RAWDATA_BASE_DIR)["path"]


def _load_pattern(project_id, weekdatestr, file_pattern):
    folder = _week_folder(project_id, weekdatestr)
    if not folder or not os.path.isdir(folder):
        return pd.DataFrame()
    matches = sorted(glob.glob(os.path.join(folder, file_pattern)))
    dfs = []
    for match in matches:
        try:
            dfs.append(pu.load_df_from_filepath(match))
        except Exception:
            continue
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


def _mercury_project_id_and_segment(project_id):
    # Mirrors pipeline_utils.convert_to_eval's project_id -> (mercury_project_id, segment) split.
    match = re.match(r'^(.*)n(\d)$', project_id)
    if match:
        return match.group(1), match.group(2)
    return project_id, "0"


def _weighted_mean(values, weights):
    # Agreement columns come back blank (not 0) on days with no double-reviewed jobs -
    # coerce rather than cast, and drop those rows from the weighted average entirely.
    values = pd.to_numeric(values, errors="coerce")
    weights = pd.to_numeric(weights, errors="coerce")
    valid = values.notna() & weights.notna()
    values, weights = values[valid], weights[valid]
    if values.empty:
        return float("nan")
    total_weight = weights.sum()
    if total_weight <= 0:
        return float(values.mean())
    return float(np.average(values, weights=weights))


def _aggregate_overall_stats(daily_df, project_id, weekdatestr):
    """Daily overall_stats rows are per-day totals, not cumulative (verified on the sibling
    media project: summing total_reviews across a week's daily files equals the weekly
    file's total_reviews). The weekly file, when present, is already the correctly
    reviews-weighted total for the closed week and takes precedence.

    Otherwise, derive workflow_score from the daily rows in two explicit steps: first
    average the 3 "_agreement" columns within each day (the day's score), then take the
    weighted average of those daily scores across the week, weighted by that day's
    total_reviews."""
    weekly_df = _load_pattern(project_id, weekdatestr, f"{FILE_PREFIX}_overall_stats_prod_weekly_*.csv")
    if not weekly_df.empty:
        row = weekly_df.iloc[-1]
        workflow_score = float(pd.Series({c: row[c] for c in QUESTION_AGREEMENT_COLUMNS}).astype(float).mean())
        return {
            "total_reviews": float(pd.to_numeric(row.get("total_reviews"), errors="coerce")),
            "double_reviews": float(pd.to_numeric(row.get("double_reviews"), errors="coerce")),
            "workflow_score": workflow_score,
        }

    if daily_df.empty:
        return None

    question_values = daily_df[QUESTION_AGREEMENT_COLUMNS].apply(pd.to_numeric, errors="coerce")
    daily_score = question_values.mean(axis=1)
    total_reviews = pd.to_numeric(daily_df["total_reviews"], errors="coerce")

    return {
        "total_reviews": total_reviews.sum(),
        "double_reviews": pd.to_numeric(daily_df["double_reviews"], errors="coerce").sum(),
        "workflow_score": _weighted_mean(daily_score, total_reviews),
    }


def _aggregate_rater_stats(daily_df):
    """rater_stats has no weekly counterpart, so per reviewer: sum the daily review
    counts and take a jobs-weighted average of each day's agreement rate."""
    columns = ["reviewer_id", "total_jobs_reviewed", "double_reviews", *QUESTION_AGREEMENT_COLUMNS]
    if daily_df.empty:
        return pd.DataFrame(columns=columns)

    rows = []
    for reviewer_id, g in daily_df.groupby("reviewer_id"):
        row = {
            "reviewer_id": reviewer_id,
            "total_jobs_reviewed": pd.to_numeric(g["total_jobs_reviewed"], errors="coerce").sum(),
            "double_reviews": pd.to_numeric(g["double_reviews"], errors="coerce").sum(),
        }
        weights = g["total_jobs_reviewed"]
        for col in QUESTION_AGREEMENT_COLUMNS:
            row[col] = _weighted_mean(g[col], weights)
        rows.append(row)
    return pd.DataFrame(rows, columns=columns)


def _rater_label_rows(rater_stats_agg, weekdatestr, project_id):
    """One row per (rater, parent_label). The raw exports only give one review-count
    denominator per rater (double_reviews), not one per question, so it is reused as
    the label denominator for all 3 questions - tot_labels/correct_labels are therefore
    an approximation, not an exact per-question count."""
    rows = []
    for _, r in rater_stats_agg.iterrows():
        tot = r["double_reviews"]
        for col in QUESTION_AGREEMENT_COLUMNS:
            score = r[col]
            correct = score * tot if pd.notna(score) and pd.notna(tot) else np.nan
            rows.append({
                "week_ending": weekdatestr,
                "project_id": project_id,
                "workflow": WORKFLOW,
                "rater_id": str(r["reviewer_id"]),
                "parent_label": _label_name(col),
                "tot_labels": tot,
                "correct_labels": correct,
                # No confusion-matrix data is available from these exports - tp/tn/fp/fn
                # stay 0 (same convention smr_rater_label_multi.sql uses for "multi"
                # projects), so f1/precision/recall are consistently NULL, not zero.
                "tp_count": 0,
                "tn_count": 0,
                "fp_count": 0,
                "fn_count": 0,
                "rater_label_score": score,
                "rater_label_f1score": np.nan,
                "rater_label_precision": np.nan,
                "rater_label_recall": np.nan,
            })

    df = pd.DataFrame(rows)
    if df.empty:
        return df

    df["rater_score"] = df.groupby("rater_id")["rater_label_score"].transform("mean")
    df["rater_f1score"] = np.nan
    df["rater_precision"] = np.nan
    df["rater_recall"] = np.nan
    return df


def _generate_smr_workflow(combined_df, weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    target_goal = project_metadata.get("project_target")

    stats = _aggregate_overall_stats(combined_df, project_id, weekdatestr)
    if stats is None:
        return pd.DataFrame()

    workflow_score = stats["workflow_score"]

    rater_daily_df = _load_pattern(project_id, weekdatestr, f"{FILE_PREFIX}_rater_stats_prod_daily_*.csv")
    rater_stats_agg = _aggregate_rater_stats(rater_daily_df)
    rater_label_rows = _rater_label_rows(rater_stats_agg, weekdatestr, project_id)

    rater_count = rater_stats_agg["reviewer_id"].nunique() if not rater_stats_agg.empty else 0

    raters_above_target = pd.NA
    if not rater_label_rows.empty and pd.notna(target_goal):
        per_rater_score = rater_label_rows.groupby("rater_id")["rater_label_score"].mean()
        raters_above_target = int((per_rater_score >= target_goal).sum())

    row = {
        "week_ending": weekdatestr,
        "project_id": project_id,
        "workflow": WORKFLOW,
        "rater_count": rater_count,
        "auditor_count": 0,
        "job_instances": stats.get("total_reviews"),
        "audited_instances": stats.get("double_reviews"),
        "audited_instances_f1": 0,
        "target_goal": target_goal,
        "raters_above_target": raters_above_target,
        "raters_above_target_f1": pd.NA,
        "workflow_score": workflow_score,
        "workflow_f1score": np.nan,
        "workflow_precision": np.nan,
        "workflow_recall": np.nan,
        "project_score": workflow_score,
        "project_f1score": np.nan,
        "project_precision": np.nan,
        "project_recall": np.nan,
    }
    return pd.DataFrame([row])


def _generate_smr_rater_label(combined_df, weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    rater_stats_agg = _aggregate_rater_stats(combined_df)
    return _rater_label_rows(rater_stats_agg, weekdatestr, project_id)


def _generate_eval_quality_rater(combined_df, weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    mercury_project_id, segment = _mercury_project_id_and_segment(project_id)

    rater_stats_agg = _aggregate_rater_stats(combined_df)
    rater_label_rows = _rater_label_rows(rater_stats_agg, weekdatestr, project_id)
    if rater_label_rows.empty:
        return pd.DataFrame()

    grouped = rater_label_rows.groupby("rater_id").agg(
        tot_labels=("tot_labels", "sum"),
        correct_labels=("correct_labels", "sum"),
    ).reset_index()

    jobs_by_rater = rater_stats_agg.assign(
        reviewer_id=rater_stats_agg["reviewer_id"].astype(str)
    ).set_index("reviewer_id")["double_reviews"]

    rows = []
    for _, r in grouped.iterrows():
        tot = r["tot_labels"]
        correct = r["correct_labels"]
        rater_score = correct / tot if tot else np.nan
        rows.append({
            "reporting_week": weekdatestr,
            "mercury_project_id": mercury_project_id,
            "segment": segment,
            "pipeline_project_id": project_id,
            "content_week": weekdatestr,
            "queue_id": pd.NA,
            "queue_name": pd.NA,
            "workflow": WORKFLOW,
            "rater_id": r["rater_id"],
            "auditor_count": 0,
            "scoring_methodology": "weighted_labels",
            "pipeline_base": project_metadata.get("project_base"),
            "pipeline_methodology": project_metadata.get("project_methodology"),
            "pipeline_metric": project_metadata.get("project_metric"),
            "jobs_audited": jobs_by_rater.get(r["rater_id"], np.nan),
            "tot_labels": tot,
            "correct_labels": correct,
            "tp_count": 0,
            "tn_count": 0,
            "fp_count": 0,
            "fn_count": 0,
            "rater_score": rater_score,
            "rater_f1score": np.nan,
            "rater_precision": np.nan,
            "rater_recall": np.nan,
        })
    return pd.DataFrame(rows)


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "smr-workflow":
        return _generate_smr_workflow(combined_df, weekdatestr, project_metadata)
    elif level == "smr-rater-label":
        return _generate_smr_rater_label(combined_df, weekdatestr, project_metadata)
    elif level == "uqv2-quality-rater":
        return _generate_eval_quality_rater(combined_df, weekdatestr, project_metadata)
    raise ValueError(f"Unsupported AGGREGATE level '{level}' for project a01Hs00001q1a2WIAQ")
