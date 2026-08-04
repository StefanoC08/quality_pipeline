"""AGGREGATE reshape module for Restricted Topics Classification V4 3PD (a01TR00000Eb8KdYAJ).

Source: weekly "RTC ... WoW ... .xlsx" workbook (tab "Data", see module_config.sheet_name),
one row per (job, contributor) golden-set evaluation. Each row carries a confusion-matrix
classification against the auditor-modified label (mTP/mFP/mTN/mFN) - there is no further
per-label breakdown to aggregate, so this module rolls rows straight up to rater and workflow.

Scoring is binary accuracy off the confusion matrix (NOT the source's orig_category_match_rate,
which is deliberately ignored): a job scores 100% when it is TP or TN, 0% when FP or FN, so the
rolled-up accuracy is (TPs + TNs) / (TPs + TNs + FPs + FNs).

The workbook is cumulative (contains full history to date, not just the current week), so
every row must be filtered down to the target reporting week before aggregating: WC is the
week-commencing (Saturday) date; WE = WC + 6 days is the week-ending (Friday) date that
matches this project's `WE yyyy.mm.dd` raw folder convention.

Only `smr-workflow` and `uqv2-quality-rater` are declared in this project's
module_config.aggregation_levels - no job/label-level report is produced.
"""

import numpy as np
import pandas as pd

WORKFLOW_COLUMN = "queue_name"
RATER_COLUMN = "contrib_id"
AUDITOR_COLUMN = "auditor_id"
TP_COLUMN, FP_COLUMN, TN_COLUMN, FN_COLUMN = "mTP", "mFP", "mTN", "mFN"


def _filter_to_reporting_week(combined_df, weekdatestr):
    wc = pd.to_datetime(combined_df["WC"], errors="coerce")
    we = wc + pd.Timedelta(days=6)
    target_week = pd.to_datetime(weekdatestr)
    return combined_df[we == target_week].copy()


def _prepare(combined_df, weekdatestr):
    df = _filter_to_reporting_week(combined_df, weekdatestr)
    if df.empty:
        return df

    df[RATER_COLUMN] = df[RATER_COLUMN].astype(str)
    df[AUDITOR_COLUMN] = df[AUDITOR_COLUMN].astype(str)
    for col in (TP_COLUMN, FP_COLUMN, TN_COLUMN, FN_COLUMN):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    return df


def _f1_precision_recall(tp, fp, fn):
    f1 = np.nan if (tp + fp + fn) == 0 else (2 * tp) / ((2 * tp) + fp + fn)
    precision = np.nan if (tp + fp) == 0 else tp / (tp + fp)
    recall = np.nan if (tp + fn) == 0 else tp / (tp + fn)
    return f1, precision, recall


def _rater_rollup(df):
    """One row per (workflow, rater) - the grain uqv2-quality-rater needs, reused as the
    input to the workflow-level rollup in _generate_smr_workflow."""
    rows = []
    for (workflow, rater_id), g in df.groupby([WORKFLOW_COLUMN, RATER_COLUMN]):
        tot_labels = len(g)
        tp, fp, tn, fn = g[TP_COLUMN].sum(), g[FP_COLUMN].sum(), g[TN_COLUMN].sum(), g[FN_COLUMN].sum()
        # Binary accuracy: a job scores 1 when TP or TN, 0 when FP or FN. correct_labels is
        # the count of accurate jobs (TP + TN); the score is accuracy over the confusion total.
        correct_labels = tp + tn
        confusion_total = tp + fp + tn + fn
        f1, precision, recall = _f1_precision_recall(tp, fp, fn)
        rows.append({
            "workflow": workflow,
            "rater_id": rater_id,
            "auditor_count": g[AUDITOR_COLUMN].nunique(),
            "queue_id": g["queue_id"].iloc[0] if "queue_id" in g.columns else pd.NA,
            "jobs_audited": tot_labels,
            "tot_labels": tot_labels,
            "correct_labels": correct_labels,
            "tp_count": tp,
            "tn_count": tn,
            "fp_count": fp,
            "fn_count": fn,
            "rater_score": correct_labels / confusion_total if confusion_total else np.nan,
            "rater_f1score": f1,
            "rater_precision": precision,
            "rater_recall": recall,
            # Whether this rater contributed at least one TP/FP/FN this week - mirrors the
            # standard audit SQL's "is_audited_f1" gate, since f1/precision/recall are
            # meaningless (and left NaN) for raters with only TN rows.
            "has_confusion": bool((tp + fp + fn) > 0),
        })
    return pd.DataFrame(rows)


def _generate_smr_workflow(combined_df, weekdatestr, project_metadata):
    df = _prepare(combined_df, weekdatestr)
    if df.empty:
        return pd.DataFrame()

    project_id = project_metadata["project_id"]
    target_goal = project_metadata.get("project_target")
    auditor_count_by_workflow = df.groupby(WORKFLOW_COLUMN)[AUDITOR_COLUMN].nunique()

    rater_rollup = _rater_rollup(df)

    workflow_rows = []
    for workflow, g in rater_rollup.groupby("workflow"):
        has_target = pd.notna(target_goal)
        # Comparing against NaN is always False, so these stay valid boolean Series
        # (never None) regardless of has_target - only the reported value is gated below.
        above_target = g["rater_score"] >= target_goal
        above_target_f1 = g["rater_f1score"] >= target_goal

        workflow_rows.append({
            "week_ending": weekdatestr,
            "project_id": project_id,
            "workflow": workflow,
            "rater_count": g["rater_id"].nunique(),
            "auditor_count": auditor_count_by_workflow.get(workflow, 0),
            "job_instances": int(g["tot_labels"].sum()),
            "audited_instances": int(g["tot_labels"].sum()),
            "audited_instances_f1": int(g.loc[g["has_confusion"], "tot_labels"].sum()),
            "target_goal": target_goal,
            "raters_above_target": int(above_target.sum()) if has_target else pd.NA,
            "raters_above_target_f1": int(above_target_f1.sum()) if has_target else pd.NA,
            "workflow_score": g["rater_score"].mean(),
            "workflow_f1score": g["rater_f1score"].mean(),
            "workflow_precision": g["rater_precision"].mean(),
            "workflow_recall": g["rater_recall"].mean(),
        })

    workflow_df = pd.DataFrame(workflow_rows)
    workflow_df["project_score"] = workflow_df["workflow_score"].mean()
    workflow_df["project_f1score"] = workflow_df["workflow_f1score"].mean()
    workflow_df["project_precision"] = workflow_df["workflow_precision"].mean()
    workflow_df["project_recall"] = workflow_df["workflow_recall"].mean()
    return workflow_df


def _generate_smr_rater_label(combined_df, weekdatestr, project_metadata):
    """No real label breakdown exists in the source (orig_category_match_rate is already
    aggregated across a job's label slots) - parent_label is a static "all_labels" bucket,
    so rater_label_* and rater_* are identical for every row."""
    df = _prepare(combined_df, weekdatestr)
    if df.empty:
        return pd.DataFrame()

    project_id = project_metadata["project_id"]
    rater_rollup = _rater_rollup(df)

    rows = []
    for _, r in rater_rollup.iterrows():
        rows.append({
            "week_ending": weekdatestr,
            "project_id": project_id,
            "workflow": r["workflow"],
            "rater_id": r["rater_id"],
            "parent_label": "all_labels",
            "tot_labels": r["tot_labels"],
            "correct_labels": r["correct_labels"],
            "tp_count": r["tp_count"],
            "tn_count": r["tn_count"],
            "fp_count": r["fp_count"],
            "fn_count": r["fn_count"],
            "rater_label_score": r["rater_score"],
            "rater_label_f1score": r["rater_f1score"],
            "rater_label_precision": r["rater_precision"],
            "rater_label_recall": r["rater_recall"],
            "rater_score": r["rater_score"],
            "rater_f1score": r["rater_f1score"],
            "rater_precision": r["rater_precision"],
            "rater_recall": r["rater_recall"],
        })
    return pd.DataFrame(rows)


def _generate_uqv2_quality_rater(combined_df, weekdatestr, project_metadata):
    df = _prepare(combined_df, weekdatestr)
    if df.empty:
        return pd.DataFrame()

    project_id = project_metadata["project_id"]
    rater_rollup = _rater_rollup(df)

    rows = []
    for _, r in rater_rollup.iterrows():
        rows.append({
            "reporting_week": weekdatestr,
            # Segment ID is fixed at 0 for this project (no "n<digit>" suffix on project_id).
            "mercury_project_id": project_id,
            "segment": "0",
            "pipeline_project_id": project_id,
            "content_week": weekdatestr,
            "queue_id": r["queue_id"],
            "queue_name": r["workflow"],
            "workflow": r["workflow"],
            "rater_id": r["rater_id"],
            "auditor_count": r["auditor_count"],
            "scoring_methodology": "weighted_labels",
            "pipeline_base": project_metadata.get("project_base"),
            "pipeline_methodology": project_metadata.get("project_methodology"),
            "pipeline_metric": project_metadata.get("project_metric"),
            "jobs_audited": r["jobs_audited"],
            "tot_labels": r["tot_labels"],
            "correct_labels": r["correct_labels"],
            "tp_count": r["tp_count"],
            "tn_count": r["tn_count"],
            "fp_count": r["fp_count"],
            "fn_count": r["fn_count"],
            "rater_score": r["rater_score"],
            "rater_f1score": r["rater_f1score"],
            "rater_precision": r["rater_precision"],
            "rater_recall": r["rater_recall"],
        })
    return pd.DataFrame(rows)


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "smr-workflow":
        return _generate_smr_workflow(combined_df, weekdatestr, project_metadata)
    elif level == "smr-rater-label":
        return _generate_smr_rater_label(combined_df, weekdatestr, project_metadata)
    elif level == "uqv2-quality-rater":
        return _generate_uqv2_quality_rater(combined_df, weekdatestr, project_metadata)
    raise ValueError(f"Unsupported AGGREGATE level '{level}' for project a01TR00000Eb8KdYAJ")
