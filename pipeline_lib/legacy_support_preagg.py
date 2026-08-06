"""
=== LEGACY-SUPPORT (TEMPORARY) — PREAGGREGATED counterpart of legacy_support.py ===

Regenerates the old `smr-*`/`uqv2-quality-rater` OLAP CSV reports (see legacy_support.py's
module docstring for the full feature story) for the small set of PREAGGREGATED projects
that have no eval parquet at all: `legacy_support.py`'s SQL-template path can't run for
them (there is nothing to `read_parquet()` over), yet in the pre-refactor pipeline these
projects DID feed the frozen dashboard - their reshape modules generated the smr-*/
uqv2-quality-rater CSVs directly, before the PREAGGREGATED/QL-cascade migration
(commit be1d9f4, "refactor: PREAGGREGATED path with QL cascade, source_grains,
data_origin; retire legacy report docs") deleted those generators in favour of the QL
ladder. This module resurrects them, verbatim where possible, in this isolated
LEGACY-SUPPORT perimeter - never back inside the clean `project_transformers/mod_*.py`
reshape modules, which must stay QL-only.

DELETE this module along with legacy_support.py, `pipeline_lib/sql/legacy/` and both
hooks (transform_rawdata.py's and preaggregated_engine.py's) once the old dashboard is
retired - `grep -rn LEGACY-SUPPORT` finds every piece.

Gating - IDENTICAL contract to legacy_support.py (both required, either missing = silent
no-op, never a warning):
  1. `cfg.LEGACY_EXPORT_ROOT_PATH` (.env `LEGACY_EXPORT_ROOT_PATH`) is set.
  2. The masterfile row has a non-blank `_legacy_id` cell - resolved via
     `legacy_support._legacy_id_for()`, reused as-is (not re-implemented here).

Output layout / naming - IDENTICAL convention, via the shared
`legacy_support.write_report_csv()` helper (factored out of legacy_support.py for this):

    LEGACY_EXPORT_ROOT_PATH/<legacy_id>/<week>/<legacy_id>_<week>_<base>_<report>.csv

Coverage (verified against the frozen c:\\dashboard\\OLAP_Export\\Export tree - see the
"CONTRATTO DI COMPATIBILITA'" note in each section below):
  - Churchill x3 (a01Hs00001q1a2uIAA-0 / a01Hs00001q1a2VIAQ-0 / a01Hs00001q1a2WIAQ-0,
    base "multi"): smr-workflow, smr-rater-label, uqv2-quality-rater.
  - Stonecoal (a01TR00000Eb8KdYAJ-0, base "audit"): smr-workflow, smr-rater-label,
    uqv2-quality-rater.
  - Teapot segment 1 (a01TR00000hKP4qYAG-1, base "audit"): smr-workflow ONLY - its
    source (pre-aggregated audit stats, no rater identity) never produced
    smr-rater-label or uqv2-quality-rater, in the archived module OR in the frozen
    Export tree (every week, both checked) - this is the full historical contract for
    this project, not a partial port. `smr-job-label`/`smr-error-contribution`/
    `smr-rubric-analysis` (the finer-grain reports legacy_support.py's SQL-template path
    can produce for the granular bases) were NEVER produced by any of these 4 modules
    either - none of their sources carry a job/label breakdown, only per-day/per-rater
    or per-audit rollups. `dmp-*` and the uqv2 job-grain report stay out of scope here
    too, same as legacy_support.py.

Identity-column fix (the one deliberate functional change vs the archived code): the
pre-migration modules computed the OLD-format mercury_project_id/segment split with a
regex, `_mercury_project_id_and_segment(project_id)` (`git show be1d9f4^:
pipeline_lib/project_transformers/mod_<...>.py`), matching a trailing `n<digit>` suffix
on `project_id`. That was only ever correct because, pre-refactor, `project_id` WAS
already the OLD-format bare id. Since the refactor, `project_id` is the NEW
`<mercury>-<segment>` full segment id (no trailing `n<digit>` for any segment,
segment 0 included) - reusing that regex unchanged would have silently returned segment
"0" for every project regardless of its real segment (broken for Teapot, segment 1).
This module never re-derives that split: it takes the already-correct
`mercury_project_id`/`pipeline_segment` straight from `project_metadata` (computed once,
correctly, by `pipeline_utils.load_project_info()`/`get_project_metadata()`) and the bare
OLD-format id from `legacy_support._legacy_id_for()` for the columns that historically
held it (`project_id` in smr-*, `pipeline_project_id` in uqv2-quality-rater - verified
column-for-column against the frozen tree, e.g.
`a01Hs00001q1a2uIAA_2026-07-31_multi_uqv2-quality-rater.csv`: `pipeline_project_id` ==
`mercury_project_id` == the bare legacy id, since that project is segment 0). See
`_identity()` below.

Source-pattern strategy: every generator here RE-GLOBS the week folder itself with the
file pattern the ARCHIVED module used (documented per project below), independent of the
current DSL's `module_config.source_grains` and of `preaggregated_engine`'s
`combined_by_pattern` cache. Two reasons, not just one:
  1. Fidelity: the legacy `smr-workflow` report for Churchill needs the DAILY
     overall_stats file as a fallback when no WEEKLY file has landed yet for the week -
     a source grain the clean PREAGGREGATED path does not declare at all (it only
     declares the weekly file, for its "project" QL level).
  2. Isolation: this module must keep working unchanged even if a future edit to a
     project's `module_config.source_grains` renames/reshapes a pattern for the clean
     QL levels - LEGACY-SUPPORT must not become a hidden dependency of the code it is
     meant to be deleted independently of.
For Churchill/Stonecoal this happens to reuse the very same glob patterns
`preaggregated_engine.get_combined_df()` uses today for the "contributor"/"project"
grains (verified against the live masterfile DSL) - a coincidence of the source format
being unchanged since the migration, not a dependency.

Reuses `legacy_support._legacy_id_for()` and `legacy_support.write_report_csv()`
directly - no duplicated gating/naming logic.
"""

import glob
import logging
import os
import re

import numpy as np
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
import pipeline_lib.legacy_support as legacy_support

logger = logging.getLogger(__name__)

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _week_folder(project_id, weekdatestr):
    week = pd.to_datetime(weekdatestr, errors="coerce")
    return pu.get_week_folder(week, project_id, RAWDATA_BASE_DIR)["path"]


def _load_pattern(project_id, weekdatestr, file_pattern, sheet_name=None):
    folder = _week_folder(project_id, weekdatestr)
    if not folder or not os.path.isdir(folder):
        return pd.DataFrame()
    matches = sorted(glob.glob(os.path.join(folder, file_pattern)))
    dfs = []
    for match in matches:
        try:
            dfs.append(pu.load_df_from_filepath(match, sheet_name=sheet_name))
        except Exception as e:
            logger.warning("[LEGACY-SUPPORT] %s: could not load %s: %s", project_id, match, e)
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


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


def _identity(project_metadata):
    """Legacy id + old-format mercury_project_id/segment for the CSV identity columns.
    See the module docstring's "Identity-column fix" section for why this replaces the
    archived `_mercury_project_id_and_segment()` regex."""
    project_id = project_metadata["project_id"]
    return {
        "legacy_id": legacy_support._legacy_id_for(project_id),
        "mercury_project_id": project_metadata.get("mercury_project_id"),
        "segment": str(project_metadata.get("pipeline_segment", "0")),
    }


# ---------------------------------------------------------------------------
# Churchill x3 (a01Hs00001q1a2uIAA-0 / a01Hs00001q1a2VIAQ-0 / a01Hs00001q1a2WIAQ-0)
# ---------------------------------------------------------------------------
# Provenance: git show be1d9f4^:pipeline_lib/project_transformers/mod_<id>_Churchill*.py
# (be1d9f4's commit message: "legacy smr-*/uqv2-* generators and the broken
# legacy-id-format _mercury_project_id_and_segment() removed"). The three archived
# modules were near-identical, parameterised only by a file prefix and a per-project
# "question_<x>_agreement" column list; ported here verbatim (same math, same documented
# approximations/caveats - the tot_labels/correct_labels-per-question reuse of
# double_reviews as a shared denominator, the tp/tn/fp/fn=0 convention for a source with
# no confusion matrix, etc.) with only the identity fix described above.
#
# CONTRATTO DI COMPATIBILITA' (verified against the frozen tree, most recent week
# 2026-07-31): filenames `<legacy_id>_<week>_multi_<report>.csv`; smr-workflow header
# week_ending,project_id,workflow,rater_count,auditor_count,job_instances,
# audited_instances,audited_instances_f1,target_goal,raters_above_target,
# raters_above_target_f1,workflow_score,workflow_f1score,workflow_precision,
# workflow_recall,project_score,project_f1score,project_precision,project_recall;
# smr-rater-label header week_ending,project_id,workflow,rater_id,parent_label,
# tot_labels,correct_labels,tp_count,tn_count,fp_count,fn_count,rater_label_score,
# rater_label_f1score,rater_label_precision,rater_label_recall,rater_score,
# rater_f1score,rater_precision,rater_recall; uqv2-quality-rater header
# reporting_week,mercury_project_id,segment,pipeline_project_id,content_week,queue_id,
# queue_name,workflow,rater_id,auditor_count,scoring_methodology,pipeline_base,
# pipeline_methodology,pipeline_metric,jobs_audited,tot_labels,correct_labels,tp_count,
# tn_count,fp_count,fn_count,rater_score,rater_f1score,rater_precision,rater_recall.
# All three match the dict-literal field order in the functions below exactly.

CHURCHILL_PROJECTS = {
    "a01Hs00001q1a2uIAA-0": dict(
        file_prefix="price_availability_url_only_appen",
        questions=[
            "question_availability_agreement",
            "question_currency_agreement",
            "question_price_info_agreement",
            "question_price_agreement",
            "question_right_product_page_agreement",
        ],
    ),
    "a01Hs00001q1a2VIAQ-0": dict(
        file_prefix="media_appen",
        questions=[
            "question_right_product_page_agreement",
            "question_main_image_by_content_agreement",
            "question_main_image_by_url_agreement",
            "question_media_count_agreement",
            "question_media_by_content_agreement",
            "question_media_by_url_agreement",
            "question_images_by_content_agreement",
            "question_videos_when_present_agreement",
            "question_has_main_agreement",
        ],
    ),
    "a01Hs00001q1a2WIAQ-0": dict(
        file_prefix="structured_description_appen",
        questions=[
            "question_right_product_page_agreement",
            "question_title_agreement",
            "question_description_agreement",
        ],
    ),
}

CHURCHILL_WORKFLOW = "default_workflow"  # no market/queue breakdown in these exports


def _churchill_label_name(column):
    return column[len("question_"):-len("_agreement")]


def _churchill_aggregate_overall_stats(project_id, weekdatestr, file_prefix, questions):
    """Weekly file (already the correctly reviews-weighted total for the closed week)
    takes precedence; otherwise derive from the daily rows (mean of the question
    columns per day, then a reviews-weighted mean of those daily scores across the
    week). See the archived module for the full rationale."""
    weekly_df = _load_pattern(project_id, weekdatestr, f"{file_prefix}_overall_stats_prod_weekly_*.csv")
    if not weekly_df.empty:
        row = weekly_df.iloc[-1]
        workflow_score = float(pd.Series({c: row[c] for c in questions}).astype(float).mean())
        return {
            "total_reviews": float(pd.to_numeric(row.get("total_reviews"), errors="coerce")),
            "double_reviews": float(pd.to_numeric(row.get("double_reviews"), errors="coerce")),
            "workflow_score": workflow_score,
        }

    daily_df = _load_pattern(project_id, weekdatestr, f"{file_prefix}_overall_stats_prod_daily_*.csv")
    if daily_df.empty:
        return None

    question_values = daily_df[questions].apply(pd.to_numeric, errors="coerce")
    daily_score = question_values.mean(axis=1)
    total_reviews = pd.to_numeric(daily_df["total_reviews"], errors="coerce")

    return {
        "total_reviews": total_reviews.sum(),
        "double_reviews": pd.to_numeric(daily_df["double_reviews"], errors="coerce").sum(),
        "workflow_score": _weighted_mean(daily_score, total_reviews),
    }


def _churchill_aggregate_rater_stats(daily_df, questions):
    """rater_stats has no weekly counterpart: per reviewer, sum the daily review
    counts and take a jobs-weighted average of each day's agreement rate per
    question."""
    columns = ["reviewer_id", "total_jobs_reviewed", "double_reviews", *questions]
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
        for col in questions:
            row[col] = _weighted_mean(g[col], weights)
        rows.append(row)
    return pd.DataFrame(rows, columns=columns)


def _churchill_rater_label_rows(rater_stats_agg, weekdatestr, legacy_project_id, questions):
    """One row per (rater, parent_label). The raw exports only give one review-count
    denominator per rater (double_reviews), reused as the label denominator for every
    question - tot_labels/correct_labels are therefore an approximation, not an exact
    per-question count (documented in the archived module, unchanged here)."""
    rows = []
    for _, r in rater_stats_agg.iterrows():
        tot = r["double_reviews"]
        for col in questions:
            score = r[col]
            correct = score * tot if pd.notna(score) and pd.notna(tot) else np.nan
            rows.append({
                "week_ending": weekdatestr,
                "project_id": legacy_project_id,
                "workflow": CHURCHILL_WORKFLOW,
                "rater_id": str(r["reviewer_id"]),
                "parent_label": _churchill_label_name(col),
                "tot_labels": tot,
                "correct_labels": correct,
                # No confusion-matrix data available from these exports - tp/tn/fp/fn
                # stay 0 (same convention the "multi" SQL templates use), so f1/
                # precision/recall are consistently NULL, not zero.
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


def _churchill_smr_workflow(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    project_cfg = CHURCHILL_PROJECTS[project_id]
    identity = _identity(project_metadata)
    target_goal = project_metadata.get("project_target")

    stats = _churchill_aggregate_overall_stats(
        project_id, weekdatestr, project_cfg["file_prefix"], project_cfg["questions"]
    )
    if stats is None:
        return None

    workflow_score = stats["workflow_score"]

    rater_daily_df = _load_pattern(
        project_id, weekdatestr, f"{project_cfg['file_prefix']}_rater_stats_prod_daily_*.csv"
    )
    rater_stats_agg = _churchill_aggregate_rater_stats(rater_daily_df, project_cfg["questions"])
    rater_label_rows = _churchill_rater_label_rows(
        rater_stats_agg, weekdatestr, identity["legacy_id"], project_cfg["questions"]
    )

    rater_count = rater_stats_agg["reviewer_id"].nunique() if not rater_stats_agg.empty else 0

    raters_above_target = pd.NA
    if not rater_label_rows.empty and pd.notna(target_goal):
        per_rater_score = rater_label_rows.groupby("rater_id")["rater_label_score"].mean()
        raters_above_target = int((per_rater_score >= target_goal).sum())

    row = {
        "week_ending": weekdatestr,
        "project_id": identity["legacy_id"],
        "workflow": CHURCHILL_WORKFLOW,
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


def _churchill_smr_rater_label(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    project_cfg = CHURCHILL_PROJECTS[project_id]
    identity = _identity(project_metadata)

    rater_daily_df = _load_pattern(
        project_id, weekdatestr, f"{project_cfg['file_prefix']}_rater_stats_prod_daily_*.csv"
    )
    if rater_daily_df.empty:
        return None
    rater_stats_agg = _churchill_aggregate_rater_stats(rater_daily_df, project_cfg["questions"])
    return _churchill_rater_label_rows(rater_stats_agg, weekdatestr, identity["legacy_id"], project_cfg["questions"])


def _churchill_uqv2_quality_rater(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    project_cfg = CHURCHILL_PROJECTS[project_id]
    identity = _identity(project_metadata)

    rater_daily_df = _load_pattern(
        project_id, weekdatestr, f"{project_cfg['file_prefix']}_rater_stats_prod_daily_*.csv"
    )
    if rater_daily_df.empty:
        return None
    rater_stats_agg = _churchill_aggregate_rater_stats(rater_daily_df, project_cfg["questions"])
    rater_label_rows = _churchill_rater_label_rows(
        rater_stats_agg, weekdatestr, identity["legacy_id"], project_cfg["questions"]
    )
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
            "mercury_project_id": identity["mercury_project_id"],
            "segment": identity["segment"],
            "pipeline_project_id": identity["legacy_id"],
            "content_week": weekdatestr,
            "queue_id": pd.NA,
            "queue_name": pd.NA,
            "workflow": CHURCHILL_WORKFLOW,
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


# ---------------------------------------------------------------------------
# Stonecoal (a01TR00000Eb8KdYAJ-0)
# ---------------------------------------------------------------------------
# Provenance: git show be1d9f4^:pipeline_lib/project_transformers/mod_a01TR00000Eb8KdYAJ-0_Stonecoalv43PD.py
# Ported verbatim (binary accuracy off the mTP/mFP/mTN/mFN confusion columns; the
# workbook is cumulative history, filtered to the target reporting week via
# WC (week-commencing) + 6 days = WE) except for the identity fix (see the module
# docstring) - the archived module hardcoded segment="0", which happened to be right
# for this always-segment-0 project but is replaced here with the shared _identity()
# helper for consistency (and because "hardcode 0" is exactly the kind of assumption
# that broke Teapot elsewhere).
#
# CONTRATTO DI COMPATIBILITA' (verified against the frozen tree, week 2026-07-03 - the
# last week this project produced legacy output before the PREAGGREGATED migration):
# filenames `<legacy_id>_<week>_audit_<report>.csv`; smr-workflow/smr-rater-label/
# uqv2-quality-rater headers match the Churchill ones column-for-column (same generic
# audit/multi OLAP schema), values differ only in having real per-row confusion counts
# (tp/tn/fp/fn) and real precision/recall/f1 instead of Churchill's NULLs, and a real
# `queue_name` -> `workflow` (not the Churchill/Teapot "default_workflow" placeholder).
#
# KNOWN GAP, unrelated to this feature: the archived module's docstring names the
# source as a weekly "RTC ... WoW ... .xlsx" workbook, tab "Data" - still what the
# current DSL declares (module_config.sheet_name="Data",
# source_grains.contributor.file_pattern="RTC*WoW*.xlsx"). Checked against the LIVE raw
# tree (WE 2026.07.24 / WE 2026.07.31): the real filename is now
# "RTC V4 GS Results <asof> pastevalue.xlsx" (no "WoW" substring at all) and the real
# tab names are Process/QueueRef/GSC-SRT/GSCE/Correction List/Calculator/Termed/Top
# Disagreements/TopD-FF/Stats/Contributors/Contrib-BinAcc/FF-Label-only - no "Data" tab
# either. This is an apparent client-side export format change that predates and is
# orthogonal to this refactor, and affects the CLEAN PREAGGREGATED path identically (its
# declared "contributor" source_grains pattern/sheet don't match a real file today
# either - consistent with the frozen Export tree showing EMPTY output folders for this
# project's last two weeks). Kept as documented here (matching the still-declared DSL
# contract) rather than "fixed" against a guessed new format: not requested, and not
# safely inferable without the client's schema for the new export. Flagged to the user.

STONECOAL_PROJECT_ID = "a01TR00000Eb8KdYAJ-0"
STONECOAL_FILE_PATTERN = "RTC*WoW*.xlsx"
STONECOAL_SHEET_NAME = "Data"
STONECOAL_RATER_COLUMN = "contrib_id"
STONECOAL_AUDITOR_COLUMN = "auditor_id"
STONECOAL_WORKFLOW_COLUMN = "queue_name"
STONECOAL_TP, STONECOAL_FP, STONECOAL_TN, STONECOAL_FN = "mTP", "mFP", "mTN", "mFN"


def _stonecoal_filter_to_week(combined_df, weekdatestr):
    if combined_df.empty or "WC" not in combined_df.columns:
        return pd.DataFrame()
    wc = pd.to_datetime(combined_df["WC"], errors="coerce")
    we = wc + pd.Timedelta(days=6)
    target_week = pd.to_datetime(weekdatestr)
    return combined_df[we == target_week].copy()


def _stonecoal_prepare(weekdatestr):
    combined_df = _load_pattern(
        STONECOAL_PROJECT_ID, weekdatestr, STONECOAL_FILE_PATTERN, sheet_name=STONECOAL_SHEET_NAME
    )
    df = _stonecoal_filter_to_week(combined_df, weekdatestr)
    if df.empty:
        return df

    df[STONECOAL_RATER_COLUMN] = df[STONECOAL_RATER_COLUMN].astype(str)
    df[STONECOAL_AUDITOR_COLUMN] = df[STONECOAL_AUDITOR_COLUMN].astype(str)
    for col in (STONECOAL_TP, STONECOAL_FP, STONECOAL_TN, STONECOAL_FN):
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    return df


def _stonecoal_f1_precision_recall(tp, fp, fn):
    f1 = np.nan if (tp + fp + fn) == 0 else (2 * tp) / ((2 * tp) + fp + fn)
    precision = np.nan if (tp + fp) == 0 else tp / (tp + fp)
    recall = np.nan if (tp + fn) == 0 else tp / (tp + fn)
    return f1, precision, recall


def _stonecoal_rater_rollup(df):
    """One row per (workflow, rater) - the grain uqv2-quality-rater needs, reused as
    the input to the workflow-level rollup below."""
    rows = []
    for (workflow, rater_id), g in df.groupby([STONECOAL_WORKFLOW_COLUMN, STONECOAL_RATER_COLUMN]):
        tot_labels = len(g)
        tp = g[STONECOAL_TP].sum()
        fp = g[STONECOAL_FP].sum()
        tn = g[STONECOAL_TN].sum()
        fn = g[STONECOAL_FN].sum()
        correct_labels = tp + tn
        confusion_total = tp + fp + tn + fn
        f1, precision, recall = _stonecoal_f1_precision_recall(tp, fp, fn)
        rows.append({
            "workflow": workflow,
            "rater_id": rater_id,
            "auditor_count": g[STONECOAL_AUDITOR_COLUMN].nunique(),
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
            "has_confusion": bool((tp + fp + fn) > 0),
        })
    return pd.DataFrame(rows)


def _stonecoal_smr_workflow(weekdatestr, project_metadata):
    df = _stonecoal_prepare(weekdatestr)
    if df.empty:
        return None

    identity = _identity(project_metadata)
    target_goal = project_metadata.get("project_target")
    auditor_count_by_workflow = df.groupby(STONECOAL_WORKFLOW_COLUMN)[STONECOAL_AUDITOR_COLUMN].nunique()
    rater_rollup = _stonecoal_rater_rollup(df)

    workflow_rows = []
    for workflow, g in rater_rollup.groupby("workflow"):
        has_target = pd.notna(target_goal)
        above_target = g["rater_score"] >= target_goal
        above_target_f1 = g["rater_f1score"] >= target_goal

        workflow_rows.append({
            "week_ending": weekdatestr,
            "project_id": identity["legacy_id"],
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


def _stonecoal_smr_rater_label(weekdatestr, project_metadata):
    """No real label breakdown in the source - parent_label is a static "all_labels"
    bucket, so rater_label_* and rater_* are identical for every row (unchanged from
    the archived module)."""
    df = _stonecoal_prepare(weekdatestr)
    if df.empty:
        return None

    identity = _identity(project_metadata)
    rater_rollup = _stonecoal_rater_rollup(df)

    rows = []
    for _, r in rater_rollup.iterrows():
        rows.append({
            "week_ending": weekdatestr,
            "project_id": identity["legacy_id"],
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


def _stonecoal_uqv2_quality_rater(weekdatestr, project_metadata):
    df = _stonecoal_prepare(weekdatestr)
    if df.empty:
        return None

    identity = _identity(project_metadata)
    rater_rollup = _stonecoal_rater_rollup(df)

    rows = []
    for _, r in rater_rollup.iterrows():
        rows.append({
            "reporting_week": weekdatestr,
            "mercury_project_id": identity["mercury_project_id"],
            "segment": identity["segment"],
            "pipeline_project_id": identity["legacy_id"],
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


# ---------------------------------------------------------------------------
# Teapot segment 1 (a01TR00000hKP4qYAG-1) - smr-workflow ONLY
# ---------------------------------------------------------------------------
# Provenance: git show fc061d9:pipeline_lib/aggregate_transformers/mod_a01TR00000hKP4qYAGn1.py
# - the FIRST version of this module (commit "Add AGGREGATE reshape module for Page
# Quality Eval (a01TR00000hKP4qYAGn1)"), predating both its later rename/relocation to
# project_transformers (fec77c6) and the QL-cascade migration that gave the CURRENT
# module contributor/objective source_grains (be1d9f4). That first version's own
# docstring is explicit: "Produces ONLY smr-workflow: the source has no contributor/
# rater identity at all, so no rater-level reports (smr-rater-label /
# uqv2-quality-rater) and, as a consequence, this project never appears in CQR or in
# rater-level dashboards. That's a consequence of the data, not a gap." - confirmed
# against the frozen Export tree: c:\\dashboard\\OLAP_Export\\Export\\a01TR00000hKP4qYAGn1
# has ONLY *_smr-workflow.csv files, every week from 2026-04-03 through 2026-07-31,
# never a smr-rater-label or uqv2-quality-rater file. This is the full historical
# contract for this project, not a partial port.
#
# CONTRATTO DI COMPATIBILITA' (verified against the frozen tree, week 2026-07-31):
# filename `<legacy_id>_<week>_audit_smr-workflow.csv`, header identical to Churchill/
# Stonecoal's smr-workflow (same generic OLAP schema); rater_count/auditor_count are
# always 0 (no rater identity in the source) and raters_above_target/
# raters_above_target_f1 are always NA (not computable, never approximated as 0) -
# exactly as the archived module hardcoded them.
#
# Source: the same 3 weekly "Search_Component_Page_Quality_<market> - Audit Data
# ....xlsx" files the CURRENT clean PREAGGREGATED module
# (mod_a01TR00000hKP4qYAG-1_Teapot.py) reads for its "objective" QL level - re-globbed
# here independently (see the module docstring's "Source-pattern strategy") with the
# same "Overview" tab / auditor_organization=="facebook" filter / market-from-filename
# convention. Verified live (WE 2026.07.31, EN_IN file): sheet names and Overview
# column names ('auditor_organization','queue','batch_name','total_audits',
# 'audits_passed', ...) are UNCHANGED from the archived module - no drift here, unlike
# Stonecoal.

TEAPOT_PROJECT_ID = "a01TR00000hKP4qYAG-1"
TEAPOT_FILE_PATTERN = "*Audit Data*.xlsx"
TEAPOT_AUDITOR_ORG_KEEP = "facebook"
TEAPOT_OVERVIEW_SHEET = "overview"          # matched case/space-insensitive
TEAPOT_MARKET_PREFIX = "Search_Component_Page_Quality_"


def _teapot_norm(s):
    """Normalise for robust comparisons: collapse whitespace, strip, lowercase."""
    return re.sub(r"\s+", " ", str(s)).strip().lower()


def _teapot_resolve_overview_sheet(xls):
    """Robust tab identification: exact normalised match, then 'contains' fallback."""
    norm = {name: _teapot_norm(name) for name in xls.sheet_names}
    for name, n in norm.items():
        if n == TEAPOT_OVERVIEW_SHEET:
            return name
    for name, n in norm.items():
        if TEAPOT_OVERVIEW_SHEET in n:
            return name
    raise ValueError(f"No 'Overview' tab in {os.path.basename(str(xls.io))}; sheets={xls.sheet_names}")


def _teapot_read_overview(path):
    with pd.ExcelFile(path, engine="openpyxl") as xls:
        sheet = _teapot_resolve_overview_sheet(xls)
        df = pd.read_excel(xls, sheet_name=sheet, dtype=str, keep_default_na=False)
    df.columns = [_teapot_norm(c) for c in df.columns]
    return df


def _teapot_workflow_from_filename(path):
    """Market = the token between 'Search_Component_Page_Quality_' and the first
    space, '_' -> '-' (e.g. '...Quality_EN_IN - Audit Data ...' -> 'EN-IN')."""
    base = os.path.basename(path)
    m = re.search(re.escape(TEAPOT_MARKET_PREFIX) + r"(\S+)", base)
    if not m:
        raise ValueError(f"Cannot isolate market from filename: {base}")
    return m.group(1).replace("_", "-")


def _teapot_facebook_pass_rate(overview_df):
    for col in ("auditor_organization", "total_audits", "audits_passed"):
        if col not in overview_df.columns:
            raise ValueError(f"Column '{col}' missing from Overview tab")
    fb = overview_df[overview_df["auditor_organization"].map(_teapot_norm) == TEAPOT_AUDITOR_ORG_KEEP]
    if fb.empty:
        return None
    total = pd.to_numeric(fb["total_audits"], errors="coerce").sum()
    passed = pd.to_numeric(fb["audits_passed"], errors="coerce").sum()
    if not total or pd.isna(total):
        return None
    return {
        "total_audits": float(total),
        "audits_passed": float(passed),
        "pass_rate": float(passed) / float(total),
    }


def _teapot_smr_workflow(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    identity = _identity(project_metadata)
    target_goal = project_metadata.get("project_target")

    folder = _week_folder(project_id, weekdatestr)
    if not folder or not os.path.isdir(folder):
        return None

    rows = []
    for path in sorted(glob.glob(os.path.join(folder, TEAPOT_FILE_PATTERN))):
        try:
            stats = _teapot_facebook_pass_rate(_teapot_read_overview(path))
            workflow = _teapot_workflow_from_filename(path)
        except Exception as e:
            logger.warning("[LEGACY-SUPPORT] %s: skip file %s: %s", project_id, os.path.basename(path), e)
            continue
        if stats is None:
            logger.warning("[LEGACY-SUPPORT] %s: no facebook row in %s", project_id, os.path.basename(path))
            continue
        rows.append({
            "week_ending": weekdatestr,
            "project_id": identity["legacy_id"],
            "workflow": workflow,
            "rater_count": 0,
            "auditor_count": 0,
            "job_instances": stats["total_audits"],
            "audited_instances": stats["total_audits"],
            "audited_instances_f1": 0,
            "target_goal": target_goal,
            "raters_above_target": pd.NA,
            "raters_above_target_f1": pd.NA,
            "workflow_score": stats["pass_rate"],
            "workflow_f1score": np.nan,
            "workflow_precision": np.nan,
            "workflow_recall": np.nan,
        })

    if not rows:
        return None

    df = pd.DataFrame(rows)
    # project_score = mean of the workflow_score values present in this run (mirrors
    # the archived module's AVG-over-project convention).
    df["project_score"] = df["workflow_score"].mean()
    df["project_f1score"] = np.nan
    df["project_precision"] = np.nan
    df["project_recall"] = np.nan
    return df


# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------

_PROJECT_REPORTS = {
    "a01Hs00001q1a2uIAA-0": {
        "smr-workflow": _churchill_smr_workflow,
        "smr-rater-label": _churchill_smr_rater_label,
        "uqv2-quality-rater": _churchill_uqv2_quality_rater,
    },
    "a01Hs00001q1a2VIAQ-0": {
        "smr-workflow": _churchill_smr_workflow,
        "smr-rater-label": _churchill_smr_rater_label,
        "uqv2-quality-rater": _churchill_uqv2_quality_rater,
    },
    "a01Hs00001q1a2WIAQ-0": {
        "smr-workflow": _churchill_smr_workflow,
        "smr-rater-label": _churchill_smr_rater_label,
        "uqv2-quality-rater": _churchill_uqv2_quality_rater,
    },
    STONECOAL_PROJECT_ID: {
        "smr-workflow": _stonecoal_smr_workflow,
        "smr-rater-label": _stonecoal_smr_rater_label,
        "uqv2-quality-rater": _stonecoal_uqv2_quality_rater,
    },
    TEAPOT_PROJECT_ID: {
        "smr-workflow": _teapot_smr_workflow,
    },
}


def generate_legacy_reports(project_id: str, week_str, project_metadata: dict) -> dict:
    """Regenerate the smr-*/uqv2-quality-rater legacy CSV reports for one PREAGGREGATED
    (project, week), best-effort - the PREAGGREGATED counterpart of
    `legacy_support.generate_legacy_reports()`. See the module docstring for gating,
    coverage and the identity-column fix.

    No-op (result["status"] == "skipped") when: `LEGACY_EXPORT_ROOT_PATH` isn't
    configured, this project has no registered handler here (i.e. it isn't one of the
    5 covered projects), it has no (or a blank) `_legacy_id` cell, or no source files
    have landed yet this week for ANY of its reports. Never raises for those cases.
    Per-report errors (a bad/missing source file, a malformed sheet, ...) are caught
    individually (recorded as "error") so one broken report doesn't take down the
    others for the same item; callers should still wrap this call broadly (see the
    preaggregated_engine.py hook) since this is a best-effort bridge to a dashboard
    being retired, not a stage that may fail a PREAGGREGATED item.

    A generator function returns `None` for "no source files yet this week" (not
    written, not an error) or a DataFrame (possibly empty, still written) once source
    data exists - the same "not ready yet" vs "confirmed empty result" distinction
    `preaggregated_engine.py` itself makes for the clean QL levels.

    Returns a dict: {"status": "skipped"|"ok"|"error", "reason": str|None,
    "reports": {report_name: row_count | "error"}}.
    """
    result = {"status": "skipped", "reason": None, "reports": {}}

    if not cfg.LEGACY_EXPORT_ROOT_PATH:
        result["reason"] = "LEGACY_EXPORT_ROOT_PATH not configured"
        return result

    handlers = _PROJECT_REPORTS.get(project_id)
    if not handlers:
        result["reason"] = f"no legacy_support_preagg handler registered for {project_id}"
        return result

    legacy_id = legacy_support._legacy_id_for(project_id)
    if not legacy_id:
        result["reason"] = "no _legacy_id for this project (column absent/blank/project not found)"
        return result

    week_ts = pd.to_datetime(week_str, errors="coerce")
    if pd.isna(week_ts):
        result["status"] = "error"
        result["reason"] = f"invalid reporting week {week_str!r}"
        logger.warning("[LEGACY-SUPPORT] %s: %s", project_id, result["reason"])
        return result
    week_iso = week_ts.strftime("%Y-%m-%d")

    base = project_metadata.get("project_base")
    if not base:
        result["status"] = "error"
        result["reason"] = "project_base not defined"
        logger.warning("[LEGACY-SUPPORT] %s: %s", project_id, result["reason"])
        return result

    for report_name, generator_fn in handlers.items():
        try:
            report_df = generator_fn(week_iso, project_metadata)
        except Exception as e:
            logger.warning(
                "[LEGACY-SUPPORT] preaggregated report %s failed for %s / %s: %s",
                report_name, project_id, week_iso, e,
            )
            result["reports"][report_name] = "error"
            continue

        if report_df is None:
            # No source files yet this week for this specific report - not an error,
            # just not ready.
            continue

        legacy_support.write_report_csv(report_df, legacy_id, week_iso, base, report_name)
        result["reports"][report_name] = len(report_df)

    if not result["reports"]:
        result["reason"] = f"no source files yet for {project_id} / {week_iso}"
        return result

    result["status"] = "ok" if any(v != "error" for v in result["reports"].values()) else "error"
    return result
