"""AGGREGATE reshape module for Crawling Correctness-Media (a01Hs00001q1a2VIAQ).

Same source family as mod_a01Hs00001q1a2WIAQ.py (Crawling Structured Description) and
mod_a01Hs00001q1a2uIAA.py (Crawling Correctness-Price and Availability): pre-aggregated
double-review agreement stats produced externally, not per-job granular data. This
module declares two `source_grains` in the DSL, each handed to `generate_report` as its
own already-filtered `combined_df` (no re-globbing needed here - see the note at the
bottom of each function):

  - "contributor": media_appen_rater_stats_prod_daily_*.csv - one row per (day,
    reviewer_id), with total_jobs_reviewed/double_reviews and 9
    "question_<name>_agreement" columns (a 0-1 double-review agreement rate per question).
  - "project": media_appen_overall_stats_prod_weekly_*.csv (WEEKLY, not daily - the
    weekly file is already the correctly reviews-weighted total for the closed week) -
    one row of project-wide totals with the same 9 question_*_agreement columns plus
    total_reviews/double_reviews.

The "objective"/"workflow" QL levels are never declared source grains here - they are
derived in cascade from the "contributor" grain. This module opts into the engine's
CASCADE_LEVELS_HANDLED protocol for both (see the constant below): the derivation is
still the engine's own rollup, but through
`preaggregated_engine.rollup_with_job_fallback()`, because this project's base is
"multi" and the generic rollup's metric rule for that base (accuracy =
weight_correct/weight_total, NO job-based fallback - the exact level_*.sql rule) would
leave score/accuracy NULL at every derived level: this source carries job counts only,
never label/weight counters. `smr-workflow` / `smr-rater-label` / `uqv2-quality-rater`
(the pre-QL legacy levels) are gone with no replacement; `smr-rater-label` in
particular is retired without a successor level.

Limits inherent to this source (documented inline where each field is computed):
  - No job-id column: a real distinct-job count is not available, so `jobs_distinct`
    stays NA rather than being approximated by a review-instance count.
  - No confusion matrix and no per-label breakdown: tp/fp/tn/fn and labels_* stay NA;
    the only derivable figure is a job-grain "accuracy" == score, computed as the
    jobs-weighted mean of the question agreement rates (precision/recall/f1/
    exact_agreement/relative_agreement need a confusion matrix or label-level data this
    source does not have, so they stay NA too).
  - No queue signal in the data: `project_objective_id`/`project_objective_name` are
    resolved per rater via `objective_cache`'s waterfall with `rating_queue_name=None`
    (so the resolution rule is the project's `single_objective` shortcut or the rater's
    `contributor` (CTA assignment) rule - never `queue`). `market` is then derived from
    the resolved objective via the 1:1 market<->objective cache (cache B), same inverse-
    lookup pattern as `transform_rawdata.apply_objective_mapping` on the granular path;
    it stays NA when the objective doesn't resolve (UNMAPPED).
"""

import numpy as np
import pandas as pd

import pipeline_lib.lookups.objective_cache as objective_cache
import pipeline_lib.preaggregated_engine as preaggregated_engine

# Opt-in to the engine's CASCADE_LEVELS_HANDLED protocol (see the module docstring
# above and preaggregated_engine's): "objective" and "workflow" stay engine-derived,
# but via rollup_with_job_fallback() so the metric panel doesn't come out NULL on this
# job-grain-only, base-"multi" source. generate_report() receives the finest
# already-produced ladder DataFrame for these levels, not raw source data.
CASCADE_LEVELS_HANDLED = frozenset({"objective", "workflow"})

# Shared between overall_stats (project grain) and rater_stats (contributor grain).
QUESTION_AGREEMENT_COLUMNS = [
    "question_right_product_page_agreement",
    "question_main_image_by_content_agreement",
    "question_main_image_by_url_agreement",
    "question_media_count_agreement",
    "question_media_by_content_agreement",
    "question_media_by_url_agreement",
    "question_images_by_content_agreement",
    "question_videos_when_present_agreement",
    "question_has_main_agreement",
]

# Exact output column order for each QL level - must match
# pipeline_lib/sql/levels/level_contributor.sql and level_project.sql column-for-column
# (project_name/segment_name are injected centrally by ql_sync.write_ql_table, never
# emitted here).
CONTRIBUTOR_COLUMNS = [
    "mercury_project_id", "segment", "pipeline_project_id", "reporting_week", "rater_id",
    "project_objective_id", "project_objective_name", "market", "market_overridden",
    "jobs_distinct", "auditors_distinct", "audit_queues_distinct", "rating_queues_distinct",
    "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
    "weight_total", "weight_correct", "jobs_total", "jobs_correct",
    "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
    "project_objective_target", "is_above_target",
    "pipeline_base", "pipeline_metric",
]

PROJECT_COLUMNS = [
    "mercury_project_id", "reporting_week",
    "segments_distinct", "contributors_active", "jobs_distinct", "auditors_distinct",
    "audit_queues_distinct", "rating_queues_distinct", "objectives_distinct",
    "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
    "weight_total", "weight_correct", "jobs_total", "jobs_correct",
    "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
    "project_objective_target", "raters_above_target", "raters_evaluated",
    "pct_raters_above_target",
    "pipeline_base", "pipeline_metric",
]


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


def _mean_of_questions(row_like):
    """Unweighted mean of the QUESTION_AGREEMENT_COLUMNS values on a single row/Series -
    there is only one shared denominator (double_reviews) across questions, so a plain
    mean is exact, not an approximation."""
    values = pd.to_numeric(
        pd.Series({c: row_like[c] for c in QUESTION_AGREEMENT_COLUMNS}), errors="coerce"
    )
    return float(values.mean()) if values.notna().any() else float("nan")


def _aggregate_rater_stats(daily_df):
    """daily rater_stats has no weekly counterpart, so per reviewer: sum the daily
    review counts and take a jobs-weighted average of each day's agreement rate per
    question."""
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


def _identity_columns(weekdatestr, project_metadata):
    return {
        "mercury_project_id": project_metadata["mercury_project_id"],
        "segment": str(project_metadata["pipeline_segment"]),
        "pipeline_project_id": project_metadata["project_id"],
        "reporting_week": weekdatestr,
        "pipeline_base": project_metadata.get("project_base"),
        "pipeline_metric": project_metadata.get("project_metric"),
    }


def _generate_contributor(combined_df, weekdatestr, project_metadata):
    """combined_df is already scoped to this level's declared source grain (the daily
    rater_stats files for the reporting week) by the aggregate engine - no re-globbing
    needed, unlike the legacy Teapot AGGREGATE module."""
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    rater_stats_agg = _aggregate_rater_stats(combined_df)
    if rater_stats_agg.empty:
        return pd.DataFrame(columns=CONTRIBUTOR_COLUMNS)

    resolver = objective_cache.get_resolver(project_id)
    targets = objective_cache.lookup_objective_targets(project_id)
    # objective<->market is 1:1 (cache B); build the inverse lookup once per file, same
    # pattern as transform_rawdata.apply_objective_mapping on the granular path. An
    # objective that doesn't resolve (UNMAPPED, or simply absent from the map) leaves
    # market as NA below - never the literal "UNMAPPED" string, matching what the
    # granular path writes (pandas .map() misses -> NaN -> pd.NA on the string dtype).
    b_map = objective_cache.lookup_market_objectives(project_id)  # {MARKET: (obj_id, obj_name)}
    objective_to_market = {v[0]: m for m, v in b_map.items()}

    rows = []
    for _, r in rater_stats_agg.iterrows():
        rater_id = str(r["reviewer_id"])
        # jobs_total: double_reviews is the real denominator behind the agreement rate
        # (a job only has an "agreement" once a second reviewer has looked at it) -
        # total_jobs_reviewed is a larger, looser count that includes single-reviewed
        # jobs and is not the basis for `score` below.
        jobs_total = r["double_reviews"]
        score = _mean_of_questions(r)
        jobs_correct = (
            round(score * jobs_total) if pd.notna(score) and pd.notna(jobs_total) else np.nan
        )

        # No market/queue signal in this source - rating_queue_name=None routes the
        # waterfall straight to the project's single_objective shortcut or the rater's
        # CTA-assignment ("contributor") rule.
        obj_id, obj_name, _rule = resolver.resolve(rater_id, rating_queue_name=None)
        target = targets.get(obj_id)
        is_above_target = (
            score >= target if target is not None and pd.notna(score) else pd.NA
        )

        row = dict(identity)
        row.update({
            "rater_id": rater_id,
            "project_objective_id": obj_id,
            "project_objective_name": obj_name,
            "market": objective_to_market.get(obj_id, pd.NA),
            "market_overridden": False,
            # No job-id column in this source (only aggregate daily review counts) - a
            # real distinct-job count is not computable, so this stays NA rather than
            # being approximated by total_jobs_reviewed (which can double-count a job
            # reviewed again on a later day).
            "jobs_distinct": pd.NA,
            "auditors_distinct": pd.NA,
            "audit_queues_distinct": pd.NA,
            "rating_queues_distinct": pd.NA,
            "labels_total": pd.NA,
            "labels_correct": pd.NA,
            "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
            "labels_exact": pd.NA,
            "labels_relative": pd.NA,
            "weight_total": pd.NA,
            "weight_correct": pd.NA,
            "jobs_total": jobs_total,
            "jobs_correct": jobs_correct,
            # This source has no confusion matrix and no separate job-grain pass/fail -
            # score == accuracy is exactly the jobs-weighted mean of the question
            # agreement rates; precision/recall/f1/exact_agreement/relative_agreement
            # are simply not computable from it (NA, not 0).
            "score": score,
            "accuracy": score,
            "precision": pd.NA,
            "recall": pd.NA,
            "f1": pd.NA,
            "exact_agreement": pd.NA,
            "relative_agreement": pd.NA,
            "project_objective_target": target if target is not None else pd.NA,
            "is_above_target": is_above_target,
        })
        rows.append(row)

    return pd.DataFrame(rows).reindex(columns=CONTRIBUTOR_COLUMNS)


def _generate_project(combined_df, weekdatestr, project_metadata):
    """combined_df is already scoped to this level's declared source grain (the WEEKLY
    overall_stats file for the reporting week, chosen over the daily files because it is
    already the correctly reviews-weighted project total) by the aggregate engine.
    Cross-segment rollup is not needed here: this project has exactly one segment, so
    the weekly file's own totals ARE the ql-project row - segments_distinct is fixed
    at 1 rather than derived by the QL engine from sibling-segment fact tables (there are
    none - this project has no eval parquet at all)."""
    if combined_df.empty:
        return pd.DataFrame(columns=PROJECT_COLUMNS)

    # Normally exactly one row; iloc[-1] mirrors the legacy weekly-file precedence
    # (last row wins on the rare chance of a duplicate/rerun weekly file).
    row = combined_df.iloc[-1]
    score = _mean_of_questions(row)
    jobs_total = pd.to_numeric(row.get("double_reviews"), errors="coerce")
    jobs_correct = (
        round(score * jobs_total) if pd.notna(score) and pd.notna(jobs_total) else np.nan
    )

    result = {
        "mercury_project_id": project_metadata["mercury_project_id"],
        "reporting_week": weekdatestr,
        "segments_distinct": 1,
        # Not present in this pre-aggregated weekly total; only the "contributor" grain
        # exposes rater identities.
        "contributors_active": pd.NA,
        "jobs_distinct": pd.NA,
        "auditors_distinct": pd.NA,
        "audit_queues_distinct": pd.NA,
        "rating_queues_distinct": pd.NA,
        "objectives_distinct": pd.NA,
        "labels_total": pd.NA,
        "labels_correct": pd.NA,
        "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
        "labels_exact": pd.NA,
        "labels_relative": pd.NA,
        "weight_total": pd.NA,
        "weight_correct": pd.NA,
        "jobs_total": jobs_total,
        "jobs_correct": jobs_correct,
        "score": score,
        "accuracy": score,
        "precision": pd.NA,
        "recall": pd.NA,
        "f1": pd.NA,
        "exact_agreement": pd.NA,
        "relative_agreement": pd.NA,
        # Not computable from this source: the weekly overall_stats file is a single
        # project-wide total with no per-objective or per-rater breakdown at all.
        # preaggregated_engine.build_ladder() backfills these 4 columns from the
        # cascaded "workflow" level (numerically equivalent for a single-segment
        # project, which is the only case this module ever writes ql-project for).
        "project_objective_target": pd.NA,
        "raters_above_target": pd.NA,
        "raters_evaluated": pd.NA,
        "pct_raters_above_target": pd.NA,
        "pipeline_base": project_metadata.get("project_base"),
        "pipeline_metric": project_metadata.get("project_metric"),
    }
    return pd.DataFrame([result]).reindex(columns=PROJECT_COLUMNS)


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "contributor":
        return _generate_contributor(combined_df, weekdatestr, project_metadata)
    if level == "project":
        return _generate_project(combined_df, weekdatestr, project_metadata)
    if level in CASCADE_LEVELS_HANDLED:
        # Cascade call, not a declared source grain: combined_df is the finest
        # already-produced ladder DataFrame (build_ladder walks the levels in order,
        # so it's the "contributor" rows when deriving "objective" and the just-derived
        # "objective" rows when deriving "workflow"). Raising here would make the
        # engine fall back to the generic _rollup() - i.e. back to the NULL panel.
        from_level = "contributor" if level == "objective" else "objective"
        return preaggregated_engine.rollup_with_job_fallback(
            combined_df, from_level, level, project_metadata
        )
    raise NotImplementedError(
        f"AGGREGATE level '{level}' is not produced by this module for "
        f"{project_metadata.get('project_id')}; only 'contributor' and 'project' are "
        "source grains here - 'objective'/'workflow' are engine-derived (see "
        "CASCADE_LEVELS_HANDLED above)."
    )
