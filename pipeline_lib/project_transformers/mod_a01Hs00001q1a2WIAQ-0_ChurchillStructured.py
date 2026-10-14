"""AGGREGATE reshape module for Crawling Structured Description (a01Hs00001q1a2WIAQ).

Same source family as mod_a01Hs00001q1a2VIAQ.py (Crawling Correctness-Media) and
mod_a01Hs00001q1a2uIAA.py (Crawling Correctness-Price and Availability): pre-aggregated
double-review agreement stats produced externally, not per-job granular data. This
module declares two `source_grains` in the DSL, each handed to `generate_report` as its
own already-filtered `combined_df` (no re-globbing needed here - see the note at the
bottom of each function):

  - "contributor": structured_description_appen_rater_stats_prod_daily_*.csv - one row
    per (day, reviewer_id), with total_jobs_reviewed/double_reviews and 3
    "question_<name>_agreement" columns (a 0-1 double-review agreement rate per question).
  - "project": annotation_structured_description_rater_stats_last_7_days_*.csv with
    `file_select: "latest"` (2026-10, FOB-572) - the AUDIT-based rolling export, one file
    per day; the engine hands this module only the lexicographically last one of the week
    (the week-ending/Friday-dated file, whose 7-day window IS the reporting week). Unlike
    the other two Churchill feeds (consensus/double-review is their client-approved
    methodology, so their overall_stats_prod_weekly file is correct), Structured
    Description's client methodology is the audit score: the reported Effectiveness
    Score comes from this file's "all" row - per-annotator rows plus a final
    Annotator ID = "all" row the client already weighted the way they want. Per the
    requesting team, the "all" row is reported VERBATIM (its Fraction columns are NOT
    recomputable from its Count columns - e.g. "Fraction: all correct" 0.8288 vs
    Count all correct / Count with audit = 0.685 on the 2026-10-09 file - the weighting
    lives only in the fractions), and the individual annotator rows are deliberately NOT
    aggregated nor used for the contributor grain, which stays on the double-review
    daily files above. The previous "project" source
    (structured_description_appen_overall_stats_prod_weekly_*.csv, double-review
    consensus - see git history) was replaced because its scores can never match the
    required audit-based Effectiveness Score.

The "objective"/"workflow" QL levels are never declared source grains here - they are
derived in cascade from the "contributor" grain. This module opts into the engine's
CASCADE_LEVELS_HANDLED protocol for both (see the constant below): the derivation is
still the engine's own rollup, but through
`preaggregated_engine.rollup_with_job_fallback()`, because this project's base is
"multi" and the generic rollup's metric rule for that base (accuracy =
weight_correct/weight_total, NO job-based fallback - the exact level_*.sql rule) would
leave score/accuracy NULL at every derived level: this source carries job counts only,
never weight counters (labels_total/labels_correct ARE reconstructed, see below, but
the multi rule divides weight_*, which stay NA). `smr-workflow` / `smr-rater-label` / `uqv2-quality-rater`
(the pre-QL legacy levels) are gone with no replacement; `smr-rater-label` in
particular is retired without a successor level.

Limits inherent to the DOUBLE-REVIEW source (the contributor grain; the project grain's
figures now come verbatim from the audit file's "all" row - see _generate_project):
  - No job-id column: a real distinct-job count is not available, so `jobs_distinct`
    stays NA rather than being approximated by a review-instance count.
  - No confusion matrix: tp/fp/tn/fn, labels_exact/labels_relative and weight_* stay NA;
    the only derivable figures are a job-grain "accuracy" == score, computed as the
    jobs-weighted mean of the question agreement rates, and - reconstructed the same
    way (2026-09) - `labels_total`/`labels_correct`, treating each question on a
    double-reviewed job as one label (see `_label_counters`). precision/recall/f1/
    exact_agreement/relative_agreement need a confusion matrix or exact/relative label
    counters this source does not have, so they stay NA.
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

# Double-review agreement columns of the DAILY rater_stats source (contributor grain
# only, since the project grain moved to the audit file - FOB-572).
QUESTION_AGREEMENT_COLUMNS = [
    "question_right_product_page_agreement",
    "question_title_agreement",
    "question_description_agreement",
]

# Audit-based last_7_days source (project/project_label grains, FOB-572). One row per
# annotator plus the final Annotator ID = "all" row, which is the ONLY row this module
# reads: the client pre-weighted its Fraction columns (they are not recomputable from
# the Count columns), so fractions are reported verbatim and the counts are carried as
# the label correct/total counters the WBR team asked for. The
# "... description correct (deprecated)" column pair is deliberately excluded.
AUDIT_ANNOTATOR_ID_COLUMN = "Annotator ID"
AUDIT_ALL_ROW_ID = "all"
AUDIT_JOBS_COLUMN = "Count: with audit"
AUDIT_ALL_CORRECT_COUNT_COLUMN = "Count: all correct"
AUDIT_ALL_CORRECT_FRACTION_COLUMN = "Fraction: all correct"
# label name -> (correct-count column, client-weighted fraction column)
AUDIT_QUESTION_COLUMNS = {
    "url_classification": ("Count: URL classification correct", "Fraction: URL classification correct"),
    "title": ("Count: title correct", "Fraction: title correct"),
    "main_description": ("Count: main-description correct", "Fraction: main-description correct"),
    "additional_description": ("Count: additional-description correct", "Fraction: additional-description correct"),
}


def _audit_all_row(combined_df):
    """The "all" row of the (single, file_select="latest") audit file - last one wins on
    the rare chance of a duplicate. Its absence fails the item LOUDLY (ValueError caught
    by the engine, item marked failed): returning an empty frame instead would let
    build_ladder() silently roll ql-project up from the double-review workflow level,
    reporting exactly the consensus number this grain exists to replace."""
    ids = combined_df[AUDIT_ANNOTATOR_ID_COLUMN].astype(str).str.strip().str.lower()
    all_rows = combined_df[ids == AUDIT_ALL_ROW_ID]
    if all_rows.empty:
        raise ValueError(
            f"No '{AUDIT_ALL_ROW_ID}' row in the audit last_7_days file - the project-level "
            "Effectiveness Score cannot be derived (FOB-572)"
        )
    return all_rows.iloc[-1]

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


def _label_counters(row_like, jobs_total):
    """(labels_total, labels_correct) reconstructed the same way `jobs_correct` is (2026-09).

    Every question answered on a double-reviewed job is one "label": each
    `question_<name>_agreement` rate is a per-label accuracy over the SAME denominator
    (double_reviews), so labels_total = double_reviews x number of questions that carry
    an agreement rate, and labels_correct = sum over those questions of
    (agreement x double_reviews), rounded. These are derived counts, not raw ones - the
    source has no per-question counters - and with every question present
    labels_correct / labels_total == score exactly (the unweighted question mean).
    `weight_total`/`weight_correct` deliberately stay NA: populating them would make the
    engine's base-"multi" rule (weight_correct/weight_total) kick in and silently replace
    the documented job-based score at the rolled-up levels; labels_* only feed
    exact/relative agreement (NA here, no labels_exact/labels_relative) and the
    additive counters consumers can sum."""
    values = pd.to_numeric(
        pd.Series({c: row_like[c] for c in QUESTION_AGREEMENT_COLUMNS}), errors="coerce"
    ).dropna()
    jobs_total = pd.to_numeric(jobs_total, errors="coerce")
    if values.empty or pd.isna(jobs_total):
        return np.nan, np.nan
    labels_total = round(len(values) * float(jobs_total))
    labels_correct = round(float(values.sum()) * float(jobs_total))
    return labels_total, labels_correct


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
    # Per-objective market lookup (cache B, keyed by objective_id), same pattern as
    # transform_rawdata.apply_objective_mapping on the granular path. An objective that
    # doesn't resolve (UNMAPPED, or simply absent from the map) leaves market as NA
    # below - never the literal "UNMAPPED" string, matching what the granular path
    # writes (pandas .map() misses -> NaN -> pd.NA on the string dtype).
    objective_to_market = objective_cache.lookup_market_objectives(project_id)  # {obj_id: market}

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
        labels_total, labels_correct = _label_counters(r, jobs_total)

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
            # Reconstructed from the question agreement rates (one label per question
            # per double-reviewed job) - see _label_counters(). weight_* stay NA on
            # purpose (same docstring).
            "labels_total": labels_total,
            "labels_correct": labels_correct,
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
    """combined_df is already scoped to this level's declared source grain by the
    aggregate engine: the single week-ending-dated audit last_7_days file (FOB-572,
    `file_select: "latest"` - its rolling 7-day window IS the reporting week). Only its
    "all" row is used, verbatim (see the module docstring and _audit_all_row): score ==
    accuracy is the client-weighted "Fraction: all correct", jobs_total/jobs_correct are
    the REAL audit counts, and labels_total/labels_correct the per-question count sums.
    Two inherent mismatches, both intentional: jobs_correct/jobs_total != score (the
    client's weighting lives only in the fraction), and this level's audit-based figures
    differ from the double-review contributor/objective/workflow levels above it.
    Cross-segment rollup is not needed here: this project has exactly one segment, so
    the "all" row's own totals ARE the ql-project row - segments_distinct is fixed
    at 1 rather than derived by the QL engine from sibling-segment fact tables (there are
    none - this project has no eval parquet at all)."""
    if combined_df.empty:
        return pd.DataFrame(columns=PROJECT_COLUMNS)

    row = _audit_all_row(combined_df)
    score = pd.to_numeric(row.get(AUDIT_ALL_CORRECT_FRACTION_COLUMN), errors="coerce")
    score = float(score) if pd.notna(score) else np.nan
    jobs_total = pd.to_numeric(row.get(AUDIT_JOBS_COLUMN), errors="coerce")
    jobs_correct = pd.to_numeric(row.get(AUDIT_ALL_CORRECT_COUNT_COLUMN), errors="coerce")

    # The label correct/total counts the WBR team asked for: sum of the per-question
    # correct counts over (questions x audited jobs). The per-question effective
    # denominators can be slightly lower than "Count: with audit" (the fractions imply
    # e.g. 2384 vs 2388 - not every audit covers every question), so these counters are
    # a close additive approximation; the Fraction columns stay the authoritative scores.
    question_counts = pd.to_numeric(
        pd.Series({label: row.get(count_col) for label, (count_col, _) in AUDIT_QUESTION_COLUMNS.items()}),
        errors="coerce",
    ).dropna()
    if question_counts.empty or pd.isna(jobs_total):
        labels_total, labels_correct = np.nan, np.nan
    else:
        labels_total = round(len(question_counts) * float(jobs_total))
        labels_correct = round(float(question_counts.sum()))

    result = {
        "mercury_project_id": project_metadata["mercury_project_id"],
        "reporting_week": weekdatestr,
        "segments_distinct": 1,
        # The audit file does list individual annotators, but per the requesting team
        # only its "all" row is consumed (the individual lines are explicitly not used),
        # so rater-derived figures keep coming from the "contributor" grain alone.
        "contributors_active": pd.NA,
        "jobs_distinct": pd.NA,
        "auditors_distinct": pd.NA,
        "audit_queues_distinct": pd.NA,
        "rating_queues_distinct": pd.NA,
        "objectives_distinct": pd.NA,
        "labels_total": labels_total,
        "labels_correct": labels_correct,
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
        # Not computable from this source: the "all" row is a single project-wide total
        # with no per-objective breakdown.
        # preaggregated_engine.build_ladder() backfills these 4 columns from the
        # cascaded "workflow" level (which stays double-review-based - acceptable, since
        # the target panel is about rater counts vs target, not the headline score).
        "project_objective_target": pd.NA,
        "raters_above_target": pd.NA,
        "raters_evaluated": pd.NA,
        "pct_raters_above_target": pd.NA,
        "pipeline_base": project_metadata.get("project_base"),
        "pipeline_metric": project_metadata.get("project_metric"),
    }
    return pd.DataFrame([result]).reindex(columns=PROJECT_COLUMNS)


# ---------------------------------------------------------------------------------------
# Label ladder (cfg.QL_LABEL_LEVELS, 2026-09): each "question" IS a label. The daily
# rater_stats carry one double-review agreement rate per (rater, question) -
# "contributor_label" - and the audit last_7_days file's "all" row one audit fraction per
# question (FOB-572) - "project_label" (same files as "contributor"/"project"; the DSL's
# source_grains must list them with the same file_pattern, project_label with
# file_select "latest" too). The engine rolls "objective_label"/"workflow_label" up
# generically from contributor_label. Label-ladder rules: jobs_* always NA, no target
# panel, score label-based. On the contributor chain weight_* == labels_* (every question
# weighs 1), so the engine's base-"multi" rule (weight_correct/weight_total) works
# natively at the rolled-up levels - no job fallback needed. NOTE: the two label sources
# use different question sets AND different label names (double-review:
# right_product_page/title/description vs audit: url_classification/title/
# main_description/additional_description incl. the extra question) - ql-project-label is
# audit-based by requirement and will not line up label-for-label with
# ql-contributor-label/ql-objective-label/ql-workflow-label.
# ---------------------------------------------------------------------------------------

def _label_name(question_column):
    """'question_price_info_agreement' -> 'price_info'."""
    name = question_column
    if name.startswith("question_"):
        name = name[len("question_"):]
    if name.endswith("_agreement"):
        name = name[: -len("_agreement")]
    return name


def _label_rows(row_like, jobs_total):
    """One dict per question with an agreement rate on `row_like`: the reconstructed
    per-label counters (labels_total = double_reviews, labels_correct = round(agreement x
    double_reviews), weight_* identical) plus score == accuracy == the agreement rate
    itself (the source truth; the counters are its integer reconstruction)."""
    jobs_total = pd.to_numeric(jobs_total, errors="coerce")
    rows = []
    for col in QUESTION_AGREEMENT_COLUMNS:
        rate = pd.to_numeric(row_like.get(col), errors="coerce")
        if pd.isna(rate) or pd.isna(jobs_total):
            continue
        labels_total = round(float(jobs_total))
        labels_correct = round(float(rate) * float(jobs_total))
        rows.append({
            "label": _label_name(col),
            "labels_total": labels_total,
            "labels_correct": labels_correct,
            "weight_total": labels_total,
            "weight_correct": labels_correct,
            "score": float(rate),
            "accuracy": float(rate),
        })
    return rows


def _generate_contributor_label(combined_df, weekdatestr, project_metadata):
    """ql-contributor-label: one row per (rater, question). Same source and the same
    weekly aggregation as _generate_contributor (jobs-weighted mean of the daily rates);
    objective/market resolved per rater exactly the same way."""
    columns = list(preaggregated_engine.LEVEL_COLUMN_ORDER["contributor_label"])
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    rater_stats_agg = _aggregate_rater_stats(combined_df)
    if rater_stats_agg.empty:
        return pd.DataFrame(columns=columns)

    resolver = objective_cache.get_resolver(project_id)
    objective_to_market = objective_cache.lookup_market_objectives(project_id)

    rows = []
    for _, r in rater_stats_agg.iterrows():
        rater_id = str(r["reviewer_id"])
        obj_id, obj_name, _rule = resolver.resolve(rater_id, rating_queue_name=None)
        for lr in _label_rows(r, r["double_reviews"]):
            row = dict(identity)
            row.update({
                "rater_id": rater_id,
                "project_objective_id": obj_id,
                "project_objective_name": obj_name,
                "market": objective_to_market.get(obj_id, pd.NA),
                "market_overridden": False,
                "jobs_distinct": pd.NA,
                "auditors_distinct": pd.NA,
                "audit_queues_distinct": pd.NA,
                "rating_queues_distinct": pd.NA,
                "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
                "labels_exact": pd.NA,
                "labels_relative": pd.NA,
                "jobs_total": pd.NA,
                "jobs_correct": pd.NA,
                "precision": pd.NA,
                "recall": pd.NA,
                "f1": pd.NA,
                "exact_agreement": pd.NA,
                "relative_agreement": pd.NA,
            })
            row.update(lr)
            rows.append(row)

    return pd.DataFrame(rows).reindex(columns=columns)


def _generate_project_label(combined_df, weekdatestr, project_metadata):
    """ql-project-label: one row per audit question from the "all" row of the
    week-ending audit last_7_days file (FOB-572; same row _generate_project uses).
    score == accuracy is the client-weighted per-question Fraction, VERBATIM;
    labels_correct is the question's real correct count and labels_total the "Count:
    with audit" denominator (close approximation - see _generate_project; the fraction
    stays authoritative, so labels_correct/labels_total may differ slightly from score).
    weight_* == labels_* as on the contributor label chain. Single-segment project, so
    segments_distinct is the literal 1 - the same guard that lets ql-project be written
    here applies to ql-project-label."""
    columns = list(preaggregated_engine.LEVEL_COLUMN_ORDER["project_label"])
    if combined_df.empty:
        return pd.DataFrame(columns=columns)

    row = _audit_all_row(combined_df)
    jobs_total = pd.to_numeric(row.get(AUDIT_JOBS_COLUMN), errors="coerce")
    label_rows = []
    for label, (count_col, fraction_col) in AUDIT_QUESTION_COLUMNS.items():
        fraction = pd.to_numeric(row.get(fraction_col), errors="coerce")
        correct = pd.to_numeric(row.get(count_col), errors="coerce")
        if pd.isna(fraction) and pd.isna(correct):
            continue
        labels_total = round(float(jobs_total)) if pd.notna(jobs_total) else np.nan
        labels_correct = round(float(correct)) if pd.notna(correct) else np.nan
        label_rows.append({
            "label": label,
            "labels_total": labels_total,
            "labels_correct": labels_correct,
            "weight_total": labels_total,
            "weight_correct": labels_correct,
            "score": float(fraction) if pd.notna(fraction) else np.nan,
            "accuracy": float(fraction) if pd.notna(fraction) else np.nan,
        })

    rows = []
    for lr in label_rows:
        result = {
            "mercury_project_id": project_metadata["mercury_project_id"],
            "reporting_week": weekdatestr,
            "segments_distinct": 1,
            "contributors_active": pd.NA,
            "jobs_distinct": pd.NA,
            "auditors_distinct": pd.NA,
            "audit_queues_distinct": pd.NA,
            "rating_queues_distinct": pd.NA,
            "objectives_distinct": pd.NA,
            "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
            "labels_exact": pd.NA,
            "labels_relative": pd.NA,
            "jobs_total": pd.NA,
            "jobs_correct": pd.NA,
            "precision": pd.NA,
            "recall": pd.NA,
            "f1": pd.NA,
            "exact_agreement": pd.NA,
            "relative_agreement": pd.NA,
            "pipeline_base": project_metadata.get("project_base"),
            "pipeline_metric": project_metadata.get("project_metric"),
        }
        result.update(lr)
        rows.append(result)
    return pd.DataFrame(rows).reindex(columns=columns)


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "contributor":
        return _generate_contributor(combined_df, weekdatestr, project_metadata)
    if level == "project":
        return _generate_project(combined_df, weekdatestr, project_metadata)
    if level == "contributor_label":
        return _generate_contributor_label(combined_df, weekdatestr, project_metadata)
    if level == "project_label":
        return _generate_project_label(combined_df, weekdatestr, project_metadata)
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
        f"{project_metadata.get('project_id')}; only 'contributor'/'project' and their "
        "label twins 'contributor_label'/'project_label' are source grains here - "
        "'objective'/'workflow' are engine-derived (see CASCADE_LEVELS_HANDLED above), "
        "'objective_label'/'workflow_label' by the engine's generic label-chain rollup."
    )
