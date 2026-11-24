"""AGGREGATE reshape module for Crawling Correctness-Media (a01Hs00001q1a2VIAQ).

Same source family as mod_a01Hs00001q1a2WIAQ.py (Crawling Structured Description) and
mod_a01Hs00001q1a2uIAA.py (Crawling Correctness-Price and Availability): pre-aggregated
double-review agreement stats produced externally, not per-job granular data. This
module declares two `source_grains` in the DSL, each handed to `generate_report` as its
own already-filtered `combined_df` (no re-globbing needed here - see the note at the
bottom of each function):

  - "contributor": media_appen_rater_stats_prod_daily_*.csv - one row per (day,
    reviewer_id), with total_jobs_reviewed/double_reviews_under_12_hours and 9
    "question_<name>_agreement" columns (a 0-1 double-review agreement rate per question;
    the two "by_url" ones are excluded since 2026-11-18, see EXCLUDED_QUESTION_COLUMNS).
  - "project": media_appen_overall_stats_prod_weekly_*.csv (WEEKLY, not daily - the
    weekly file is already the correctly reviews-weighted total for the closed week) -
    one row of project-wide totals with the same 9 question_*_agreement columns plus
    total_reviews/double_reviews_under_12_hours.

The "objective"/"workflow" QL levels (and their label twins, and stream) take their
MEASURES from the weekly overall_stats file, not from the raters: single-market project
(EN-PH expected), so the DSL key module_config.project_measures_verbatim overlays the declared "project" /
"project_label" figures onto them; only identity, contributors_active and the target
panel come from the rater rollup. If a week has >1 market (or UNMAPPED raters) the
overlay is skipped with a warning and the rollup below stays - an anomaly, not the
intended state. That rollup is still built first: they are never declared source grains
here, they are derived in cascade from the "contributor" grain. This module opts into the engine's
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

Limits inherent to this source (documented inline where each field is computed):
  - No job-id column: a real distinct-job count is not available, so `jobs_distinct`
    stays NA rather than being approximated by a review-instance count.
  - No confusion matrix: tp/fp/tn/fn, labels_exact/labels_relative and weight_* stay NA;
    the only derivable figures are a job-grain "accuracy" == score, computed as the
    jobs-weighted mean of the question agreement rates, and - reconstructed the same
    way (2026-09) - `labels_total`/`labels_correct`, treating each question on a
    double-reviewed job as one label (see `_label_counters`). precision/recall/f1/
    exact_agreement/relative_agreement need a confusion matrix or exact/relative label
    counters this source does not have, so they stay NA.
  - No queue signal in the data: `market` is resolved per rater on the Falcon roster
    (`market_resolution.get_resolver(project_id).resolve(rater_id)` - the `contributor`
    rule, or `single_market` for a rater not on the roster); 'UNMAPPED' when it doesn't
    resolve. The objective grain is keyed by market (2026-11, Mercury deprecated);
    `project_objective_id`/`project_objective_name` are INFORMATIONAL only - the PO of the
    rater's roster row in that market (`roster_objective`), 'UNMAPPED' when absent or
    ambiguous. Targets are per market (`market_resolution.lookup_market_targets`).
"""

import numpy as np
import pandas as pd

import pipeline_lib.lookups.market_resolution as market_resolution
import pipeline_lib.preaggregated_engine as preaggregated_engine


def _informational_po(resolver, rater_id, market):
    """INFORMATIONAL (project_objective_id, project_objective_name) of a rater: the PO of
    their Falcon roster row in `market`; 'UNMAPPED' when absent or ambiguous. Never a key
    - the objective grain is keyed by market (2026-11)."""
    po_id, po_name = resolver.roster_objective(rater_id, market)
    if not po_id:
        return market_resolution.UNMAPPED, market_resolution.UNMAPPED
    return po_id, po_name if po_name else pd.NA

# Opt-in to the engine's CASCADE_LEVELS_HANDLED protocol (see the module docstring
# above and preaggregated_engine's): "objective" and "workflow" stay engine-derived,
# but via rollup_with_job_fallback() so the metric panel doesn't come out NULL on this
# job-grain-only, base-"multi" source. generate_report() receives the finest
# already-produced ladder DataFrame for these levels, not raw source data.
CASCADE_LEVELS_HANDLED = frozenset({"objective", "workflow"})

# Since 2026-11-18 the "project figures verbatim" overlay is declared in the DSL, not
# here: module_config.project_measures_verbatim = ["objective", "workflow",
# "objective_label", "workflow_label"] (preaggregated_engine._overlay_project_measures).
# After the cascade, those levels' measures are the declared project / project_label
# figures - the client's WEEKLY overall_stats total - instead of the rollup of the daily
# per-rater rows, which never reproduces it. Single-market project, so the project total
# IS the market's and the segment's; identity, contributors_active and the target panel
# stay from the rollup, and a week spanning >1 market keeps the rollup (warning).

# Shared between overall_stats (project grain) and rater_stats (contributor grain).
# The source files still carry the two "by URL" questions; they are excluded on client
# request (2026-11-18) and read nowhere: no label row, and out of score/accuracy,
# jobs_correct and labels_* (the unweighted question mean runs over the 7 below).
EXCLUDED_QUESTION_COLUMNS = frozenset({
    "question_main_image_by_url_agreement",
    "question_media_by_url_agreement",
})
QUESTION_AGREEMENT_COLUMNS = [
    "question_right_product_page_agreement",
    "question_main_image_by_content_agreement",
    "question_media_count_agreement",
    "question_media_by_content_agreement",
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
    """Unweighted mean of the QUESTION_AGREEMENT_COLUMNS values on a single row/Series.
    An approximation, not an exact pooled rate: the questions do NOT share a denominator
    (the job-level agreement/disagreement files show a different comparison count per
    question - e.g. videos_when_present is conditional, ~600 vs ~20k in WE 2026.10.02,
    see question_videos_when_present_count) - but the source only gives the rates, so
    every question weighs 1."""
    values = pd.to_numeric(
        pd.Series({c: row_like[c] for c in QUESTION_AGREEMENT_COLUMNS}), errors="coerce"
    )
    return float(values.mean()) if values.notna().any() else float("nan")


def _label_counters(row_like, jobs_total):
    """(labels_total, labels_correct) reconstructed the same way `jobs_correct` is (2026-09).

    Every question answered on a double-reviewed job is one "label": each
    `question_<name>_agreement` rate is a per-label accuracy, and its denominator is
    ASSUMED to be double_reviews_under_12_hours (the source has no per-question count; the real one
    differs per question - see _mean_of_questions), so labels_total = double_reviews_under_12_hours x number of questions that carry
    an agreement rate, and labels_correct = sum over those questions of
    (agreement x double_reviews_under_12_hours), rounded. These are derived counts, not raw ones - the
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
    columns = ["reviewer_id", "total_jobs_reviewed", "double_reviews_under_12_hours", *QUESTION_AGREEMENT_COLUMNS]
    if daily_df.empty:
        return pd.DataFrame(columns=columns)

    rows = []
    for reviewer_id, g in daily_df.groupby("reviewer_id"):
        row = {
            "reviewer_id": reviewer_id,
            "total_jobs_reviewed": pd.to_numeric(g["total_jobs_reviewed"], errors="coerce").sum(),
            "double_reviews_under_12_hours": pd.to_numeric(g["double_reviews_under_12_hours"], errors="coerce").sum(),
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

    # rater -> market on the Falcon roster (no queue/market signal in this source);
    # targets per market, for the markets actually present.
    resolver = market_resolution.get_resolver(project_id)
    markets = {resolver.resolve(str(x))[0] for x in rater_stats_agg["reviewer_id"]}
    targets, _sources = market_resolution.lookup_market_targets(
        [project_id], (project_metadata.get("project_config") or {}).get("objective_targets"),
        markets=markets,
        as_of=pd.to_datetime(weekdatestr, errors="coerce"))

    rows = []
    for _, r in rater_stats_agg.iterrows():
        rater_id = str(r["reviewer_id"])
        # jobs_total: double_reviews_under_12_hours is the real denominator behind the agreement rate
        # (a job only has an "agreement" once a second reviewer has looked at it) -
        # total_jobs_reviewed is a larger, looser count that includes single-reviewed
        # jobs and is not the basis for `score` below.
        jobs_total = r["double_reviews_under_12_hours"]
        score = _mean_of_questions(r)
        jobs_correct = (
            round(score * jobs_total) if pd.notna(score) and pd.notna(jobs_total) else np.nan
        )
        labels_total, labels_correct = _label_counters(r, jobs_total)

        # No market/queue signal in this source - the rater's roster rows decide.
        market, _rule = resolver.resolve(rater_id)
        obj_id, obj_name = _informational_po(resolver, rater_id, market)
        target = targets.get(market)
        is_above_target = (
            score >= target if target is not None and pd.notna(score) else pd.NA
        )

        row = dict(identity)
        row.update({
            "rater_id": rater_id,
            "project_objective_id": obj_id,
            "project_objective_name": obj_name,
            "market": market,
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
    jobs_total = pd.to_numeric(row.get("double_reviews_under_12_hours"), errors="coerce")
    jobs_correct = (
        round(score * jobs_total) if pd.notna(score) and pd.notna(jobs_total) else np.nan
    )
    labels_total, labels_correct = _label_counters(row, jobs_total)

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
        # Reconstructed from the question agreement rates - see _label_counters().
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


# ---------------------------------------------------------------------------------------
# Label ladder (cfg.QL_LABEL_LEVELS, 2026-09): each "question" IS a label. The daily
# rater_stats carry one agreement rate per (rater, question) and the weekly overall_stats
# one per question - so this module declares "contributor_label" and "project_label" as
# source grains (same files as "contributor"/"project"; the DSL's source_grains must
# list them with the same file_pattern), and the engine rolls "objective_label" /
# "workflow_label" up generically. Label-ladder rules: jobs_* always NA, no target panel,
# score label-based. Here weight_* == labels_* (every question weighs 1), so the engine's
# base-"multi" rule (weight_correct/weight_total) works natively at the rolled-up
# levels - no job fallback needed on this chain.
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
    per-label counters (labels_total = double_reviews_under_12_hours, labels_correct = round(agreement x
    double_reviews_under_12_hours), weight_* identical) plus score == accuracy == the agreement rate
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
    market (and informational PO) resolved per rater exactly the same way."""
    columns = list(preaggregated_engine.LEVEL_COLUMN_ORDER["contributor_label"])
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    rater_stats_agg = _aggregate_rater_stats(combined_df)
    if rater_stats_agg.empty:
        return pd.DataFrame(columns=columns)

    resolver = market_resolution.get_resolver(project_id)

    rows = []
    for _, r in rater_stats_agg.iterrows():
        rater_id = str(r["reviewer_id"])
        market, _rule = resolver.resolve(rater_id)
        obj_id, obj_name = _informational_po(resolver, rater_id, market)
        for lr in _label_rows(r, r["double_reviews_under_12_hours"]):
            row = dict(identity)
            row.update({
                "rater_id": rater_id,
                "project_objective_id": obj_id,
                "project_objective_name": obj_name,
                "market": market,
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
    """ql-project-label: one row per question from the WEEKLY overall_stats row (same
    precedence rule as _generate_project: last row wins). Single-segment project, so
    segments_distinct is the literal 1 - the same guard that lets ql-project be written
    here applies to ql-project-label."""
    columns = list(preaggregated_engine.LEVEL_COLUMN_ORDER["project_label"])
    if combined_df.empty:
        return pd.DataFrame(columns=columns)

    row = combined_df.iloc[-1]
    rows = []
    for lr in _label_rows(row, row.get("double_reviews_under_12_hours")):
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
