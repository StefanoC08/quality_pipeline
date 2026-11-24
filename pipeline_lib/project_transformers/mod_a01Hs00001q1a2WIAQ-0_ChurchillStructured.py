"""PREAGGREGATED reshape module for Crawling Structured Description (a01Hs00001q1a2WIAQ).

Methodology revision 2026-10: ALL four declared source grains (contributor,
contributor_label, project, project_label) now read the SAME single file - the
lexicographically last annotation_structured_description_rater_stats_last_7_days_2*.csv
of the week folder (`file_select: "week_ending"`; the file dated as the reporting week = week folder date, whose
rolling 7-day window IS the reporting week). The trailing "2" in the DSL glob anchors
the date and deliberately excludes the ..._last_7_days_train_*.csv variant, which would
otherwise ALWAYS win the lexicographic "latest" pick ('t' sorts after '2') - it did
exactly that on WE 2026.05.01, the one week that carries a train file. The double-review daily source
(structured_description_appen_rater_stats_prod_daily_*.csv) and with it the whole
consensus methodology are abandoned: the client methodology for this project is the
AUDIT score, and the pipeline base is "audit" accordingly (masterfile `_project_base`).

File shape: one row per annotator (numeric "Annotator ID") plus a final
Annotator ID = "all" row with the project-wide totals. Verified on real files
(WE 2025.10.10): the "all" row's Count columns are exactly the sum of the annotator
rows' - counts are additive.

THE DENOMINATOR RULE (supersedes the FOB-572 "client weighting" note, which was wrong):
the "Fraction: <label> correct" columns are NOT `Count: <label> correct / Count: with
audit`. Each label has its own, smaller denominator - the audits in which that label was
actually evaluated - which the file does not carry explicitly but which is recoverable
as round(Count / Fraction) (verified integer on ~100% of rows). E.g. the WE 2025.10.10
"all" row: title 1816 correct / 2500 with-audit = 0.726, but Fraction = 0.9332 (implied
denominator ~1945); "Fraction: all correct" 0.7755 vs 1530/2500 = 0.612. The old module
comment attributed this gap to client-side weighting - it is simply the per-label
evaluated denominator. Consequences, fixed by explicit user decision (2026-10-15):
  - per-label incorrect counts are `implied_denominator - correct`, NEVER
    `with_audit - correct` (which would count not-evaluated labels as wrong);
  - when a Fraction is 0 the denominator is not recoverable (count is 0): we fall back
    to `Count: with audit` as a documented upper bound;
  - when a Fraction is blank the label was not evaluated for that row at all - skipped,
    no label row, no contribution to counters.

LABELS: the 4 real labels are url_classification / title / main_description /
additional_description ("description (deprecated)" is excluded - always 0/blank since
the oldest files). "Count/Fraction: all correct" is a JOB summary (the AND of the
others), not a 5th label - BUT project managers want it visible per rater, so the label
tables carry an extra label row named "all" (fraction verbatim, implied-denominator
counters). That "all" row lives ONLY in the label ladder: at the non-label grains it
feeds jobs_correct/jobs_total instead, and labels_total/labels_correct sum ONLY the 4
real labels - no double counting.

SCORES (base "audit", so the shared rule is COALESCE(score_job, score_label)):
  - ql-contributor: jobs_total = the implied denominator of "all" (audits where every
    label was evaluable - the "scorable jobs" semantics of jobs_total), jobs_correct =
    "Count: all correct", so score == accuracy == the rater's own "Fraction: all
    correct" VERBATIM - the same Effectiveness Score metric the project level reports.
    "Count: with audit" is carried as jobs_distinct (distinct audited jobs).
  - ql-objective / ql-workflow (+ their label twins): the engine's generic rollup of
    the contributor rows, then (2026-11, DSL module_config.project_measures_verbatim) their
    measures are replaced by the declared ql-project / ql-project-label figures, i.e.
    the "all" row VERBATIM - single market, so the project-wide client numbers ARE the
    market's and the segment's. The pooled per-rater rollup alone differed by a few
    thousandths: the per-rater implied denominators round(Count/Fraction) are only
    approximate (the client's Fraction is not always Count/denominator - WE 2026.11.06:
    6 raters on main_description, 17 on additional_description, and the "all" row
    itself). Identity, contributors_active and the target panel stay from the rollup.
    An objective grain spanning >1 objective keeps the rollup (engine-side check).
    ql-stream / ql-stream-label copy objective / objective_label, so they follow.
  - ql-project: the "all" row VERBATIM (FOB-572 continuity): score == accuracy ==
    "Fraction: all correct". contributors_active is now real (count of numeric-ID rows
    with audited jobs). The target panel stays NA here - build_ladder() backfills it
    from the cascaded workflow level (single-segment equivalence).
  - label ladder (THE primary deliverable of this project - per-label scores are what
    gets reported): ql-contributor-label and ql-project-label are declared, one row per
    (rater|project, label) with score == accuracy == the Fraction VERBATIM;
    ql-objective-label / ql-workflow-label carry the "all" row's per-label Fractions
    verbatim too (see above), so they equal ql-project-label. weight_* == labels_* on
    every row we emit. The label rule makes jobs_* NULL at every label level for every
    base, so the "audit" base switch does not disturb this chain.

Other inherent limits of this source: no job ids (jobs_distinct at label grain stays
NA), no confusion matrix (tp/fp/tn/fn, labels_exact/labels_relative, precision/recall/
f1/exact_agreement/relative_agreement stay NA), no queue signal
(market resolved per rater on the Falcon roster via market_resolution - the objective
grain is keyed by market since 2026-11; project_objective_id/name are INFORMATIONAL only,
the PO of the rater's roster row, 'UNMAPPED' when absent/ambiguous; targets per market
via market_resolution.lookup_market_targets; the "all" row has no rater identity either,
so the project grain keeps no market breakdown).
Annotator rows with "Count: with audit" 0/blank carry no audit information and are
skipped entirely.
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

# Since 2026-11-18 the "project figures verbatim" overlay is declared in the DSL
# (module_config.project_measures_verbatim, preaggregated_engine._overlay_project_measures):
# objective/workflow (+ label twins) take the declared project / project_label figures -
# the file's "all" row - instead of the per-rater rollup. Single-market project.

AUDIT_ANNOTATOR_ID_COLUMN = "Annotator ID"
AUDIT_ALL_ROW_ID = "all"
AUDIT_AUDITED_JOBS_COLUMN = "Count: with audit"
AUDIT_ALL_CORRECT_COUNT_COLUMN = "Count: all correct"
AUDIT_ALL_CORRECT_FRACTION_COLUMN = "Fraction: all correct"

# The 4 real labels: label name -> (correct-count column, fraction column). The
# "... description correct (deprecated)" pair is deliberately excluded (always 0/blank).
AUDIT_QUESTION_COLUMNS = {
    "url_classification": ("Count: URL classification correct", "Fraction: URL classification correct"),
    "title": ("Count: title correct", "Fraction: title correct"),
    "main_description": ("Count: main-description correct", "Fraction: main-description correct"),
    "additional_description": ("Count: additional-description correct", "Fraction: additional-description correct"),
}

# PM-facing extra label row in the label tables ONLY (see the module docstring): the
# "all correct" job summary shown as if it were a label, excluded from the non-label
# grains' labels_* counters and score.
AUDIT_ALL_LABEL = "all"

# Exact output column order for the two declared non-label levels - must match
# pipeline_lib/sql/levels/level_contributor.sql and level_project.sql column-for-column
# (project_name/segment_name are injected centrally by ql_sync.write_ql_table, never
# emitted here). The label levels use preaggregated_engine.LEVEL_COLUMN_ORDER directly.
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


def _num(value):
    value = pd.to_numeric(value, errors="coerce")
    return float(value) if pd.notna(value) else np.nan


def _implied_denominator(correct, fraction, audited):
    """The per-label evaluated-audits denominator, recovered as round(correct/fraction).

    See THE DENOMINATOR RULE in the module docstring. Fraction blank -> the label was
    never evaluated on this row: NaN (caller skips/ignores). Fraction 0 -> evaluated
    with 0 correct, denominator unrecoverable: `audited` ("Count: with audit") as a
    documented upper bound. Clamped to `audited` against rounding overshoot (the real
    denominator can never exceed the audited-jobs count)."""
    correct, fraction, audited = _num(correct), _num(fraction), _num(audited)
    if np.isnan(fraction):
        return np.nan
    if fraction == 0:
        return audited
    denominator = round(correct / fraction)
    if not np.isnan(audited):
        denominator = min(denominator, round(audited))
    return float(denominator)


def _annotator_rows(combined_df):
    """The per-annotator rows: numeric "Annotator ID" AND at least one audited job.
    Everything else (the "all" row, header junk, raters with no audits in the window)
    carries no per-rater audit information."""
    ids = combined_df[AUDIT_ANNOTATOR_ID_COLUMN].astype(str).str.strip()
    audited = pd.to_numeric(combined_df[AUDIT_AUDITED_JOBS_COLUMN], errors="coerce")
    return combined_df[ids.str.fullmatch(r"\d+") & (audited > 0)]


def _audit_all_row(combined_df):
    """The "all" row of the (single, file_select="latest") audit file - last one wins on
    the rare chance of a duplicate. Its absence fails the item LOUDLY (ValueError caught
    by the engine, item marked failed): returning an empty frame instead would let
    build_ladder() silently roll ql-project up from the per-rater rows, losing the
    verbatim project-wide fractions this grain exists to report."""
    ids = combined_df[AUDIT_ANNOTATOR_ID_COLUMN].astype(str).str.strip().str.lower()
    all_rows = combined_df[ids == AUDIT_ALL_ROW_ID]
    if all_rows.empty:
        raise ValueError(
            f"No '{AUDIT_ALL_ROW_ID}' row in the audit last_7_days file - the project-level "
            "Effectiveness Score cannot be derived (FOB-572)"
        )
    return all_rows.iloc[-1]


def _label_stats(row_like, audited):
    """{label: (correct, implied_denominator, fraction)} for the 4 REAL labels on one
    row, skipping labels never evaluated there (fraction blank)."""
    stats = {}
    for label, (count_col, fraction_col) in AUDIT_QUESTION_COLUMNS.items():
        correct = _num(row_like.get(count_col))
        fraction = _num(row_like.get(fraction_col))
        denominator = _implied_denominator(correct, fraction, audited)
        if np.isnan(denominator):
            continue
        stats[label] = (correct, denominator, fraction)
    return stats


def _job_counters(row_like, audited):
    """(jobs_total, jobs_correct, score) from the "all correct" pair of one row:
    jobs_total = implied denominator of "all" (the scorable jobs - audits where every
    label was evaluable), jobs_correct = the real all-correct count, score = the row's
    own "Fraction: all correct" VERBATIM (== jobs_correct/jobs_total by construction,
    modulo the fraction-0 denominator fallback)."""
    correct = _num(row_like.get(AUDIT_ALL_CORRECT_COUNT_COLUMN))
    fraction = _num(row_like.get(AUDIT_ALL_CORRECT_FRACTION_COLUMN))
    denominator = _implied_denominator(correct, fraction, audited)
    return denominator, correct, fraction


def _sum_label_counters(stats):
    """(labels_total, labels_correct) over the 4 real labels: implied denominators and
    correct counts summed. NaN (not 0) when no label was evaluated at all."""
    if not stats:
        return np.nan, np.nan
    labels_total = float(sum(denominator for _, denominator, _ in stats.values()))
    labels_correct = float(sum(correct for correct, _, _ in stats.values()))
    return labels_total, labels_correct


def _score_with_label_fallback(score_job, labels_correct, labels_total):
    """The base-"audit" rule, COALESCE(score_job, score_label), computed explicitly so
    the declared contributor rows match what the engine's generic rollup produces at
    the derived levels."""
    if pd.notna(score_job):
        return score_job
    if pd.notna(labels_total) and labels_total > 0:
        return labels_correct / labels_total
    return np.nan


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
    """ql-contributor: one row per numeric Annotator ID with audited jobs. combined_df
    is already scoped to this level's declared source grain (the single latest audit
    last_7_days file of the week) by the aggregate engine - no re-globbing needed."""
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    annotators = _annotator_rows(combined_df)
    if annotators.empty:
        return pd.DataFrame(columns=CONTRIBUTOR_COLUMNS)

    # rater -> market on the Falcon roster (no queue/market signal in this source);
    # targets per market, for the markets actually present.
    resolver = market_resolution.get_resolver(project_id)
    markets = {resolver.resolve(str(x).strip())[0] for x in annotators[AUDIT_ANNOTATOR_ID_COLUMN]}
    targets, _sources = market_resolution.lookup_market_targets(
        [project_id], (project_metadata.get("project_config") or {}).get("objective_targets"),
        markets=markets,
        as_of=pd.to_datetime(weekdatestr, errors="coerce"))

    rows = []
    for _, r in annotators.iterrows():
        rater_id = str(r[AUDIT_ANNOTATOR_ID_COLUMN]).strip()
        audited = _num(r.get(AUDIT_AUDITED_JOBS_COLUMN))
        jobs_total, jobs_correct, all_fraction = _job_counters(r, audited)
        stats = _label_stats(r, audited)
        labels_total, labels_correct = _sum_label_counters(stats)
        # score == accuracy == the rater's own "Fraction: all correct" when present
        # (jobs_correct/jobs_total reproduces it by construction); label-based fallback
        # only when the "all" pair is blank - the exact base-"audit" COALESCE rule.
        score = _score_with_label_fallback(all_fraction, labels_correct, labels_total)

        # No queue/market signal in this source - the rater's roster rows decide.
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
            # "Count: with audit" IS a distinct-jobs count within the 7-day window
            # (one audit per job), unlike the old double-review source.
            "jobs_distinct": audited,
            "auditors_distinct": pd.NA,
            "audit_queues_distinct": pd.NA,
            "rating_queues_distinct": pd.NA,
            # The 4 REAL labels only - the "all" summary feeds jobs_* instead (see the
            # module docstring). weight_* == labels_* so the engine's label-chain and
            # score_label fallbacks divide the implied-denominator counters.
            "labels_total": labels_total,
            "labels_correct": labels_correct,
            "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
            "labels_exact": pd.NA,
            "labels_relative": pd.NA,
            "weight_total": labels_total,
            "weight_correct": labels_correct,
            "jobs_total": jobs_total,
            "jobs_correct": jobs_correct,
            # No confusion matrix / exact-relative counters in this source: NA, not 0.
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


def _generate_contributor_label(combined_df, weekdatestr, project_metadata):
    """ql-contributor-label: one row per (rater, label) - the 4 real labels plus the
    PM-facing "all" row. score == accuracy == the Fraction VERBATIM; labels_*/weight_*
    carry the implied-denominator counters. jobs_total/jobs_correct stay NA by the
    label-ladder rule (a job spans several labels); jobs_distinct stays NA too (the
    per-label evaluated count already lives in labels_total)."""
    columns = list(preaggregated_engine.LEVEL_COLUMN_ORDER["contributor_label"])
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    annotators = _annotator_rows(combined_df)
    if annotators.empty:
        return pd.DataFrame(columns=columns)

    resolver = market_resolution.get_resolver(project_id)

    rows = []
    for _, r in annotators.iterrows():
        rater_id = str(r[AUDIT_ANNOTATOR_ID_COLUMN]).strip()
        audited = _num(r.get(AUDIT_AUDITED_JOBS_COLUMN))
        market, _rule = resolver.resolve(rater_id)
        obj_id, obj_name = _informational_po(resolver, rater_id, market)

        label_rows = []
        for label, (correct, denominator, fraction) in _label_stats(r, audited).items():
            label_rows.append((label, correct, denominator, fraction))
        jobs_total, jobs_correct, all_fraction = _job_counters(r, audited)
        if pd.notna(jobs_total):
            label_rows.append((AUDIT_ALL_LABEL, jobs_correct, jobs_total, all_fraction))

        for label, correct, denominator, fraction in label_rows:
            score = fraction if pd.notna(fraction) else np.nan
            row = dict(identity)
            row.update({
                "rater_id": rater_id,
                "label": label,
                "project_objective_id": obj_id,
                "project_objective_name": obj_name,
                "market": market,
                "market_overridden": False,
                "jobs_distinct": pd.NA,
                "auditors_distinct": pd.NA,
                "audit_queues_distinct": pd.NA,
                "rating_queues_distinct": pd.NA,
                "labels_total": denominator,
                "labels_correct": correct,
                "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
                "labels_exact": pd.NA,
                "labels_relative": pd.NA,
                "weight_total": denominator,
                "weight_correct": correct,
                "jobs_total": pd.NA,
                "jobs_correct": pd.NA,
                "score": score,
                "accuracy": score,
                "precision": pd.NA,
                "recall": pd.NA,
                "f1": pd.NA,
                "exact_agreement": pd.NA,
                "relative_agreement": pd.NA,
            })
            rows.append(row)

    return pd.DataFrame(rows).reindex(columns=columns)


def _generate_project(combined_df, weekdatestr, project_metadata):
    """ql-project: the "all" row VERBATIM (FOB-572 continuity) - score == accuracy ==
    "Fraction: all correct", jobs_total the implied all-evaluable denominator,
    jobs_correct/jobs_distinct the real audit counts, labels_* the implied-denominator
    sums over the 4 real labels. contributors_active counts the numeric-ID rows with
    audited jobs (real, from the same file). The target panel stays NA -
    build_ladder() backfills it from the cascaded workflow level (single-segment
    equivalence; this project has exactly one segment and no eval parquet at all, so
    segments_distinct is the literal 1)."""
    if combined_df.empty:
        return pd.DataFrame(columns=PROJECT_COLUMNS)

    row = _audit_all_row(combined_df)
    audited = _num(row.get(AUDIT_AUDITED_JOBS_COLUMN))
    jobs_total, jobs_correct, all_fraction = _job_counters(row, audited)
    stats = _label_stats(row, audited)
    labels_total, labels_correct = _sum_label_counters(stats)
    score = _score_with_label_fallback(all_fraction, labels_correct, labels_total)

    result = {
        "mercury_project_id": project_metadata["mercury_project_id"],
        "reporting_week": weekdatestr,
        "segments_distinct": 1,
        "contributors_active": len(_annotator_rows(combined_df)),
        "jobs_distinct": audited,
        "auditors_distinct": pd.NA,
        "audit_queues_distinct": pd.NA,
        "rating_queues_distinct": pd.NA,
        "objectives_distinct": pd.NA,
        "labels_total": labels_total,
        "labels_correct": labels_correct,
        "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
        "labels_exact": pd.NA,
        "labels_relative": pd.NA,
        "weight_total": labels_total,
        "weight_correct": labels_correct,
        "jobs_total": jobs_total,
        "jobs_correct": jobs_correct,
        "score": score,
        "accuracy": score,
        "precision": pd.NA,
        "recall": pd.NA,
        "f1": pd.NA,
        "exact_agreement": pd.NA,
        "relative_agreement": pd.NA,
        # Not computable from the "all" row (no per-objective breakdown) -
        # build_ladder() backfills these 4 from the cascaded workflow level.
        "project_objective_target": pd.NA,
        "raters_above_target": pd.NA,
        "raters_evaluated": pd.NA,
        "pct_raters_above_target": pd.NA,
        "pipeline_base": project_metadata.get("project_base"),
        "pipeline_metric": project_metadata.get("project_metric"),
    }
    return pd.DataFrame([result]).reindex(columns=PROJECT_COLUMNS)


def _generate_project_label(combined_df, weekdatestr, project_metadata):
    """ql-project-label: one row per label from the "all" row - the 4 real labels plus
    the PM-facing "all" row - with the client's Fraction VERBATIM as score == accuracy
    and the implied-denominator counters (labels_correct/labels_total may differ from
    score by rounding only). Single-segment project, so segments_distinct is the
    literal 1 - the same sibling guard that lets ql-project be written here applies."""
    columns = list(preaggregated_engine.LEVEL_COLUMN_ORDER["project_label"])
    if combined_df.empty:
        return pd.DataFrame(columns=columns)

    row = _audit_all_row(combined_df)
    audited = _num(row.get(AUDIT_AUDITED_JOBS_COLUMN))
    contributors_active = len(_annotator_rows(combined_df))

    label_rows = []
    for label, (correct, denominator, fraction) in _label_stats(row, audited).items():
        label_rows.append((label, correct, denominator, fraction))
    jobs_total, jobs_correct, all_fraction = _job_counters(row, audited)
    if pd.notna(jobs_total):
        label_rows.append((AUDIT_ALL_LABEL, jobs_correct, jobs_total, all_fraction))

    rows = []
    for label, correct, denominator, fraction in label_rows:
        score = fraction if pd.notna(fraction) else np.nan
        rows.append({
            "mercury_project_id": project_metadata["mercury_project_id"],
            "reporting_week": weekdatestr,
            "label": label,
            "segments_distinct": 1,
            "contributors_active": contributors_active,
            "jobs_distinct": pd.NA,
            "auditors_distinct": pd.NA,
            "audit_queues_distinct": pd.NA,
            "rating_queues_distinct": pd.NA,
            "objectives_distinct": pd.NA,
            "labels_total": denominator,
            "labels_correct": correct,
            "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
            "labels_exact": pd.NA,
            "labels_relative": pd.NA,
            "weight_total": denominator,
            "weight_correct": correct,
            "jobs_total": pd.NA,
            "jobs_correct": pd.NA,
            "score": score,
            "accuracy": score,
            "precision": pd.NA,
            "recall": pd.NA,
            "f1": pd.NA,
            "exact_agreement": pd.NA,
            "relative_agreement": pd.NA,
            "pipeline_base": project_metadata.get("project_base"),
            "pipeline_metric": project_metadata.get("project_metric"),
        })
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
    raise NotImplementedError(
        f"PREAGGREGATED level '{level}' is not produced by this module for "
        f"{project_metadata.get('project_id')}; only 'contributor'/'project' and their "
        "label twins 'contributor_label'/'project_label' are source grains here - "
        "'objective'/'workflow' and their label twins are the engine's rollup, with the "
        "'all' row's measures overlaid (DSL project_measures_verbatim)."
    )
