-- QL level 3 'contributor': one row per rater. Label/confusion/weight counters come from
-- the fact table; job counters from fact_job; both computed independently from their
-- source (never from the previous level - distinct counts are not additive).
--
-- Target semantics (project-objective-plan.md §7.2, re-keyed 2026-11): the target applied
-- to the row is the rater's MARKET target - target_map (market, target, target_source) from
-- pipeline_lib/lookups/market_resolution.target_map_df (Falcon -> DSL objective_targets ->
-- frozen Mercury backup) - with the masterfile project target as fallback ({fallback_target}, NULL when the masterfile has none). is_above_target is
-- inclusive (score >= target) and NULL - not false - when no target resolves, keeping the
-- objective-level raters_above_target count auditable row by row.
--
-- audit_queue_name is dropped from this grain (a rater can work multiple queues);
-- audit_queues_distinct keeps queue breadth visible without breaking the one-row-per-rater
-- grain.
--
-- Reads temp tables `fact` and `fact_job`. Placeholders: {base}, {fallback_target}
--
-- Cross-reference: the PREAGGREGATED DSL path (pipeline_lib/preaggregated_engine.py) mirrors
-- this level's metric-panel and rollup logic in Python (_recompute_metric_panel() / _rollup())
-- for projects with no eval parquet - a change here should be mirrored there, and vice versa.
WITH label_side AS (
    SELECT
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        reporting_week,
        rater_id,
        MAX(project_objective_id) AS project_objective_id,
        MAX(project_objective_name) AS project_objective_name,
        MAX(market) AS market,
        BOOL_OR(market_overridden) AS market_overridden,

        COUNT(DISTINCT job_id) AS jobs_distinct,
        COUNT(DISTINCT auditor_id) AS auditors_distinct,
        COUNT(DISTINCT audit_queue_name) AS audit_queues_distinct,
        COUNT(DISTINCT rating_queue_name) AS rating_queues_distinct,

        SUM(labels_total) AS labels_total,
        SUM(labels_correct) AS labels_correct,
        SUM(tp) AS tp,
        SUM(fp) AS fp,
        SUM(tn) AS tn,
        SUM(fn) AS fn,
        SUM(labels_exact) AS labels_exact,
        SUM(labels_relative) AS labels_relative,
        SUM(weight_total) AS weight_total,
        SUM(weight_correct) AS weight_correct,

        ANY_VALUE(pipeline_base) AS pipeline_base,
        ANY_VALUE(pipeline_metric) AS pipeline_metric
    FROM fact
    GROUP BY pipeline_project_id, reporting_week, rater_id
),
job_side AS (
    SELECT
        pipeline_project_id,
        reporting_week,
        rater_id,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY pipeline_project_id, reporting_week, rater_id
),
scored AS (
    SELECT
        l.*,
        j.jobs_total,
        j.jobs_correct,
        CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END AS score_label,
        CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END AS score_job
    FROM label_side l
    LEFT JOIN job_side j
      USING (pipeline_project_id, reporting_week, rater_id)
),
-- score: primary metric selected by pipeline_metric (case-insensitive); accuracy,
-- agreement, blank and unrecognised values all fall back to the old base-dependent
-- job/label rule (score_job/score_label are real columns of `scored` here, not a
-- same-SELECT alias reference). Materialised in its own CTE so is_above_target below
-- can reference `score` directly instead of recomputing the whole CASE a second time.
metric_scored AS (
    SELECT
        scored.*,
        CASE WHEN labels_total = 0 THEN NULL ELSE labels_exact / labels_total END AS score_exact,
        CASE WHEN labels_total = 0 THEN NULL ELSE labels_relative / labels_total END AS score_relative,
        CASE LOWER(TRIM(pipeline_metric))
            WHEN 'f1' THEN CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END
            WHEN 'f1-score' THEN CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END
            WHEN 'f1 score' THEN CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END
            WHEN 'precision' THEN CASE WHEN tp + fp = 0 THEN NULL ELSE tp / (tp + fp) END
            WHEN 'recall' THEN CASE WHEN tp + fn = 0 THEN NULL ELSE tp / (tp + fn) END
            WHEN 'exact' THEN CASE WHEN labels_total = 0 THEN NULL ELSE labels_exact / labels_total END
            WHEN 'exact agreement' THEN CASE WHEN labels_total = 0 THEN NULL ELSE labels_exact / labels_total END
            WHEN 'relative' THEN CASE WHEN labels_total = 0 THEN NULL ELSE labels_relative / labels_total END
            WHEN 'relative agreement' THEN CASE WHEN labels_total = 0 THEN NULL ELSE labels_relative / labels_total END
            ELSE CASE
                WHEN {job_score_base} THEN COALESCE(score_job, score_label)
                ELSE score_label
            END
        END AS score
    FROM scored
)
SELECT
    mercury_project_id,
    segment,
    pipeline_project_id,
    reporting_week,
    rater_id,
    metric_scored.project_objective_id,
    project_objective_name,
    metric_scored.market,
    market_overridden,

    jobs_distinct,
    auditors_distinct,
    audit_queues_distinct,
    rating_queues_distinct,

    labels_total,
    labels_correct,
    tp, fp, tn, fn,
    labels_exact,
    labels_relative,
    weight_total,
    weight_correct,
    jobs_total,
    jobs_correct,

    score,
    -- accuracy: the named panel's base-dependent counterpart to `score` - exactly the
    -- old ELSE branch of the score CASE (score_job/score_label are still real columns of
    -- `scored`/`metric_scored` above, just no longer part of this final panel).
    CASE WHEN {job_score_base} THEN COALESCE(score_job, score_label) ELSE score_label END AS accuracy,
    CASE WHEN tp + fp = 0 THEN NULL ELSE tp / (tp + fp) END AS precision,
    CASE WHEN tp + fn = 0 THEN NULL ELSE tp / (tp + fn) END AS recall,
    CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END AS f1,
    score_exact AS exact_agreement,
    score_relative AS relative_agreement,

    COALESCE(tm.target, {fallback_target}) AS project_objective_target,
    -- is_above_target compares the same primary metric exposed as `score` (materialised
    -- in metric_scored above), not a hardcoded accuracy/agreement rule.
    CASE
        WHEN COALESCE(tm.target, {fallback_target}) IS NULL THEN NULL
        ELSE score >= COALESCE(tm.target, {fallback_target})
    END AS is_above_target,

    pipeline_base,
    pipeline_metric
FROM metric_scored
LEFT JOIN target_map tm
  ON metric_scored.market = tm.market
ORDER BY pipeline_project_id, reporting_week, rater_id
