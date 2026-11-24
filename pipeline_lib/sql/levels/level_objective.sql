-- QL level 4 'objective' (= MARKET since 2026-11): one row per (project, week, market).
-- Mercury is deprecated: contributors resolve SRT id -> market (Falcon roster), so the
-- objective grain is keyed on `market`. project_objective_id/_name are INFORMATIONAL only
-- (the single distinct non-UNMAPPED Mercury PO of the group, else NULL) - never a key.
-- UNMAPPED is a first-class market bucket: the workflow/segment level stays the exact sum
-- of its markets and the coverage gap is measurable.
--
-- Targets are per (project, market): target_map (market, target, target_source) is built
-- by pipeline_lib/lookups/market_resolution.target_map_df (Falcon -> DSL objective_targets
-- -> frozen Mercury backup); {fallback_target} (masterfile) remains the last fallback.
--
-- raters_above_target (§7.2): computed from contributor-grain rows, inclusive (>=).
-- raters_evaluated counts every rater with data in the objective/week - no minimum-volume
-- threshold. When no target resolves the three columns are NULL (not 0 - a 0 would be
-- indistinguishable from "no rater above threshold").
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
        -- project_objective_id/_name: INFORMATIONAL only (market is the key): the group's
        -- single distinct non-'UNMAPPED' PO, else NULL; the name comes from the same rows.
        CASE WHEN COUNT(DISTINCT NULLIF(project_objective_id, 'UNMAPPED')) = 1
             THEN MAX(NULLIF(project_objective_id, 'UNMAPPED')) END AS project_objective_id,
        CASE WHEN COUNT(DISTINCT NULLIF(project_objective_id, 'UNMAPPED')) = 1
             THEN MAX(CASE WHEN NULLIF(project_objective_id, 'UNMAPPED') IS NOT NULL
                           THEN NULLIF(project_objective_name, 'UNMAPPED') END)
        END AS project_objective_name,
        market,
        BOOL_OR(market_overridden) AS market_overridden,

        COUNT(DISTINCT rater_id) AS contributors_active,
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
    GROUP BY pipeline_project_id, reporting_week, market
),
job_side AS (
    SELECT
        pipeline_project_id,
        reporting_week,
        market,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY pipeline_project_id, reporting_week, market
),
-- contributor-grain scores, recomputed here from the fact (a level is never derived from
-- another level): the base's score rule decides who is above target.
rater_label_side AS (
    SELECT
        pipeline_project_id, reporting_week, market, rater_id,
        SUM(weight_total) AS weight_total,
        SUM(weight_correct) AS weight_correct,
        SUM(tp) AS tp,
        SUM(fp) AS fp,
        SUM(tn) AS tn,
        SUM(fn) AS fn,
        SUM(labels_total) AS labels_total,
        SUM(labels_exact) AS labels_exact,
        SUM(labels_relative) AS labels_relative,
        ANY_VALUE(pipeline_metric) AS pipeline_metric
    FROM fact
    GROUP BY pipeline_project_id, reporting_week, market, rater_id
),
rater_job_side AS (
    SELECT
        pipeline_project_id, reporting_week, market, rater_id,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY pipeline_project_id, reporting_week, market, rater_id
),
-- rater_score follows the same primary-metric selection as the objective-grain `score`
-- below (pipeline_metric per rater, case-insensitive) - who counts as "above target"
-- must be judged on the same metric the dashboard displays as `score`.
rater_scores AS (
    SELECT
        l.pipeline_project_id,
        l.reporting_week,
        l.market,
        l.rater_id,
        CASE LOWER(TRIM(l.pipeline_metric))
            WHEN 'f1' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
            WHEN 'f1-score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
            WHEN 'f1 score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
            WHEN 'precision' THEN CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END
            WHEN 'recall' THEN CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END
            WHEN 'exact' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
            WHEN 'exact agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
            WHEN 'relative' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
            WHEN 'relative agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
            ELSE CASE
                WHEN {job_score_base}
                THEN COALESCE(
                    CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END,
                    CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
                )
                ELSE CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
            END
        END AS rater_score
    FROM rater_label_side l
    LEFT JOIN rater_job_side j
      USING (pipeline_project_id, reporting_week, market, rater_id)
),
rater_counts AS (
    SELECT
        rs.pipeline_project_id,
        rs.reporting_week,
        rs.market,
        COUNT(DISTINCT rs.rater_id) AS raters_evaluated,
        SUM(
            CASE
                WHEN COALESCE(tm.target, {fallback_target}) IS NULL THEN NULL
                WHEN rs.rater_score >= COALESCE(tm.target, {fallback_target}) THEN 1
                ELSE 0
            END
        ) AS raters_above_target
    FROM rater_scores rs
    LEFT JOIN target_map tm
      ON rs.market = tm.market
    GROUP BY rs.pipeline_project_id, rs.reporting_week, rs.market
)
SELECT
    l.mercury_project_id,
    l.segment,
    l.pipeline_project_id,
    l.reporting_week,
    l.project_objective_id,
    l.project_objective_name,
    l.market,
    l.market_overridden,

    l.contributors_active,
    l.jobs_distinct,
    l.auditors_distinct,
    l.audit_queues_distinct,
    l.rating_queues_distinct,

    l.labels_total,
    l.labels_correct,
    l.tp, l.fp, l.tn, l.fn,
    l.labels_exact,
    l.labels_relative,
    l.weight_total,
    l.weight_correct,
    j.jobs_total,
    j.jobs_correct,

    -- score: primary metric selected by pipeline_metric (case-insensitive); accuracy,
    -- agreement, blank and unrecognised values all fall back to the base-dependent
    -- job/label rule (== accuracy below, unchanged from before this metric was made
    -- selectable).
    CASE LOWER(TRIM(l.pipeline_metric))
        WHEN 'f1' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
        WHEN 'f1-score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
        WHEN 'f1 score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
        WHEN 'precision' THEN CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END
        WHEN 'recall' THEN CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END
        WHEN 'exact' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
        WHEN 'exact agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
        WHEN 'relative' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
        WHEN 'relative agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
        ELSE CASE
            WHEN {job_score_base}
            THEN COALESCE(
                CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END,
                CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
            )
            ELSE CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
        END
    END AS score,
    -- accuracy: the named panel's base-dependent counterpart to `score` - exactly the
    -- old ELSE branch above (score_job/score_label, no longer output as their own
    -- columns at this level).
    CASE
        WHEN {job_score_base}
        THEN COALESCE(
            CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END,
            CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
        )
        ELSE CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
    END AS accuracy,
    CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END AS precision,
    CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END AS recall,
    CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END AS f1,
    CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END AS exact_agreement,
    CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END AS relative_agreement,

    COALESCE(tm.target, {fallback_target}) AS project_objective_target,
    CASE WHEN COALESCE(tm.target, {fallback_target}) IS NULL THEN NULL ELSE rc.raters_above_target END AS raters_above_target,
    rc.raters_evaluated,
    CASE
        WHEN COALESCE(tm.target, {fallback_target}) IS NULL OR rc.raters_evaluated = 0 THEN NULL
        ELSE rc.raters_above_target::DOUBLE / rc.raters_evaluated
    END AS pct_raters_above_target,

    l.pipeline_base,
    l.pipeline_metric
FROM label_side l
LEFT JOIN job_side j
  USING (pipeline_project_id, reporting_week, market)
LEFT JOIN rater_counts rc
  USING (pipeline_project_id, reporting_week, market)
LEFT JOIN target_map tm
  ON l.market = tm.market
ORDER BY l.pipeline_project_id, l.reporting_week, l.market
