-- QL level 6 'project': one row per (mercury project, week). The registry
-- (project_master_list.xlsx) models segments explicitly, and mercury_project_id is
-- frozen into every eval row at transform time - no id parsing needed here.
-- Rolls up ACROSS masterfile rows: the runner feeds this level the union of every
-- sibling segment's parquet, so the fact table here may span multiple
-- pipeline_project_id values.
--
-- raters_above_target / raters_evaluated: SUMs of the per-objective, per-rater rollup
-- (mirrors level_objective.sql's rater_counts, computed here per project_objective_id -
-- across every sibling segment - and then summed onto the project grain). This is a
-- deliberate, requested deviation from the non-additivity note in
-- docs/project-objective-plan.md §7.2/3.3 ("raters_above_target non e' additivo... un
-- contributor su piu' objective"): a rater working multiple objectives (or the same
-- objective across segments) is counted once per objective at BOTH numerator and
-- denominator, so the absolute counts can overstate true headcount while
-- pct_raters_above_target stays in [0, 1] - the same trade-off already accepted for the
-- PREAGGREGATED engine's SUMMABLE_DISTINCT_COUNTERS. project_objective_target is the MAX
-- of the per-objective resolved targets in scope (target_map is keyed at mercury grain
-- already, so it covers every segment), since target is per-objective and objective is
-- no longer a key at this grain.
--
-- Re-keyed on MARKET (2026-11, Mercury deprecated): every "objective" in the notes above
-- now reads "market" - the per-rater rollup is per (scope, market), target_map is keyed on
-- market (market, target, target_source - pipeline_lib/lookups/market_resolution.
-- target_map_df: Falcon -> DSL objective_targets -> frozen Mercury backup),
-- project_objective_target = MAX of the per-market targets, rater counts = SUM of the
-- per-market counts. objectives_distinct keeps its name but counts DISTINCT market.
--
-- Reads temp tables `fact` and `fact_job`. Placeholders: {base}, {fallback_target}
--
-- Cross-reference: the PREAGGREGATED DSL path (pipeline_lib/preaggregated_engine.py) mirrors
-- this level's metric-panel and rollup logic in Python (_recompute_metric_panel() / _rollup())
-- for projects with no eval parquet - a change here should be mirrored there, and vice versa.
WITH label_side AS (
    SELECT
        mercury_project_id,
        reporting_week,

        COUNT(DISTINCT segment) AS segments_distinct,
        COUNT(DISTINCT rater_id) AS contributors_active,
        COUNT(DISTINCT job_id) AS jobs_distinct,
        COUNT(DISTINCT auditor_id) AS auditors_distinct,
        COUNT(DISTINCT audit_queue_name) AS audit_queues_distinct,
        COUNT(DISTINCT rating_queue_name) AS rating_queues_distinct,
        -- objectives_distinct: name kept for Power BI, but objective = market since 2026-11:
        -- it counts DISTINCT market (project_objective_id is informational only).
        COUNT(DISTINCT market) AS objectives_distinct,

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
    GROUP BY mercury_project_id, reporting_week
),
job_side AS (
    SELECT
        mercury_project_id,
        reporting_week,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY mercury_project_id, reporting_week
),
-- rater-grain scores per objective (mirrors level_objective.sql's rater_label_side /
-- rater_job_side / rater_scores pattern verbatim, grouped by mercury_project_id here
-- since this level rolls up across sibling segments): a level is never derived from
-- another level, so contributor scores are recomputed here from the fact, not read back
-- from ql-objective or ql-workflow.
rater_label_side AS (
    SELECT
        mercury_project_id, reporting_week, market, rater_id,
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
    GROUP BY mercury_project_id, reporting_week, market, rater_id
),
rater_job_side AS (
    SELECT
        mercury_project_id, reporting_week, market, rater_id,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY mercury_project_id, reporting_week, market, rater_id
),
-- rater_score follows the same primary-metric selection as `score` below (pipeline_metric
-- per rater, case-insensitive) - who counts as "above target" must be judged on the same
-- metric the dashboard displays as `score`.
rater_scores AS (
    SELECT
        l.mercury_project_id,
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
      USING (mercury_project_id, reporting_week, market, rater_id)
),
-- per-objective rater counts, exactly level_objective.sql's rater_counts: raters_evaluated
-- and raters_above_target computed at (project, week, objective) grain first, because the
-- target is per-objective and objective is not a key at this level.
rater_counts AS (
    SELECT
        rs.mercury_project_id,
        rs.reporting_week,
        rs.market,
        ANY_VALUE(COALESCE(tm.target, {fallback_target})) AS objective_target,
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
    GROUP BY rs.mercury_project_id, rs.reporting_week, rs.market
),
-- project-grain rollup: SUM the per-objective counts above (see the header comment on
-- additivity). SUM() skips NULL raters_above_target rows (objectives with no resolved
-- target), so the project total is NULL only when every objective in scope lacks one.
rater_rollup AS (
    SELECT
        mercury_project_id,
        reporting_week,
        MAX(objective_target) AS project_objective_target,
        SUM(raters_evaluated) AS raters_evaluated,
        SUM(raters_above_target) AS raters_above_target
    FROM rater_counts
    GROUP BY mercury_project_id, reporting_week
)
SELECT
    l.mercury_project_id,
    l.reporting_week,

    l.segments_distinct,
    l.contributors_active,
    l.jobs_distinct,
    l.auditors_distinct,
    l.audit_queues_distinct,
    l.rating_queues_distinct,
    l.objectives_distinct,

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

    rr.project_objective_target,
    rr.raters_above_target,
    rr.raters_evaluated,
    CASE
        WHEN rr.raters_above_target IS NULL OR rr.raters_evaluated = 0 THEN NULL
        ELSE rr.raters_above_target::DOUBLE / rr.raters_evaluated
    END AS pct_raters_above_target,

    l.pipeline_base,
    l.pipeline_metric
FROM label_side l
LEFT JOIN job_side j
  USING (mercury_project_id, reporting_week)
LEFT JOIN rater_rollup rr
  USING (mercury_project_id, reporting_week)
ORDER BY l.mercury_project_id, l.reporting_week
