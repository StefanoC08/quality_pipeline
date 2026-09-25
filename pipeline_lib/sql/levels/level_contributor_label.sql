-- QL label ladder, 'contributor_label' (ql-contributor-label): one row per (rater, label).
-- The label-keyed twin of level_contributor.sql - same grouping plus `label` in the key -
-- so a project can publish per-question / per-label scores per rater (the need that
-- motivated it: the Churchill double-review feeds, where each "question" is a label).
--
-- Rules of the label ladder (2026-09, user decisions - see CLAUDE.md "label ladder"):
--   * jobs_total / jobs_correct are ALWAYS NULL. A job spans several label rows, so a
--     per-label job counter would double count the moment anyone sums across labels
--     (same reason level_label.sql nulls them). The columns are kept - as typed NULLs -
--     so the column set stays parallel to the twin level.
--   * score is therefore label-based for EVERY base: the halo/audit rule
--     COALESCE(score_job, score_label) collapses to score_label because score_job has
--     no input here. `accuracy` == score_label as well. Not a bug - rule above.
--   * No target panel (project_objective_target / is_above_target): targets are
--     per-objective, never per-label, so nothing honest can be computed at this grain.
--
-- Everything else mirrors level_contributor.sql: distinct counters from the fact,
-- MAX()'d objective attributes (a rater belongs to one objective in practice; the SQL
-- doesn't group on it, and neither does this), primary-metric selection by
-- pipeline_metric.
--
-- Reads temp table `fact` only (fact_job is deliberately not joined). Placeholders: {base}
--
-- Cross-reference: preaggregated_engine.py mirrors this level for PREAGGREGATED projects
-- (LEVEL_COLUMN_ORDER["contributor_label"], _rollup() with the label chain,
-- derive_label_level_from_twin() for the degenerate label=NULL case) - keep in sync.
WITH label_side AS (
    SELECT
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        reporting_week,
        rater_id,
        label,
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
    GROUP BY pipeline_project_id, reporting_week, rater_id, label
),
scored AS (
    SELECT
        label_side.*,
        CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END AS score_label
    FROM label_side
)
SELECT
    mercury_project_id,
    segment,
    pipeline_project_id,
    reporting_week,
    rater_id,
    label,
    project_objective_id,
    project_objective_name,
    market,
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
    -- always NULL at label grain (header comment) - '{base}' is irrelevant here.
    NULL::DOUBLE AS jobs_total,
    NULL::DOUBLE AS jobs_correct,

    -- score: primary metric selected by pipeline_metric (case-insensitive); accuracy,
    -- agreement, blank and unrecognised values fall back to score_label for every base.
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
        ELSE score_label
    END AS score,
    score_label AS accuracy,
    CASE WHEN tp + fp = 0 THEN NULL ELSE tp / (tp + fp) END AS precision,
    CASE WHEN tp + fn = 0 THEN NULL ELSE tp / (tp + fn) END AS recall,
    CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END AS f1,
    CASE WHEN labels_total = 0 THEN NULL ELSE labels_exact / labels_total END AS exact_agreement,
    CASE WHEN labels_total = 0 THEN NULL ELSE labels_relative / labels_total END AS relative_agreement,

    pipeline_base,
    pipeline_metric
FROM scored
ORDER BY pipeline_project_id, reporting_week, rater_id, label
