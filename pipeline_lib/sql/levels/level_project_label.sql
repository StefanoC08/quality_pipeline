-- QL label ladder, 'project_label' (ql-project-label): one row per (mercury project,
-- week, label), rolled up ACROSS sibling segments exactly like level_project.sql (the
-- runner feeds it the union of every sibling segment's parquet; mercury_project_id is
-- frozen into every eval row).
--
-- Rules of the label ladder (2026-09 - full rationale in level_contributor_label.sql):
--   * jobs_total / jobs_correct ALWAYS NULL (a job spans several labels).
--   * score is label-based for every base (score_job has no input); accuracy == score_label.
--   * No target panel (targets are per-objective, not per-label).
--
-- objectives_distinct counts DISTINCT market since 2026-11 (objective = market).
--
-- Reads temp table `fact` only. Placeholders: {base}
--
-- Cross-reference: preaggregated_engine.py mirrors this level (LEVEL_COLUMN_ORDER
-- ["project_label"], _rollup() label chain, derive_label_level_from_twin()); the
-- PREAGGREGATED path writes it only for single-segment projects (sibling guard).
WITH label_side AS (
    SELECT
        mercury_project_id,
        reporting_week,
        label,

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
    GROUP BY mercury_project_id, reporting_week, label
),
scored AS (
    SELECT
        label_side.*,
        CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END AS score_label
    FROM label_side
)
SELECT
    mercury_project_id,
    reporting_week,
    label,

    segments_distinct,
    contributors_active,
    jobs_distinct,
    auditors_distinct,
    audit_queues_distinct,
    rating_queues_distinct,
    objectives_distinct,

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
ORDER BY mercury_project_id, reporting_week, label
