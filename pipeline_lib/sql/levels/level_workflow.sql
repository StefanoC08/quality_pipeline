-- QL level 5 'workflow' (= segment): one row per (pipeline_project_id, week).
-- The masterfile has one row per project-segment, so this is the per-masterfile-row
-- rollup; the pipeline_project_id key already carries the n<digit> segment suffix.
-- NOTE: this "workflow" is the segment concept - NOT the queue/workflow column of eval,
-- which lives on as `audit_queue_name` at levels 1-2 and as audit_queues_distinct here.
--
-- raters_above_target is NOT computed at this grain (targets are per-objective; a
-- cross-objective count is a documented future extension).
--
-- Reads temp tables `fact` and `fact_job`. Placeholders: {base}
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

        COUNT(DISTINCT rater_id) AS contributors_active,
        COUNT(DISTINCT job_id) AS jobs_distinct,
        COUNT(DISTINCT auditor_id) AS auditors_distinct,
        COUNT(DISTINCT audit_queue_name) AS audit_queues_distinct,
        COUNT(DISTINCT rating_queue_name) AS rating_queues_distinct,
        COUNT(DISTINCT project_objective_id) AS objectives_distinct,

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
    GROUP BY pipeline_project_id, reporting_week
),
job_side AS (
    SELECT
        pipeline_project_id,
        reporting_week,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY pipeline_project_id, reporting_week
)
SELECT
    l.mercury_project_id,
    l.segment,
    l.pipeline_project_id,
    l.reporting_week,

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
        WHEN 'precision' THEN CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END
        WHEN 'recall' THEN CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END
        WHEN 'exact' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
        WHEN 'exact agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
        WHEN 'relative' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
        WHEN 'relative agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
        ELSE CASE
            WHEN '{base}' IN ('halo', 'audit')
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
        WHEN '{base}' IN ('halo', 'audit')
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

    l.pipeline_base,
    l.pipeline_metric
FROM label_side l
LEFT JOIN job_side j
  USING (pipeline_project_id, reporting_week)
ORDER BY l.pipeline_project_id, l.reporting_week
