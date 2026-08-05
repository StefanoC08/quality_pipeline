-- QL level 1 'label': the post-consensus fact exposed with the shared metric block.
-- One row per (job, rater, label). Job counters are NULL at this grain: a job spans
-- multiple label rows, so summing a per-label jobs_total would double count.
--
-- Reads the temp table `fact`. Placeholders: {base}
SELECT
    mercury_project_id,
    segment,
    pipeline_project_id,
    reporting_week,
    audit_queue_name,
    rating_queue_name,
    job_id,
    rater_id,
    label,
    project_objective_id,
    project_objective_name,
    market,
    market_overridden,
    auditor_count,
    rater_response,
    reference_response,

    labels_total,
    labels_correct,
    tp, fp, tn, fn,
    labels_exact,
    labels_relative,
    weight_total,
    weight_correct,
    NULL::DOUBLE AS jobs_total,
    NULL::DOUBLE AS jobs_correct,

    -- derived metrics, recomputed from the counters (never averaged)
    CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END AS score_label,
    NULL::DOUBLE AS score_job,
    CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END AS score,
    CASE WHEN tp + fp = 0 THEN NULL ELSE tp / (tp + fp) END AS precision,
    CASE WHEN tp + fn = 0 THEN NULL ELSE tp / (tp + fn) END AS recall,
    CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END AS f1,

    pipeline_base,
    pipeline_metric
FROM fact
ORDER BY pipeline_project_id, reporting_week, job_id, rater_id, label
