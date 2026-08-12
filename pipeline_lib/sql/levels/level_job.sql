-- QL level 2 'job': one row per (job, rater), the exact aggregate of level 1.
--
-- Reads the temp table `fact_job` created by runner.py. Placeholders: {base}
SELECT
    mercury_project_id,
    segment,
    pipeline_project_id,
    reporting_week,
    audit_queue_name,
    rating_queue_name,
    job_id,
    rater_id,
    project_objective_id,
    project_objective_name,
    market,
    market_overridden,
    auditors_distinct,

    labels_total,
    labels_correct,
    tp, fp, tn, fn,
    labels_exact,
    labels_relative,
    weight_total,
    weight_correct,
    jobs_total,
    jobs_correct,

    CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END AS score_label,
    CASE WHEN jobs_total = 0 THEN NULL ELSE jobs_correct / jobs_total END AS score_job,
    CASE WHEN labels_total = 0 THEN NULL ELSE labels_exact / labels_total END AS exact_agreement,
    CASE WHEN labels_total = 0 THEN NULL ELSE labels_relative / labels_total END AS relative_agreement,
    -- score: primary metric selected by pipeline_metric (case-insensitive); accuracy,
    -- agreement, blank and unrecognised values all fall back to the base-dependent
    -- job/label rule below (unchanged from before this metric was made selectable).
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
            WHEN '{base}' IN ('halo', 'audit')
            THEN COALESCE(
                CASE WHEN jobs_total = 0 THEN NULL ELSE jobs_correct / jobs_total END,
                CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END
            )
            ELSE CASE WHEN weight_total = 0 THEN NULL ELSE weight_correct / weight_total END
        END
    END AS score,
    CASE WHEN tp + fp = 0 THEN NULL ELSE tp / (tp + fp) END AS precision,
    CASE WHEN tp + fn = 0 THEN NULL ELSE tp / (tp + fn) END AS recall,
    CASE WHEN 2 * tp + fp + fn = 0 THEN NULL ELSE 2 * tp / (2 * tp + fp + fn) END AS f1,

    pipeline_base,
    pipeline_metric
FROM fact_job
ORDER BY pipeline_project_id, reporting_week, job_id, rater_id
