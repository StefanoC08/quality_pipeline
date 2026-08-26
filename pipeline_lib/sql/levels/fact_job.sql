-- Shared job-grain intermediate: one row per (job, rater), derived from the fact table.
-- jobs_correct follows the legacy convention: the job override score where the base
-- provides one (halo/audit, continuous values admitted), otherwise the weighted
-- fraction of correct labels in the job (weight_correct/weight_total) - a rational
-- number that preserves partial correctness instead of an all-or-nothing gate.
--
-- Reads the temp table `fact` created by runner.py. No placeholders.
SELECT
    ANY_VALUE(mercury_project_id) AS mercury_project_id,
    ANY_VALUE(segment) AS segment,
    pipeline_project_id,
    reporting_week,
    ANY_VALUE(audit_queue_name) AS audit_queue_name,
    ANY_VALUE(rating_queue_name) AS rating_queue_name,
    job_id,
    rater_id,
    MAX(project_objective_id) AS project_objective_id,
    MAX(project_objective_name) AS project_objective_name,
    MAX(market) AS market,
    BOOL_OR(market_overridden) AS market_overridden,
    COUNT(DISTINCT auditor_id) AS auditors_distinct,

    -- jobs_total counts SCORABLE jobs: an override score exists (halo/audit) or at least
    -- one determined label does (multi/ordm). A job whose labels all lack consensus has
    -- jobs_total = 0 - it stays visible here and in jobs_distinct, but contributes
    -- nothing to any job-based score.
    CASE
        WHEN AVG(job_override_score) IS NOT NULL OR SUM(labels_total) > 0 THEN 1.0
        ELSE 0.0
    END AS jobs_total,
    COALESCE(
        AVG(job_override_score),
        CASE
            WHEN SUM(labels_total) = 0 THEN 0.0
            -- weighted fraction, not a gate: a weight=0 label contributes to neither
            -- side, and a partially-correct job (e.g. 9/10 weighted labels correct)
            -- yields 0.9 here instead of collapsing to 0.0 - same counters score_label
            -- uses, kept as a rational number so downstream SUM(jobs_correct)/SUM(jobs_total)
            -- rollups stay a true weighted average instead of a fraction of fully-correct jobs.
            WHEN SUM(weight_total) = 0 THEN 1.0
            ELSE SUM(weight_correct) / SUM(weight_total)
        END
    ) AS jobs_correct,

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
    ANY_VALUE(pipeline_metric) AS pipeline_metric,
    ANY_VALUE(pipeline_project_target) AS pipeline_project_target
FROM fact
GROUP BY pipeline_project_id, reporting_week, job_id, rater_id
