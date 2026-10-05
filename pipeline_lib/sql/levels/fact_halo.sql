-- Post-consensus fact for base 'halo' (rubric penalty): one row per (job, rater, label),
-- where the label is the rubric name.
--
-- Halo correctness is job-level: job_override_score (0/1, or continuous when the module
-- uses the manual score as override). At label grain the rubric credit is the natural
-- fractional correctness: labels_correct = rubric_credit (floats admitted, per the
-- additive-counter contract), weight = the rubric factor. The job-level score flows
-- through job_override_score into fact_job, and 'halo'/'audit' bases prefer the
-- job-based score downstream.
--
-- Legacy halo templates dedup on (project, job, rater, auditor, job_override_score)
-- because rubric rows repeat the job columns; here the (job, rater, label) grain keeps
-- one row per rubric entry instead, and fact_job collapses them.
--
-- Rendered by runner.py with: {input_path}
WITH filtered AS (
    SELECT *
    FROM {input_path}
    WHERE label IS NOT NULL
      AND label <> ''
      AND label <> 'pipeline_error'
      AND job_override_score IS NOT NULL
),
dedup AS (
    SELECT *,
           -- Deterministic pick among duplicates (2026-10): the most recent audit wins
           -- (job_date, then auditor_id); the value columns only make the order total, so
           -- two conflicting audits with the same date and auditor resolve the same way on
           -- every run (stricter outcome first: is_label_correct false before true).
           -- Without an ORDER BY DuckDB kept an arbitrary row and the counters drifted by
           -- +/-1 between runs on identical raw data (Ogden EN-US, WE 2026-10-02).
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, label
               ORDER BY job_date DESC NULLS LAST, auditor_id DESC NULLS LAST,
                        is_label_correct ASC NULLS LAST, confusion_type ASC NULLS LAST,
                        job_override_score ASC NULLS LAST, rubric_credit ASC NULLS LAST,
                        weight ASC NULLS LAST, rater_response ASC NULLS LAST,
                        auditor_response ASC NULLS LAST
           ) AS row_num
    FROM filtered
),
kept AS (
    SELECT * FROM dedup WHERE row_num = 1
),
auditors AS (
    SELECT pipeline_project_id, job_id, rater_id, label,
           COUNT(DISTINCT NULLIF(auditor_id, '')) AS auditor_count
    FROM filtered
    GROUP BY pipeline_project_id, job_id, rater_id, label
)
SELECT
    k.mercury_project_id,
    k.segment,
    k.pipeline_project_id,
    k.reporting_week,
    k.audit_queue_name,
    k.rating_queue_name,
    k.rating_queue_id,
    k.job_id,
    k.rater_id,
    k.label,
    COALESCE(NULLIF(k.project_objective_id, ''), om.project_objective_id, 'UNMAPPED') AS project_objective_id,
    COALESCE(NULLIF(k.project_objective_name, ''), om.project_objective_name, 'UNMAPPED') AS project_objective_name,
    COALESCE(NULLIF(k.market, ''), mm.market) AS market,
    COALESCE(k.market_overridden, false) AS market_overridden,
    k.auditor_id,
    a.auditor_count,
    k.rater_response,
    k.auditor_response AS reference_response,

    1.0 AS labels_total,
    COALESCE(
        CASE WHEN k.is_label_correct THEN 1.0 WHEN NOT k.is_label_correct THEN 0.0 END,
        k.rubric_credit,
        0.0
    ) AS labels_correct,
    CASE WHEN k.confusion_type = 'TP' THEN 1.0 ELSE 0.0 END AS tp,
    CASE WHEN k.confusion_type = 'FP' THEN 1.0 ELSE 0.0 END AS fp,
    CASE WHEN k.confusion_type = 'TN' THEN 1.0 ELSE 0.0 END AS tn,
    CASE WHEN k.confusion_type = 'FN' THEN 1.0 ELSE 0.0 END AS fn,
    0.0 AS labels_exact,     -- ordm only
    0.0 AS labels_relative,  -- ordm only
    COALESCE(k.weight, 1.0) AS weight_total,
    COALESCE(k.weight, 1.0) * COALESCE(
        CASE WHEN k.is_label_correct THEN 1.0 WHEN NOT k.is_label_correct THEN 0.0 END,
        k.rubric_credit,
        0.0
    ) AS weight_correct,

    k.job_override_score,

    k.pipeline_base,
    k.pipeline_metric,
    k.pipeline_project_target
FROM kept k
JOIN auditors a
  USING (pipeline_project_id, job_id, rater_id, label)
LEFT JOIN obj_map om
  ON k.rater_id = om.rater_id
LEFT JOIN market_map mm
  ON COALESCE(NULLIF(k.project_objective_id, ''), om.project_objective_id, 'UNMAPPED') = mm.project_objective_id
