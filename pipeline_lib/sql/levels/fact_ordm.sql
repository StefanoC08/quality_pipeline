-- Post-consensus fact for base 'ordm' (multi-review ordinal): one row per (job, rater, label).
--
-- Same consensus chain as fact_multi, plus the ordinal agreement flags:
--   labels_exact    = response equals the consensus
--   labels_relative = response off by exactly 1 (and not exact)
--   labels_correct  = response within +/- 1 of the consensus (exact OR relative)
-- TRY_CAST keeps non-numeric responses from erroring: they count as not-relative,
-- matching the legacy templates.
--
-- Rendered by runner.py with: {input_path}
WITH filtered AS (
    SELECT *
    FROM {input_path}
    WHERE label IS NOT NULL
      AND label <> ''
      AND label <> 'pipeline_error'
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
),
label_occurrences AS (
    SELECT
        pipeline_project_id,
        job_id,
        label,
        rater_response,
        COUNT(*) AS response_count,
        SUM(COUNT(*)) OVER (PARTITION BY pipeline_project_id, job_id, label) AS total_responses_count
    FROM kept
    GROUP BY pipeline_project_id, job_id, label, rater_response
),
label_final_decision AS (
    SELECT *,
        CASE WHEN response_count > (total_responses_count / 2) THEN 1 ELSE 0 END AS majority,
        CASE
            WHEN total_responses_count > 2 THEN 1
            WHEN total_responses_count = 2
                 AND response_count > (total_responses_count / 2) THEN 1
            ELSE 0
        END AS is_there_consensus
    FROM label_occurrences
),
label_correct AS (
    SELECT pipeline_project_id, job_id, label, rater_response AS consensus_response
    FROM label_final_decision
    WHERE is_there_consensus = 1 AND majority = 1
),
flagged AS (
    SELECT
        k.*,
        c.consensus_response,
        CASE WHEN c.consensus_response IS NOT NULL THEN 1.0 ELSE 0.0 END AS determined,
        CASE WHEN k.rater_response = c.consensus_response THEN 1.0 ELSE 0.0 END AS is_exact,
        CASE
            WHEN k.rater_response = c.consensus_response THEN 0.0
            WHEN ABS(TRY_CAST(k.rater_response AS INTEGER) - TRY_CAST(c.consensus_response AS INTEGER)) = 1 THEN 1.0
            ELSE 0.0
        END AS is_relative,
        CASE
            WHEN ABS(TRY_CAST(k.rater_response AS INTEGER) - TRY_CAST(c.consensus_response AS INTEGER)) <= 1 THEN 1.0
            WHEN k.rater_response = c.consensus_response THEN 1.0
            ELSE 0.0
        END AS is_within_one
    FROM kept k
    LEFT JOIN label_correct c
      USING (pipeline_project_id, job_id, label)
)
SELECT
    f.mercury_project_id,
    f.segment,
    f.pipeline_project_id,
    f.reporting_week,
    f.audit_queue_name,
    f.rating_queue_name,
    f.rating_queue_id,
    f.job_id,
    f.rater_id,
    f.label,
    COALESCE(NULLIF(f.project_objective_id, ''), om.project_objective_id, 'UNMAPPED') AS project_objective_id,
    COALESCE(NULLIF(f.project_objective_name, ''), om.project_objective_name, 'UNMAPPED') AS project_objective_name,
    COALESCE(NULLIF(f.market, ''), mm.market) AS market,
    COALESCE(f.market_overridden, false) AS market_overridden,
    f.auditor_id,
    a.auditor_count,
    f.rater_response,
    f.consensus_response AS reference_response,

    f.determined AS labels_total,
    f.determined * f.is_within_one AS labels_correct,
    0.0 AS tp,
    0.0 AS fp,
    0.0 AS tn,
    0.0 AS fn,
    f.determined * f.is_exact AS labels_exact,
    f.determined * f.is_relative AS labels_relative,
    f.determined * COALESCE(f.weight, 1.0) AS weight_total,
    f.determined * f.is_within_one * COALESCE(f.weight, 1.0) AS weight_correct,

    NULL::DOUBLE AS job_override_score,

    f.pipeline_base,
    f.pipeline_metric,
    f.pipeline_project_target
FROM flagged f
JOIN auditors a
  USING (pipeline_project_id, job_id, rater_id, label)
LEFT JOIN obj_map om
  ON f.rater_id = om.rater_id
LEFT JOIN market_map mm
  ON COALESCE(NULLIF(f.project_objective_id, ''), om.project_objective_id, 'UNMAPPED') = mm.project_objective_id
