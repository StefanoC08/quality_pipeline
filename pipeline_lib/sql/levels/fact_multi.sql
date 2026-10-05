-- Post-consensus fact for base 'multi': one row per (job, rater, label).
--
-- Absorbs, once, the consensus chain every legacy multi template duplicates:
--   label_occurrences -> majority -> consensus -> final_decision -> compare_response.
-- Consensus is computed on the deduped rows and includes the rater's own response,
-- exactly like the legacy templates. A label with no consensus stays in the fact with
-- labels_total = 0 (visible, but contributing nothing to any score).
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
    c.consensus_response AS reference_response,

    -- determined labels only: no consensus -> the row counts 0 everywhere
    CASE WHEN c.consensus_response IS NOT NULL THEN 1.0 ELSE 0.0 END AS labels_total,
    CASE WHEN c.consensus_response IS NOT NULL AND k.rater_response = c.consensus_response THEN 1.0 ELSE 0.0 END AS labels_correct,
    0.0 AS tp,
    0.0 AS fp,
    0.0 AS tn,
    0.0 AS fn,
    0.0 AS labels_exact,     -- ordm only
    0.0 AS labels_relative,  -- ordm only
    CASE WHEN c.consensus_response IS NOT NULL THEN COALESCE(k.weight, 1.0) ELSE 0.0 END AS weight_total,
    CASE WHEN c.consensus_response IS NOT NULL AND k.rater_response = c.consensus_response THEN COALESCE(k.weight, 1.0) ELSE 0.0 END AS weight_correct,

    NULL::DOUBLE AS job_override_score,

    k.pipeline_base,
    k.pipeline_metric,
    k.pipeline_project_target
FROM kept k
JOIN auditors a
  USING (pipeline_project_id, job_id, rater_id, label)
LEFT JOIN label_correct c
  USING (pipeline_project_id, job_id, label)
LEFT JOIN obj_map om
  ON k.rater_id = om.rater_id
LEFT JOIN market_map mm
  ON COALESCE(NULLIF(k.project_objective_id, ''), om.project_objective_id, 'UNMAPPED') = mm.project_objective_id
