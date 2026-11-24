-- Post-consensus fact for base 'multi': one row per (job, rater, label).
--
-- Absorbs, once, the consensus chain every legacy multi template duplicates:
--   label_occurrences -> majority -> consensus -> final_decision -> compare_response.
-- Consensus is computed on the deduped rows and includes the rater's own response,
-- exactly like the legacy templates. A label with no consensus stays in the fact with
-- labels_total = 0 (visible, but contributing nothing to any score).
--
-- Market (2026-11, Mercury deprecated): `market` is the objective-grain KEY downstream
-- (SRT id -> market via the Falcon roster, frozen at transform time) and is never NULL
-- here: blank/NULL (old parquet with no frozen market and no market_map hit) becomes
-- 'UNMAPPED'. project_objective_id/_name are INFORMATIONAL only (the Mercury PO of the
-- rater's roster row), never a key.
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
           -- Deterministic dedup (2026-11-17): without ORDER BY the surviving duplicate
           -- was arbitrary and the counters changed run to run on the same parquet. Keep
           -- the most recent audit (job_date, then content_week), then a total order on
           -- every column the fact reads, so identical input always gives identical output.
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, label
               ORDER BY job_date DESC NULLS LAST, content_week DESC NULLS LAST,
                        auditor_id NULLS LAST, auditor_response NULLS LAST,
                        rater_response NULLS LAST, is_label_correct NULLS LAST,
                        confusion_type NULLS LAST, weight NULLS LAST, rubric_credit NULLS LAST,
                        job_override_score NULLS LAST, rating_queue_id NULLS LAST,
                        rating_queue_name NULLS LAST, audit_queue_name NULLS LAST,
                        market NULLS LAST, project_objective_id NULLS LAST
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
    COALESCE(NULLIF(COALESCE(NULLIF(k.market, ''), mm.market), ''), 'UNMAPPED') AS market,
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
