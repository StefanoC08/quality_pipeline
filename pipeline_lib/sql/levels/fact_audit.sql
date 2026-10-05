-- Post-consensus fact for base 'audit': one row per (job, rater, label).
--
-- Absorbs, once, the machinery every legacy audit template repeats:
--   * the ROW_NUMBER() dedup over (pipeline_project_id, job_id, rater_id, label)
--   * the label validity filter (NULL / '' / 'pipeline_error', auditor present)
-- Objective/market resolution: the column frozen at transform time wins; the cache view
-- (obj_map / market_map, registered by runner.py) is the fallback for parquet written
-- before the columns existed (read as NULL via union_by_name); UNMAPPED last. A frozen
-- 'UNMAPPED' stays UNMAPPED - revisiting the past requires an explicit backfill.
--
-- Rendered by runner.py with: {input_path}
WITH filtered AS (
    SELECT *
    FROM {input_path}
    WHERE label IS NOT NULL
      AND label <> ''
      AND label <> 'pipeline_error'
      AND auditor_id <> ''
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
-- auditor_count is computed over the PRE-dedup rows: how many distinct auditors judged
-- this (job, rater, label), not how many survived the dedup.
auditors AS (
    SELECT pipeline_project_id, job_id, rater_id, label,
           COUNT(DISTINCT auditor_id) AS auditor_count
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

    -- additive counters (float: weights admitted)
    1.0 AS labels_total,
    -- rubric_credit, when present, is a partial-credit fraction that overrides the plain
    -- boolean (e.g. a multiselect-overlap label via transformer_utils.apply_multiselect_overlap -
    -- same contract as fact_halo.sql's rubric rows, just with the priority flipped since
    -- is_label_correct is always a real boolean here, never NULL).
    COALESCE(k.rubric_credit, CASE WHEN k.is_label_correct THEN 1.0 ELSE 0.0 END) AS labels_correct,
    CASE WHEN k.confusion_type = 'TP' THEN 1.0 ELSE 0.0 END AS tp,
    CASE WHEN k.confusion_type = 'FP' THEN 1.0 ELSE 0.0 END AS fp,
    CASE WHEN k.confusion_type = 'TN' THEN 1.0 ELSE 0.0 END AS tn,
    CASE WHEN k.confusion_type = 'FN' THEN 1.0 ELSE 0.0 END AS fn,
    0.0 AS labels_exact,     -- ordm only
    0.0 AS labels_relative,  -- ordm only
    COALESCE(k.weight, 1.0) AS weight_total,
    COALESCE(k.weight, 1.0) * COALESCE(k.rubric_credit, CASE WHEN k.is_label_correct THEN 1.0 ELSE 0.0 END) AS weight_correct,

    -- carried through for fact_job (job grain aggregation)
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
