-- Post-consensus fact for base 'ordm' (multi-review ordinal): one row per (job, rater, label).
--
-- Same consensus chain as fact_multi, plus the ordinal agreement flags:
--   labels_exact    = response equals the consensus
--   labels_relative = response off by exactly 1 (and not exact)
--   labels_correct  = response within +/- 1 of the consensus (exact OR relative)
-- TRY_CAST keeps non-numeric responses from erroring: they count as not-relative,
-- matching the legacy templates.
--
-- Agreement unit (DSL `agreement_unit`, {agreement_unit}): 'label' (default) leaves
-- job_override_score NULL, so scores are label-based. 'job' emits job_override_score = 1/0 per
-- (job, rater): 1 only when EVERY label of the job agrees with its consensus (within tolerance),
-- 0 otherwise; NULL - the job is not scorable (fact_job gives it jobs_total = 0) - when any of
-- the rater's labels has no consensus (agreement can then be neither confirmed nor denied).
--
-- Market (2026-11, Mercury deprecated): `market` is the objective-grain KEY downstream
-- (SRT id -> market via the Falcon roster, frozen at transform time) and is never NULL
-- here: blank/NULL (old parquet with no frozen market and no market_map hit) becomes
-- 'UNMAPPED'. project_objective_id/_name are INFORMATIONAL only (the Mercury PO of the
-- rater's roster row), never a key.
--
-- Rendered by runner.py with: {input_path}, {consensus_rule} ('majority' | 'plurality' | 'plurality_median' | 'precomputed'),
-- {agreement_unit} ('label' | 'job').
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
label_medians AS (
    -- median of ALL the responses of a (job, label); NULL when the label is not numeric
    -- (e.g. Yes/No), which is what keeps the median tie-break away from non-ordinal labels.
    SELECT pipeline_project_id, job_id, label,
           MEDIAN(TRY_CAST(rater_response AS DOUBLE)) AS median_response
    FROM kept
    GROUP BY pipeline_project_id, job_id, label
),
label_ranked AS (
    SELECT o.*,
        m.median_response,
        MAX(o.response_count) OVER w AS top_count,
        COUNT(*) FILTER (WHERE o.response_count = MAX_TOP.top_count) OVER w AS tied_n,
        ROW_NUMBER() OVER (
            PARTITION BY o.pipeline_project_id, o.job_id, o.label
            ORDER BY CASE WHEN o.response_count = MAX_TOP.top_count THEN 0 ELSE 1 END,
                     ABS(TRY_CAST(o.rater_response AS DOUBLE) - m.median_response),
                     TRY_CAST(o.rater_response AS DOUBLE)
        ) AS pick_rank
    FROM label_occurrences o
    JOIN label_medians m USING (pipeline_project_id, job_id, label)
    JOIN (
        SELECT pipeline_project_id, job_id, label, MAX(response_count) AS top_count
        FROM label_occurrences
        GROUP BY pipeline_project_id, job_id, label
    ) MAX_TOP USING (pipeline_project_id, job_id, label)
    WINDOW w AS (PARTITION BY o.pipeline_project_id, o.job_id, o.label)
),
label_final_decision AS (
    SELECT *,
        -- majority rule (default): strict > 50% of the responses.
        -- plurality rule (DSL `consensus_rule: plurality`): the most frequent response,
        -- provided it is UNIQUE - a tie for first place leaves the label without consensus.
        -- plurality_median: as plurality, but a tie for first place is broken by picking the
        -- tied response closest to the median of all the job's responses (lowest value on equal
        -- distance); a label with no numeric median (Yes/No) keeps the tie unresolved.
        CASE
            WHEN '{consensus_rule}' IN ('plurality', 'plurality_median')
                THEN CASE WHEN response_count = top_count THEN 1 ELSE 0 END
            ELSE CASE WHEN response_count > (total_responses_count / 2) THEN 1 ELSE 0 END
        END AS majority,
        CASE
            WHEN '{consensus_rule}' = 'plurality' THEN
                CASE
                    WHEN total_responses_count >= 2
                         AND response_count = top_count
                         AND tied_n = 1 THEN 1
                    ELSE 0
                END
            WHEN '{consensus_rule}' = 'plurality_median' THEN
                CASE
                    WHEN total_responses_count >= 2
                         AND response_count = top_count
                         AND (tied_n = 1 OR (median_response IS NOT NULL AND pick_rank = 1)) THEN 1
                    ELSE 0
                END
            WHEN total_responses_count > 2 THEN 1
            WHEN total_responses_count = 2
                 AND response_count > (total_responses_count / 2) THEN 1
            ELSE 0
        END AS is_there_consensus
    FROM label_ranked
),
label_correct AS (
    SELECT pipeline_project_id, job_id, label, rater_response AS consensus_response
    FROM label_final_decision
    WHERE '{consensus_rule}' <> 'precomputed'
      AND is_there_consensus = 1 AND majority = 1
    UNION ALL
    -- precomputed (DSL `consensus_rule: precomputed`): the transformer already resolved the
    -- consensus of each (job, label) - e.g. over every week of the project, which this query
    -- cannot see - and wrote it in auditor_response. A (job, label) without it has no consensus.
    SELECT pipeline_project_id, job_id, label, MAX(NULLIF(auditor_response, '')) AS consensus_response
    FROM kept
    WHERE '{consensus_rule}' = 'precomputed'
    GROUP BY pipeline_project_id, job_id, label
    HAVING MAX(NULLIF(auditor_response, '')) IS NOT NULL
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
),
job_outcome AS (
    SELECT pipeline_project_id, job_id, rater_id,
           CASE WHEN '{agreement_unit}' = 'job' AND MIN(determined) = 1.0
                THEN MIN(is_within_one) ELSE NULL END AS job_agree
    FROM flagged
    GROUP BY pipeline_project_id, job_id, rater_id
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
    COALESCE(NULLIF(COALESCE(NULLIF(f.market, ''), mm.market), ''), 'UNMAPPED') AS market,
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

    jo.job_agree AS job_override_score,

    f.pipeline_base,
    f.pipeline_metric,
    f.pipeline_project_target
FROM flagged f
JOIN auditors a
  USING (pipeline_project_id, job_id, rater_id, label)
JOIN job_outcome jo
  USING (pipeline_project_id, job_id, rater_id)
LEFT JOIN obj_map om
  ON f.rater_id = om.rater_id
LEFT JOIN market_map mm
  ON COALESCE(NULLIF(f.project_objective_id, ''), om.project_objective_id, 'UNMAPPED') = mm.project_objective_id
