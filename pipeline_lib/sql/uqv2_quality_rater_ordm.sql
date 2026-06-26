-- Dedupe
WITH dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, label
           ) AS row_num
    FROM {input_path}
    WHERE label IS NOT NULL
      AND label <> ''
      AND label <> 'pipeline_error'
)
,
alldata AS (
    SELECT * FROM dedup WHERE row_num = 1
)
,
label_occurrences AS (
    SELECT
        pipeline_project_id,
        job_id,
        label,
        rater_response,
        COUNT(*) AS response_count,
        SUM(COUNT(*)) OVER (PARTITION BY pipeline_project_id, job_id, label) AS total_responses_count
    FROM alldata
    GROUP BY pipeline_project_id, job_id, label, rater_response
)
,
label_majority AS (
    SELECT *,
        CASE WHEN response_count > (total_responses_count / 2) THEN 1 ELSE 0 END AS majority
    FROM label_occurrences
)
,
label_consensus AS (
    SELECT *,
        CASE
            WHEN total_responses_count > 2 THEN 1
            WHEN total_responses_count = 2 AND majority = 1 THEN 1
            ELSE 0
        END AS is_there_consensus
    FROM label_majority
)
,
label_final_decision AS (
    SELECT *,
        CASE
            WHEN is_there_consensus = 0 THEN NULL
            WHEN is_there_consensus = 1 AND majority = 1 THEN 1
            ELSE 0
        END AS is_correct
    FROM label_consensus
)
,
label_correct AS (
    SELECT pipeline_project_id, job_id, label, rater_response AS consensus_response
    FROM label_final_decision
    WHERE is_correct = 1
)
,
compare_response AS (
    SELECT
        M.reporting_week,
        M.mercury_project_id,
        M.segment,
        M.pipeline_project_id,
        M.content_week,
        M.queue_id,
        M.queue_name,
        M.workflow,
        M.rater_id,
        M.auditor_id,
        M.job_id,
        M.scoring_methodology,
        M.pipeline_base,
        M.pipeline_methodology,
        M.pipeline_metric,
        M.label,
        M.weight,
        M.rater_response,
        L.consensus_response,
        CASE WHEN L.consensus_response IS NOT NULL THEN 1 ELSE 0 END AS has_ground_truth_consensus,
        -- Exact agreement
        CASE
            WHEN L.consensus_response IS NULL THEN NULL
            WHEN M.rater_response = L.consensus_response THEN 1
            ELSE 0
        END AS is_label_exact,
        -- Relative agreement: off by exactly 1 (not exact)
        CASE
            WHEN L.consensus_response IS NULL THEN NULL
            WHEN M.rater_response = L.consensus_response THEN 0
            WHEN ABS(TRY_CAST(M.rater_response AS INTEGER) - TRY_CAST(L.consensus_response AS INTEGER)) = 1 THEN 1
            ELSE 0
        END AS is_label_relative,
        -- Combined agreement: exact or within +/- 1
        CASE
            WHEN L.consensus_response IS NULL THEN NULL
            WHEN ABS(TRY_CAST(M.rater_response AS INTEGER) - TRY_CAST(L.consensus_response AS INTEGER)) <= 1 THEN 1
            ELSE 0
        END AS is_label_correct
    FROM alldata M
    LEFT JOIN label_correct L USING (pipeline_project_id, job_id, label)
)
,
-- collapse the per-label rows up to one row per rater per job
rater_job_agg AS (
    SELECT
        reporting_week,
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        ANY_VALUE(content_week) AS content_week,
        ANY_VALUE(queue_id) AS queue_id,
        ANY_VALUE(queue_name) AS queue_name,
        workflow,
        rater_id,
        ANY_VALUE(auditor_id) AS auditor_id,
        job_id,
        ANY_VALUE(scoring_methodology) AS scoring_methodology,
        ANY_VALUE(pipeline_base) AS pipeline_base,
        ANY_VALUE(pipeline_methodology) AS pipeline_methodology,
        ANY_VALUE(pipeline_metric) AS pipeline_metric,

        SUM(weight * has_ground_truth_consensus) AS tot_labels,
        SUM(weight * has_ground_truth_consensus * is_label_correct) AS correct_labels
    FROM compare_response
    GROUP BY reporting_week, pipeline_project_id, workflow, rater_id, job_id
)

,
-- REPORT: collapse the per-job rows up to one row per rater
final_report AS (
    SELECT
        reporting_week,
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        ANY_VALUE(content_week) AS content_week,
        ANY_VALUE(queue_id) AS queue_id,
        ANY_VALUE(queue_name) AS queue_name,
        workflow,
        rater_id,
        COUNT(DISTINCT auditor_id) AS auditor_count,
        ANY_VALUE(scoring_methodology) AS scoring_methodology,
        ANY_VALUE(pipeline_base) AS pipeline_base,
        ANY_VALUE(pipeline_methodology) AS pipeline_methodology,
        ANY_VALUE(pipeline_metric) AS pipeline_metric,

        COUNT(*) AS jobs_audited,
        SUM(tot_labels) AS tot_labels,
        SUM(correct_labels) AS correct_labels,
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count,

        CASE WHEN SUM(tot_labels) = 0 THEN NULL ELSE SUM(correct_labels) / SUM(tot_labels)::FLOAT END AS rater_score,
        NULL::FLOAT AS rater_f1score,
        NULL::FLOAT AS rater_precision,
        NULL::FLOAT AS rater_recall
    FROM rater_job_agg
    GROUP BY reporting_week, pipeline_project_id, workflow, rater_id
)

SELECT * FROM final_report
