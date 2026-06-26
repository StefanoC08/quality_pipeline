-- Dedupe
WITH renamed AS (
    SELECT *,
        pipeline_project_id AS project_id,
        label AS parent_label
    FROM {input_path}
),
alldata AS (
    SELECT
        *,
        reporting_week AS week_ending
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY project_id, job_id, rater_id, parent_label
               ) AS row_num
        FROM renamed
        WHERE parent_label IS NOT NULL
          AND parent_label <> ''
          AND parent_label <> 'pipeline_error'
    ) t
    WHERE row_num = 1
)
,
label_occurrences AS (
    SELECT
        project_id,
        job_id,
        parent_label,
        rater_response,
        COUNT(*) AS response_count,
        SUM(COUNT(*)) OVER (PARTITION BY project_id, job_id, parent_label) AS total_responses_count
    FROM alldata
    GROUP BY project_id, job_id, parent_label, rater_response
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
    SELECT project_id, job_id, parent_label, rater_response AS consensus_response
    FROM label_final_decision
    WHERE is_correct = 1
)
,
compare_response AS (
    SELECT
        M.week_ending,
        M.project_id,
        M.workflow,
        M.rater_id,
        M.job_id,
        M.parent_label,
        M.weight AS label_weight,
        M.rater_response,
        L.consensus_response,
        CASE WHEN L.consensus_response IS NOT NULL THEN 1 ELSE 0 END AS is_label_determined,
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
    LEFT JOIN label_correct L USING (project_id, job_id, parent_label)
)
,
ordinal_jobs_labels AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        job_id,
        parent_label,
        label_weight,
        rater_response,
        consensus_response AS ground_truth_consensus,
        is_label_determined AS has_ground_truth_consensus,
        is_label_exact,
        is_label_relative,
        is_label_correct
    FROM compare_response
)
,

-- Errors: responses that fall outside the +/- 1 window around consensus
label_error_count AS (
    SELECT
        week_ending,
        project_id,
        parent_label,
        rater_response,
        ground_truth_consensus AS ground_truth,
        ABS(TRY_CAST(rater_response AS INTEGER) - TRY_CAST(ground_truth_consensus AS INTEGER)) AS ordinal_distance,
        COUNT(*) AS error_count
    FROM ordinal_jobs_labels
    WHERE has_ground_truth_consensus = 1 AND is_label_correct = 0
    GROUP BY week_ending, project_id, parent_label, rater_response, ground_truth_consensus
)
,
label_error_contribution AS (
    SELECT
        week_ending,
        project_id,
        parent_label,
        COALESCE(NULLIF(rater_response, ''), '<empty>') AS rater_response,
        COALESCE(NULLIF(ground_truth, ''), '<empty>') AS ground_truth,
        ordinal_distance,
        error_count,
        SUM(error_count) OVER (PARTITION BY week_ending, project_id, parent_label)::INT AS weekly_label_error_count,
        error_count / SUM(error_count) OVER (PARTITION BY week_ending, project_id, parent_label)::FLOAT AS weekly_error_contribution
    FROM label_error_count
)

SELECT * FROM label_error_contribution
