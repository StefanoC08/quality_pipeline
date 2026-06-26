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
project_target AS (
    SELECT week_ending, project_id, workflow, AVG(pipeline_project_target)::FLOAT AS target_goal
    FROM alldata
    GROUP BY week_ending, project_id, workflow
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


-- Jobs correct per rater per label
rater_correct_jobs_labels AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        parent_label,
        SUM(label_weight * has_ground_truth_consensus) AS tot_labels,
        SUM(label_weight * has_ground_truth_consensus * is_label_correct) AS correct_labels,
        SUM(label_weight * has_ground_truth_consensus * is_label_exact) AS exact_labels,
        SUM(label_weight * has_ground_truth_consensus * is_label_relative) AS relative_labels,
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count
    FROM ordinal_jobs_labels
    GROUP BY week_ending, project_id, workflow, rater_id, parent_label
)
,
rater_label_score AS (
    SELECT
        rater_correct_jobs_labels.*,
        project_target.target_goal,
        -- Combined (+/- 1) is the primary per-label score
        CASE WHEN tot_labels = 0 THEN NULL ELSE correct_labels / tot_labels::FLOAT END AS rater_label_score,
        CASE WHEN tot_labels = 0 THEN NULL ELSE exact_labels / tot_labels::FLOAT END AS rater_label_exact_score,
        CASE WHEN tot_labels = 0 THEN NULL ELSE relative_labels / tot_labels::FLOAT END AS rater_label_relative_score,
        CASE WHEN tp_count+fp_count+fn_count = 0 THEN NULL ELSE (2 * tp_count)/((2 * tp_count) + fp_count + fn_count)::FLOAT END AS rater_label_f1score,
        CASE WHEN tp_count+fp_count = 0 THEN NULL ELSE tp_count/(tp_count + fp_count)::FLOAT END AS rater_label_precision,
        CASE WHEN tp_count+fn_count = 0 THEN NULL ELSE tp_count/(tp_count + fn_count)::FLOAT END AS rater_label_recall
    FROM rater_correct_jobs_labels
    LEFT JOIN project_target USING (week_ending, project_id, workflow)
)
,
rater_info AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        parent_label,
        tot_labels,
        correct_labels,
        exact_labels,
        relative_labels,
        tp_count,
        tn_count,
        fp_count,
        fn_count,
        rater_label_score,
        rater_label_exact_score,
        rater_label_relative_score,
        rater_label_f1score,
        rater_label_precision,
        rater_label_recall,
        AVG(rater_label_score) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) AS rater_score,
        AVG(rater_label_f1score) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) AS rater_f1score,
        AVG(rater_label_precision) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) AS rater_precision,
        AVG(rater_label_recall) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) AS rater_recall
    FROM rater_label_score
)

SELECT * FROM rater_info
