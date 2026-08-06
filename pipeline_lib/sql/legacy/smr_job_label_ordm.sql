-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_job_label_ordm.sql
-- to confirm):
--   workflow  <-  audit_queue_name   (audit_queue_name is the current name; "workflow" was
--                                     the old column name and is what the historical body
--                                     below still refers to)
-- Every other column the body references (pipeline_project_id, label, job_override_score,
-- is_label_correct, rater_response, auditor_response, weight, rubric_credit,
-- scoring_methodology, pipeline_project_target, reporting_week, rater_id, auditor_id,
-- job_id) is unchanged between the old UQv2 parquet and today's eval parquet.
--
-- {{target}}: the old pipeline injected a scalar {{target}} placeholder into every template,
-- but this template does not reference {{target}} in its body - it reads the per-row
-- pipeline_project_target column, which is already frozen at transform time from the
-- masterfile (fallback -> NULL when unset). Nothing else to inject here.
WITH legacy_input AS (
    SELECT *, audit_queue_name AS workflow FROM {input_path}
),
-- Dedupe
renamed AS (
    SELECT *,
        pipeline_project_id AS project_id,
        label AS parent_label
    FROM legacy_input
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
        M.job_override_score,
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
        job_override_score,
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


-- REPORT
job_label_correctness AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        job_id,
        parent_label,
        ANY_VALUE(job_override_score) AS job_override_score,
        SUM(CASE WHEN has_ground_truth_consensus = 1 THEN 1 ELSE 0 END) AS rater_count,
        SUM(CASE WHEN has_ground_truth_consensus = 1 AND is_label_correct = 1 THEN label_weight ELSE 0 END) AS correct_rater_count,
        SUM(CASE WHEN has_ground_truth_consensus = 1 AND is_label_exact = 1 THEN label_weight ELSE 0 END) AS exact_rater_count,
        SUM(CASE WHEN has_ground_truth_consensus = 1 AND is_label_relative = 1 THEN label_weight ELSE 0 END) AS relative_rater_count,
        SUM(CASE WHEN has_ground_truth_consensus = 1 AND is_label_correct = 0 THEN label_weight ELSE 0 END) AS incorrect_rater_count,
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count
    FROM ordinal_jobs_labels
    GROUP BY week_ending, project_id, workflow, job_id, parent_label
)
,
job_label_score AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        job_id,
        parent_label,
        job_override_score,
        rater_count,
        correct_rater_count,
        exact_rater_count,
        relative_rater_count,
        incorrect_rater_count,
        tp_count,
        tn_count,
        fp_count,
        fn_count,
        -- Combined (+/- 1) is the primary per-job score
        CASE WHEN rater_count = 0 THEN NULL ELSE correct_rater_count / rater_count::FLOAT END AS job_label_score,
        CASE WHEN rater_count = 0 THEN NULL ELSE exact_rater_count / rater_count::FLOAT END AS job_label_exact_score,
        CASE WHEN rater_count = 0 THEN NULL ELSE relative_rater_count / rater_count::FLOAT END AS job_label_relative_score,
        CASE WHEN tp_count+fp_count+fn_count = 0 THEN NULL ELSE (2 * tp_count)/((2 * tp_count) + fp_count + fn_count)::FLOAT END AS job_label_f1score,
        CASE WHEN tp_count+fp_count = 0 THEN NULL ELSE tp_count/(tp_count + fp_count)::FLOAT END AS job_label_precision,
        CASE WHEN tp_count+fn_count = 0 THEN NULL ELSE tp_count/(tp_count + fn_count)::FLOAT END AS job_label_recall
    FROM job_label_correctness
)
,
job_score AS (
    SELECT
        *,
        AVG(job_label_score) OVER (PARTITION BY week_ending, project_id, workflow, job_id) AS job_score,
        AVG(job_label_f1score) OVER (PARTITION BY week_ending, project_id, workflow, job_id) AS job_f1score,
        AVG(job_label_precision) OVER (PARTITION BY week_ending, project_id, workflow, job_id) AS job_precision,
        AVG(job_label_recall) OVER (PARTITION BY week_ending, project_id, workflow, job_id) AS job_recall
    FROM job_label_score
)

SELECT
    week_ending,
    project_id,
    workflow,
    job_id,
    parent_label,
    rater_count,
    correct_rater_count,
    exact_rater_count,
    relative_rater_count,
    incorrect_rater_count,
    tp_count,
    tn_count,
    fp_count,
    fn_count,
    CASE WHEN job_override_score IS NOT NULL THEN job_override_score ELSE job_score END AS job_score,
    job_label_score,
    job_label_exact_score,
    job_label_relative_score,
    job_f1score,
    job_precision,
    job_recall
FROM job_score
