-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_workflow_ordm.sql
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


rater_correct_jobs_labels AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        job_id,

        1::INT AS is_rated,
        MAX(has_ground_truth_consensus) AS is_audited,

        SUM(label_weight * has_ground_truth_consensus) AS tot_labels,
        SUM(label_weight * has_ground_truth_consensus * is_label_correct) AS correct_labels,
        SUM(label_weight * has_ground_truth_consensus * is_label_exact) AS exact_labels,
        SUM(label_weight * has_ground_truth_consensus * is_label_relative) AS relative_labels,

        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count
    FROM ordinal_jobs_labels
    GROUP BY week_ending, project_id, workflow, rater_id, job_id
)
,
rater_correct_jobs AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        SUM(is_rated) AS rated_jobs,
        SUM(is_audited) AS audited_jobs,
        SUM(correct_labels) AS correct_labels,
        SUM(exact_labels) AS exact_labels,
        SUM(relative_labels) AS relative_labels,
        SUM(tot_labels) AS tot_labels,
        SUM(tp_count) AS tp_count,
        SUM(tn_count) AS tn_count,
        SUM(fp_count) AS fp_count,
        SUM(fn_count) AS fn_count
    FROM rater_correct_jobs_labels
    GROUP BY week_ending, project_id, workflow, rater_id
)
,
rater_score AS (
    SELECT
        rater_correct_jobs.*,
        project_target.target_goal,
        CASE WHEN tot_labels = 0 THEN NULL ELSE correct_labels / tot_labels::FLOAT END AS rater_score,
        CASE WHEN tot_labels = 0 THEN NULL ELSE exact_labels / tot_labels::FLOAT END AS rater_exact_score,
        CASE WHEN tot_labels = 0 THEN NULL ELSE relative_labels / tot_labels::FLOAT END AS rater_relative_score,
        CASE WHEN tp_count+fp_count+fn_count = 0 THEN NULL ELSE (2 * tp_count)/((2 * tp_count) + fp_count + fn_count)::FLOAT END AS rater_f1score,
        CASE WHEN tp_count+fp_count = 0 THEN NULL ELSE tp_count/(tp_count + fp_count)::FLOAT END AS rater_precision,
        CASE WHEN tp_count+fn_count = 0 THEN NULL ELSE tp_count/(tp_count + fn_count)::FLOAT END AS rater_recall
    FROM rater_correct_jobs
    LEFT JOIN project_target USING (week_ending, project_id, workflow)
)
,
raters_above_target AS (
    SELECT *,
        CASE WHEN target_goal IS NULL THEN NULL WHEN rater_score >= target_goal THEN 1 ELSE 0 END AS rater_is_above_target,
        CASE WHEN target_goal IS NULL THEN NULL WHEN rater_f1score >= target_goal THEN 1 ELSE 0 END AS rater_is_above_target_f1
    FROM rater_score
)
,
workflow_score AS (
    SELECT
        week_ending,
        project_id,
        workflow,

        COUNT(*)::INT AS rater_count,
        SUM(rated_jobs)::INT AS rated_jobs,
        SUM(audited_jobs)::INT AS audited_jobs,

        MAX(target_goal)::FLOAT AS target_goal,
        SUM(rater_is_above_target)::INT AS raters_above_target,
        SUM(rater_is_above_target_f1)::INT AS raters_above_target_f1,

        SUM(exact_labels) AS workflow_exact_labels,
        SUM(relative_labels) AS workflow_relative_labels,
        SUM(correct_labels) AS workflow_correct_labels,
        SUM(tot_labels) AS workflow_tot_labels,

        -- Combined (+/- 1) is the primary score
        CASE WHEN SUM(tot_labels) = 0 THEN NULL ELSE SUM(correct_labels) / SUM(tot_labels)::FLOAT END AS workflow_score,
        CASE WHEN SUM(tot_labels) = 0 THEN NULL ELSE SUM(exact_labels) / SUM(tot_labels)::FLOAT END AS workflow_exact_score,
        CASE WHEN SUM(tot_labels) = 0 THEN NULL ELSE SUM(relative_labels) / SUM(tot_labels)::FLOAT END AS workflow_relative_score,

        0::FLOAT AS workflow_f1score,
        0::FLOAT AS workflow_precision,
        0::FLOAT AS workflow_recall
    FROM raters_above_target
    GROUP BY week_ending, project_id, workflow
)
,
workflow_info AS (
    SELECT
        week_ending,
        project_id,
        workflow,

        rater_count,
        0::INT AS auditor_count,

        rated_jobs AS job_instances,
        audited_jobs AS audited_instances,
        0::INT AS audited_instances_f1,

        target_goal,
        raters_above_target,
        raters_above_target_f1,

        workflow_score,
        workflow_exact_score,
        workflow_relative_score,
        workflow_f1score,
        workflow_precision,
        workflow_recall,

        AVG(workflow_score) OVER (PARTITION BY week_ending, project_id) AS project_score,
        AVG(workflow_f1score) OVER (PARTITION BY week_ending, project_id) AS project_f1score,
        AVG(workflow_precision) OVER (PARTITION BY week_ending, project_id) AS project_precision,
        AVG(workflow_recall) OVER (PARTITION BY week_ending, project_id) AS project_recall
    FROM workflow_score
)

SELECT * FROM workflow_info
