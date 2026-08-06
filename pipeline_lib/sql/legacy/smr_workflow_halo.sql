-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_workflow_halo.sql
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
        job_override_score AS job_correct
    FROM legacy_input
),
alldata AS (
    SELECT
        *,
        reporting_week as week_ending
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY project_id, job_id, rater_id, auditor_id, job_correct
               ) AS row_num
        FROM renamed
        WHERE 1
        AND job_correct IS NOT NULL
    ) t
    WHERE row_num = 1
)
,

-- Count auditors
auditor_count AS (
    SELECT week_ending, project_id, workflow, COUNT(DISTINCT auditor_id) as auditor_count
    FROM alldata
    GROUP BY project_id, week_ending, workflow
)
,
project_target AS (
    SELECT week_ending, project_id, workflow, AVG(pipeline_project_target)::FLOAT AS target_goal
    FROM alldata
    GROUP BY week_ending, project_id, workflow
)
,

rater_correct_jobs_labels AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        job_id,
        1::INT as is_rated,
        1::INT as is_audited,
        CASE WHEN job_correct = 1 THEN 1 ELSE 0 END as is_correct,
        CASE WHEN job_correct = 0 THEN 1 ELSE 0 END as is_incorrect
    FROM alldata
)
,
rater_correct_jobs AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        rater_id,
        SUM(is_rated) as rated_jobs,
        SUM(is_audited) as audited_jobs,
        SUM(is_correct) as correct_jobs,
        SUM(is_incorrect) as incorrect_jobs,
        SUM(is_audited) as tot_jobs,
        0::INT as tp_count,
        0::INT as tn_count,
        0::INT as fp_count,
        0::INT as fn_count
    FROM rater_correct_jobs_labels
    GROUP BY week_ending, project_id, workflow, rater_id
)
,
rater_score AS (
    SELECT
        rater_correct_jobs.*,
        project_target.target_goal,
        CASE WHEN tot_jobs > 0 THEN (correct_jobs::FLOAT / tot_jobs) ELSE NULL END AS rater_score,
        NULL::FLOAT AS rater_f1score,
        NULL::FLOAT AS rater_precision,
        NULL::FLOAT AS rater_recall
    FROM rater_correct_jobs
    LEFT JOIN project_target USING (week_ending, project_id, workflow)
),
raters_above_target AS (
    SELECT
        *,
        CASE WHEN target_goal IS NULL THEN NULL WHEN rater_score >= target_goal THEN 1 ELSE 0 END rater_is_above_target,
        CASE WHEN target_goal IS NULL THEN NULL WHEN rater_f1score >= target_goal THEN 1 ELSE 0 END rater_is_above_target_f1
    FROM rater_score
)

,
workflow_score AS (
    SELECT 
        week_ending, 
        project_id, 
        workflow, 
        COUNT(rater_id)::INT as rater_count,
        SUM(rated_jobs)::INT as rated_jobs, 
        SUM(audited_jobs)::INT as audited_jobs,

        MAX(target_goal)::FLOAT as target_goal,
        SUM(rater_is_above_target)::INT as raters_above_target,
        SUM(rater_is_above_target_f1)::INT as raters_above_target_f1,

        CASE WHEN SUM(tot_jobs) > 0 THEN (SUM(correct_jobs)::FLOAT / SUM(tot_jobs)) ELSE NULL END AS workflow_score,
        NULL::FLOAT as workflow_f1score,
        NULL::FLOAT as workflow_precision,
        NULL::FLOAT as workflow_recall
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
        auditor_count as auditor_count,
        
        rated_jobs as job_instances,
        audited_jobs as audited_instances,
        0::INT as audited_instances_f1,
        
        target_goal,
        raters_above_target,
        raters_above_target_f1,
        
        workflow_score,
        workflow_f1score,
        workflow_precision,
        workflow_recall,
        
        AVG(workflow_score) OVER (PARTITION BY week_ending, project_id) as project_score,
        AVG(workflow_f1score) OVER (PARTITION BY week_ending, project_id) as project_f1score,
        AVG(workflow_precision) OVER (PARTITION BY week_ending, project_id) as project_precision,
        AVG(workflow_recall) OVER (PARTITION BY week_ending, project_id) as project_recall
    FROM workflow_score W
    LEFT JOIN auditor_count A
    USING (week_ending, project_id, workflow)
)

SELECT * FROM workflow_info