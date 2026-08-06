-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_rater_label_halo.sql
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
project_target AS (
    SELECT week_ending, project_id, workflow, AVG(pipeline_project_target)::FLOAT AS target_goal
    FROM alldata
    GROUP BY week_ending, project_id, workflow
)
,

-- REPORT
-- Jobs correct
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
        'default_label' as parent_label,
        
        SUM(is_audited) as tot_labels,
        SUM(is_correct) as correct_labels,
        
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count
    FROM rater_correct_jobs_labels
    GROUP BY week_ending, project_id, workflow, rater_id
)
,
rater_label_score AS (
    SELECT
        rater_correct_jobs.*,
        project_target.target_goal,
        CASE WHEN tot_labels > 0 THEN (correct_labels::FLOAT / tot_labels) ELSE NULL END AS rater_label_score,
        NULL::FLOAT AS rater_label_f1score,
        NULL::FLOAT AS rater_label_precision,
        NULL::FLOAT AS rater_label_recall
    FROM rater_correct_jobs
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
        
        tp_count,
        tn_count,
        fp_count,
        fn_count,
        
        rater_label_score,
        rater_label_f1score,
        rater_label_precision,
        rater_label_recall,
        
        AVG(rater_label_score) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) as rater_score,
        AVG(rater_label_f1score) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) as rater_f1score,
        AVG(rater_label_precision) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) as rater_precision,
        AVG(rater_label_recall) OVER (PARTITION BY week_ending, project_id, workflow, rater_id) as rater_recall
    FROM rater_label_score
)

SELECT * FROM rater_info