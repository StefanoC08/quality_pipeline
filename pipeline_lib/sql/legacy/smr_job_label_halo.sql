-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_job_label_halo.sql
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

-- REPORT
job_label_correctness AS (
    SELECT 
        week_ending,
        project_id,
        workflow,
        job_id,
        'default_label' as parent_label,
        
        COUNT(*) as total_rater_count,
        SUM(CASE WHEN job_correct = 1 THEN 1 ELSE 0 END) AS correct_rater_count,
        SUM(CASE WHEN job_correct = 0 THEN 1 ELSE 0 END) AS incorrect_rater_count,
        
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count
    FROM alldata
    GROUP BY week_ending, project_id, workflow, job_id
),

job_label_score AS (
    SELECT 
        week_ending,
        project_id,
        workflow,
        job_id,
        parent_label,
        
        total_rater_count AS rater_count,
        correct_rater_count,
        incorrect_rater_count,
        
        tp_count,
        tn_count,
        fp_count,
        fn_count,
        
        CASE WHEN total_rater_count > 0 THEN (correct_rater_count::FLOAT / total_rater_count) ELSE NULL END AS job_label_score,
        NULL::FLOAT AS job_label_f1score,
        NULL::FLOAT AS job_label_precision,
        NULL::FLOAT AS job_label_recall
    FROM job_label_correctness
),

job_score AS (
    SELECT
        week_ending,
        project_id,
        workflow,
        job_id,

        parent_label,
        rater_count,
        correct_rater_count,
        incorrect_rater_count,
        
        tp_count,
        tn_count,
        fp_count,
        fn_count,
        
        AVG(job_label_score) OVER (PARTITION BY week_ending, project_id, workflow, job_id) AS job_score,
        NULL::FLOAT AS job_f1score,
        NULL::FLOAT AS job_precision,
        NULL::FLOAT AS job_recall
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
    incorrect_rater_count,
    
    tp_count,
    tn_count,
    fp_count,
    fn_count,

    job_score,
    job_f1score,
    job_precision,
    job_recall

FROM job_score