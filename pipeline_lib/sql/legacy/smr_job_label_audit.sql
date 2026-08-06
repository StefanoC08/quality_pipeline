-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_job_label_audit.sql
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
        label AS parent_label,
        is_label_correct AS is_correct
    FROM legacy_input
),
alldata AS (
    SELECT
        *,
        reporting_week as week_ending
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY project_id, job_id, rater_id, parent_label
               ) AS row_num
        FROM renamed
        WHERE parent_label IS NOT NULL
          AND parent_label <> ''
          AND parent_label <> 'pipeline_error'
          AND auditor_id <> ''
    ) t
    WHERE row_num = 1
)
,

-- REPORT Job Label Correctness
job_label_correctness AS (
    SELECT 
        week_ending,
        project_id,
        workflow,
        job_id,
        parent_label,
        ANY_VALUE(job_override_score) AS job_override_score,

        COUNT(*) AS rater_count,
        --SUM(CASE WHEN is_correct THEN 1 ELSE 0 END) AS correct_rater_count,
        --SUM(CASE WHEN NOT is_correct THEN 1 ELSE 0 END) AS incorrect_rater_count,
        SUM(CASE WHEN is_correct THEN weight ELSE 0 END) AS correct_rater_count,
        SUM(CASE WHEN NOT is_correct THEN weight ELSE 0 END) AS incorrect_rater_count,

        SUM(CASE WHEN confusion_type = 'TP' THEN 1 ELSE 0 END) AS tp_count,
        SUM(CASE WHEN confusion_type = 'TN' THEN 1 ELSE 0 END) AS tn_count,
        SUM(CASE WHEN confusion_type = 'FP' THEN 1 ELSE 0 END) AS fp_count,
        SUM(CASE WHEN confusion_type = 'FN' THEN 1 ELSE 0 END) AS fn_count
    FROM alldata
    GROUP BY week_ending, project_id, workflow, job_id, parent_label
),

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
        incorrect_rater_count,

        tp_count,
        tn_count,
        fp_count,
        fn_count,

        CASE WHEN rater_count = 0 THEN NULL ELSE correct_rater_count/rater_count::FLOAT END AS job_label_score,
        CASE WHEN tp_count+fp_count+fn_count = 0 THEN NULL ELSE (2 * tp_count)/((2 * tp_count) + fp_count + fn_count)::FLOAT END AS job_label_f1score,
        CASE WHEN tp_count+fp_count = 0 THEN NULL ELSE tp_count/(tp_count + fp_count )::FLOAT END AS job_label_precision,
        CASE WHEN tp_count+fn_count = 0 THEN NULL ELSE tp_count/(tp_count + fn_count )::FLOAT END AS job_label_recall
    FROM job_label_correctness
),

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
    incorrect_rater_count,
    
    tp_count,
    tn_count,
    fp_count,
    fn_count,

    CASE WHEN job_override_score IS NOT NULL THEN job_override_score ELSE job_score END AS job_score,
    job_f1score,
    job_precision,
    job_recall

FROM job_score