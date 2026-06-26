-- Dedupe
WITH renamed AS (
    SELECT *,
        pipeline_project_id AS project_id,
        job_override_score AS job_correct
    FROM {input_path}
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


SELECT 
    week_ending,
    project_id,
    workflow,
    rater_id,
    job_id,
    'default_label' as parent_label,
    'n/a' as rater_response,
    'Incorrect Annotation' as ground_truth,
    '' as confusion_type,
    job_correct as is_correct
FROM alldata
GROUP BY week_ending, project_id, workflow, rater_id, job_id, job_correct
HAVING job_correct = 0
LIMIT 500
