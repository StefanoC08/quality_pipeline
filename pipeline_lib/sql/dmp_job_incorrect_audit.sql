-- Dedupe
WITH renamed AS (
    SELECT *,
        pipeline_project_id AS project_id,
        label AS parent_label,
        is_label_correct AS is_correct
    FROM {input_path}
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


SELECT 
    week_ending,
    project_id,
    workflow,
    rater_id,
    job_id,
    parent_label,
    COALESCE(NULLIF(rater_response, ''), '<empty>') as rater_response, 
    COALESCE(NULLIF(auditor_response, ''), '<empty>') as ground_truth,
    confusion_type,
    is_correct
FROM alldata
WHERE NOT is_correct OR is_correct = 0
LIMIT 500
