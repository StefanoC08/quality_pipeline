-- Dedupe (HALO rows are already one-per-job-per-rater once rubric rows collapse)
WITH dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, auditor_id, job_override_score
           ) AS row_num
    FROM {input_path}
    WHERE job_override_score IS NOT NULL
)
,
alldata AS (
    SELECT * FROM dedup WHERE row_num = 1
)

,
-- REPORT: one row per rater per job
final_report AS (
    SELECT
        reporting_week,
        mercury_project_id,
        segment,
        pipeline_project_id,
        content_week,
        queue_id,
        queue_name,
        workflow,
        job_date,
        rater_id,
        auditor_id,
        job_id,
        job_override_score,
        job_manual_score,
        scoring_methodology,
        pipeline_base,
        pipeline_methodology,
        pipeline_metric,

        1::INT AS tot_labels,
        CASE WHEN job_override_score = 1 THEN 1 ELSE 0 END AS correct_labels,
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count,

        job_override_score AS job_score,
        NULL::FLOAT AS job_f1score,
        NULL::FLOAT AS job_precision,
        NULL::FLOAT AS job_recall
    FROM alldata
)

SELECT * FROM final_report
