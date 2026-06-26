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
-- REPORT: one row per rater (jobs aggregated)
final_report AS (
    SELECT
        reporting_week,
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        ANY_VALUE(content_week) AS content_week,
        ANY_VALUE(queue_id) AS queue_id,
        ANY_VALUE(queue_name) AS queue_name,
        workflow,
        rater_id,
        COUNT(DISTINCT auditor_id) AS auditor_count,
        ANY_VALUE(scoring_methodology) AS scoring_methodology,
        ANY_VALUE(pipeline_base) AS pipeline_base,
        ANY_VALUE(pipeline_methodology) AS pipeline_methodology,
        ANY_VALUE(pipeline_metric) AS pipeline_metric,

        COUNT(*) AS jobs_audited,
        COUNT(*) AS tot_labels,
        SUM(CASE WHEN job_override_score = 1 THEN 1 ELSE 0 END) AS correct_labels,
        0::INT AS tp_count,
        0::INT AS tn_count,
        0::INT AS fp_count,
        0::INT AS fn_count,

        AVG(job_override_score) AS rater_score,
        NULL::FLOAT AS rater_f1score,
        NULL::FLOAT AS rater_precision,
        NULL::FLOAT AS rater_recall
    FROM alldata
    GROUP BY reporting_week, pipeline_project_id, workflow, rater_id
)

SELECT * FROM final_report
