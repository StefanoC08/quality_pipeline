-- Dedupe
WITH dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, label
           ) AS row_num
    FROM {input_path}
    WHERE label IS NOT NULL
      AND label <> ''
      AND label <> 'pipeline_error'
      AND auditor_id <> ''
)
,
alldata AS (
    SELECT * FROM dedup WHERE row_num = 1
)
,
-- collapse the per-label rows up to one row per rater per job
rater_job_agg AS (
    SELECT
        reporting_week,
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        ANY_VALUE(content_week) AS content_week,
        ANY_VALUE(queue_id) AS queue_id,
        ANY_VALUE(queue_name) AS queue_name,
        workflow,
        ANY_VALUE(job_date) AS job_date,
        rater_id,
        ANY_VALUE(auditor_id) AS auditor_id,
        job_id,
        ANY_VALUE(job_override_score) AS job_override_score,
        ANY_VALUE(job_manual_score) AS job_manual_score,
        ANY_VALUE(scoring_methodology) AS scoring_methodology,
        ANY_VALUE(pipeline_base) AS pipeline_base,
        ANY_VALUE(pipeline_methodology) AS pipeline_methodology,
        ANY_VALUE(pipeline_metric) AS pipeline_metric,

        SUM(weight) AS tot_labels,
        SUM(CASE WHEN is_label_correct THEN weight ELSE 0 END) AS correct_labels,
        SUM(CASE WHEN confusion_type = 'TP' THEN 1 ELSE 0 END) AS tp_count,
        SUM(CASE WHEN confusion_type = 'TN' THEN 1 ELSE 0 END) AS tn_count,
        SUM(CASE WHEN confusion_type = 'FP' THEN 1 ELSE 0 END) AS fp_count,
        SUM(CASE WHEN confusion_type = 'FN' THEN 1 ELSE 0 END) AS fn_count
    FROM alldata
    GROUP BY reporting_week, pipeline_project_id, workflow, rater_id, job_id
)

,
-- REPORT
final_report AS (
    SELECT
        *,
        CASE
            WHEN job_override_score IS NOT NULL THEN job_override_score
            WHEN tot_labels = 0 THEN NULL
            ELSE correct_labels / tot_labels::FLOAT
        END AS job_score,
        CASE WHEN tp_count+fp_count+fn_count = 0 THEN NULL ELSE (2 * tp_count)/((2 * tp_count) + fp_count + fn_count)::FLOAT END AS job_f1score,
        CASE WHEN tp_count+fp_count = 0 THEN NULL ELSE tp_count/(tp_count + fp_count)::FLOAT END AS job_precision,
        CASE WHEN tp_count+fn_count = 0 THEN NULL ELSE tp_count/(tp_count + fn_count)::FLOAT END AS job_recall
    FROM rater_job_agg
)

SELECT * FROM final_report
