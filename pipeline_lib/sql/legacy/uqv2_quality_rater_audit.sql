-- LEGACY-SUPPORT (TEMPORARY): part of the smr-*/uqv2-quality-rater legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/uqv2_quality_rater_audit.sql
-- to confirm) - THREE renames here vs the smr-* templates' single rename, because this
-- report also surfaces the rater's queue in its output columns:
--   workflow    <- audit_queue_name   (old plain "workflow"/"Queue Name")
--   queue_id    <- rating_queue_id    (old raw "queue_id" - the RATER's queue, UQD
--                                      queue_*/HALO "SRT Queue ID")
--   queue_name  <- rating_queue_name  (same signal, human name)
-- Every other column the body references (pipeline_project_id, job_id, rater_id,
-- auditor_id, label, is_label_correct, weight, confusion_type, scoring_methodology,
-- pipeline_base, pipeline_methodology, pipeline_metric, reporting_week,
-- mercury_project_id, segment, content_week) is unchanged between the old UQv2 parquet
-- and today's eval parquet.
--
-- NOTE: this template outputs "jobs_audited" (matching halo/multi/ordm below and the
-- git-recovered body), consistent with 3 of the 4 real frozen CSVs found under
-- LEGACY_EXPORT_ROOT_PATH; one real historical audit-base file was observed with a
-- "tot_jobs" column instead - likely an untracked later edit to the production template,
-- not reflected in this repo's git history. Kept "jobs_audited" for consistency with the
-- other three bases per the recovery instructions; flag to the user if the dashboard
-- still expects "tot_jobs" for audit specifically.
--
-- job-level counterpart (uqv2_quality_rater_job_audit.sql) is explicitly OUT OF SCOPE
-- (not requested), same as dmp-*.
WITH legacy_input AS (
    SELECT *, audit_queue_name AS workflow, rating_queue_id AS queue_id, rating_queue_name AS queue_name FROM {input_path}
),
-- Dedupe
dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, label
           ) AS row_num
    FROM legacy_input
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
        rater_id,
        ANY_VALUE(auditor_id) AS auditor_id,
        job_id,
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
-- REPORT: collapse the per-job rows up to one row per rater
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
        SUM(tot_labels) AS tot_labels,
        SUM(correct_labels) AS correct_labels,
        SUM(tp_count) AS tp_count,
        SUM(tn_count) AS tn_count,
        SUM(fp_count) AS fp_count,
        SUM(fn_count) AS fn_count,

        CASE WHEN SUM(tot_labels) = 0 THEN NULL ELSE SUM(correct_labels) / SUM(tot_labels)::FLOAT END AS rater_score,
        CASE WHEN SUM(tp_count)+SUM(fp_count)+SUM(fn_count) = 0 THEN NULL ELSE (2 * SUM(tp_count))/((2 * SUM(tp_count)) + SUM(fp_count) + SUM(fn_count))::FLOAT END AS rater_f1score,
        CASE WHEN SUM(tp_count)+SUM(fp_count) = 0 THEN NULL ELSE SUM(tp_count)/(SUM(tp_count) + SUM(fp_count))::FLOAT END AS rater_precision,
        CASE WHEN SUM(tp_count)+SUM(fn_count) = 0 THEN NULL ELSE SUM(tp_count)/(SUM(tp_count) + SUM(fn_count))::FLOAT END AS rater_recall
    FROM rater_job_agg
    GROUP BY reporting_week, pipeline_project_id, workflow, rater_id
)

SELECT * FROM final_report
