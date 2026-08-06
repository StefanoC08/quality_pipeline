-- LEGACY-SUPPORT (TEMPORARY): part of the smr-*/uqv2-quality-rater legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/uqv2_quality_rater_halo.sql
-- to confirm) - THREE renames here vs the smr-* templates' single rename, because this
-- report also surfaces the rater's queue in its output columns:
--   workflow    <- audit_queue_name   (old plain "workflow"/"Queue Name")
--   queue_id    <- rating_queue_id    (old raw "queue_id" - the RATER's queue, UQD
--                                      queue_*/HALO "SRT Queue ID")
--   queue_name  <- rating_queue_name  (same signal, human name)
-- Every other column the body references (pipeline_project_id, job_id, rater_id,
-- auditor_id, job_override_score, scoring_methodology, pipeline_base,
-- pipeline_methodology, pipeline_metric, reporting_week, mercury_project_id, segment,
-- content_week) is unchanged between the old UQv2 parquet and today's eval parquet.
--
-- job-level counterpart (uqv2_quality_rater_job_halo.sql) is explicitly OUT OF SCOPE
-- (not requested), same as dmp-*.
WITH legacy_input AS (
    SELECT *, audit_queue_name AS workflow, rating_queue_id AS queue_id, rating_queue_name AS queue_name FROM {input_path}
),
-- Dedupe (HALO rows are already one-per-job-per-rater once rubric rows collapse)
dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY pipeline_project_id, job_id, rater_id, auditor_id, job_override_score
           ) AS row_num
    FROM legacy_input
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
