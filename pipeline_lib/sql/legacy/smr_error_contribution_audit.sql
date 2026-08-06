-- LEGACY-SUPPORT (TEMPORARY): part of the smr-* legacy-dashboard stub.
-- Recovered from git history (commit 814f4ac^, deleted by 814f4ac "legacy: remove the
-- old report layer, CQR and SPOTCHECK") and adapted to the current eval (EVAL_DTYPES)
-- schema. See pipeline_lib/legacy_support.py and the CLAUDE.md "Temporary legacy
-- support (smr-*)" section for how this is wired up and how to remove it.
--
-- Column mapping applied (old UQv2 name -> current eval column), isolated in the
-- legacy_input CTE below so the historical query body underneath is otherwise
-- byte-for-byte the original (diff against git show 814f4ac^:pipeline_lib/sql/smr_error_contribution_audit.sql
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

-- REPORT
label_error_count AS (
    SELECT week_ending, project_id, parent_label, rater_response, auditor_response as ground_truth, COUNT(*) AS error_count
    FROM alldata
    WHERE NOT is_correct OR is_correct = 0
    GROUP BY week_ending, project_id, parent_label, rater_response, auditor_response
),

label_error_contribution AS (
    SELECT 
        week_ending, 
        project_id, 
        parent_label, 
        COALESCE(NULLIF(rater_response, ''), '<empty>') as rater_response, 
        COALESCE(NULLIF(ground_truth, ''), '<empty>') as ground_truth,
        error_count,
        SUM(error_count) OVER (PARTITION BY week_ending, project_id, parent_label)::INT AS weekly_label_error_count,
        error_count / SUM(error_count) OVER (PARTITION BY week_ending, project_id, parent_label)::FLOAT AS weekly_error_contribution
    FROM label_error_count
)


SELECT * 
FROM label_error_contribution
