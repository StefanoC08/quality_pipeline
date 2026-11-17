-- Falcon quality targets, per max_bill_id and week. The resolver maps max_bill_id ->
-- project (staffing group / max-bill project name) + market through falcon_queue_market,
-- and picks per (project, market) AS OF THE REPORTING WEEK: market-level before
-- agent-level, then the row whose [starting, ending] week interval covers the reporting
-- week (blank bound = open), else the row whose interval is nearest to it (the table can
-- lag and has gaps). Values arrive on a mixed scale (0.85 / 85) - normalised client-side.
-- Placeholder rows are dropped client-side.
--
-- Must return (exact lowercase aliases):
--   max_bill_id, target_level, target_type, target_value, is_active,
--   target_week_starting_date, target_week_ending_date, created_date_utc, sub_project
-- (sub_project: blank = generic market target; set = a sub-project-specific target,
-- e.g. "Community Notes" - generic rows win.)
SELECT DISTINCT
    max_bill_id,
    target_level,
    target_type,
    CAST(target_value AS STRING)               AS target_value,
    CAST(is_active AS STRING)                  AS is_active,
    CAST(target_week_starting_date AS STRING)  AS target_week_starting_date,
    CAST(target_week_ending_date AS STRING)    AS target_week_ending_date,
    CAST(created_date_utc AS STRING)           AS created_date_utc,
    CAST(sub_project AS STRING)                AS sub_project
FROM appenlens_prd.falcon.falcon_targets
WHERE lower(metric_type) = 'quality'
  AND max_bill_id IS NOT NULL
