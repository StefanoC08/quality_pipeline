-- Falcon quality targets (2026-11-25: source raw_prd.srt_ops.publish__target_export, which
-- replaces appenlens_prd.falcon.falcon_targets). One target per (max_bill_id, week interval):
-- a max_bill_id is ONE market of one project, and the row carries that `market` itself.
-- The resolver scopes rows to a pipeline project through max_bill_id -> staffing group /
-- max-bill project name (falcon_queue_market) and keys them on the row's own `market`
-- (fallback: the max-bill's market), then picks per (project, market) AS OF THE REPORTING
-- WEEK: market-level before agent-level, then the row whose [starting, ending] week interval
-- covers the reporting week (blank bound = open), else the row whose interval is nearest to
-- it (the table can lag and has gaps). Values arrive on a mixed scale (0.85 / 85) -
-- normalised client-side. Placeholder rows are dropped client-side.
--
-- The source is a CDC mirror (snapshot `S`, insert `I`, delete `D` rows; several versions per
-- `id`): keep the LATEST version of each id and drop it when that version is a delete. Delete
-- rows carry only the id (metric_type/max_bill_id NULL), so the quality filter is applied
-- AFTER picking the latest version, never before.
--
-- Must return (exact lowercase aliases):
--   max_bill_id, target_level, target_type, target_value, is_active,
--   target_week_starting_date, target_week_ending_date, created_date_utc, sub_project,
--   market, target_id
-- (sub_project: blank = generic market target; set = a sub-project-specific target,
-- e.g. "Community Notes" - generic rows win.)
WITH latest AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY id
                              ORDER BY _committed_at DESC, _source_txid DESC, _line DESC) AS rn
    FROM raw_prd.srt_ops.publish__target_export
)
SELECT
    max_bill_id,
    target_level,
    target_type,
    CAST(target_value AS STRING)               AS target_value,
    CAST(is_active AS STRING)                  AS is_active,
    CAST(target_week_starting_date AS STRING)  AS target_week_starting_date,
    CAST(target_week_ending_date AS STRING)    AS target_week_ending_date,
    CAST(created_date_utc AS STRING)           AS created_date_utc,
    CAST(sub_project AS STRING)                AS sub_project,
    market,
    CAST(id AS STRING)                         AS target_id
FROM latest
WHERE rn = 1
  AND NOT COALESCE(_deleted, FALSE)
  AND lower(metric_type) = 'quality'
  AND max_bill_id IS NOT NULL
