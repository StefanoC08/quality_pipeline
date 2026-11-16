-- STAGING (Falcon, post-Mercury) - project-scoped queue -> market.
-- maxbill_hours (one billing_language/location per max_bill_id, verified 2026-11)
--   -> queue_details_db (queues of each max_bill_id; a shared queue can sit under
--      several max_bill_ids, i.e. several markets - the resolver intersects with the
--      rater's roster markets)
--   -> markets_db (billing_language/location -> market).
-- LEFT JOINs on purpose: a max_bill whose language/location is missing from markets_db
-- comes back with market NULL so the staging report can show the vocabulary gap.
--
-- Must return (exact lowercase aliases):
--   max_bill_id, staffing_group, maxbill_project_name, billing_language, location,
--   market, queue_id, queue_name, queue_type, shared
WITH mb AS (
    SELECT DISTINCT max_bill_id, staffing_group, project, billing_language, location
    FROM appenlens_prd.falcon.maxbill_hours
    WHERE max_bill_id IS NOT NULL
),
mk AS (
    SELECT DISTINCT market, lower(trim(language)) AS lang, lower(trim(country)) AS ctry
    FROM appenlens_prd.falcon.markets_db
)
SELECT DISTINCT
    mb.max_bill_id,
    mb.staffing_group,
    mb.project                        AS maxbill_project_name,
    mb.billing_language,
    mb.location,
    mk.market,
    CAST(q.queue_id AS STRING)        AS queue_id,
    q.queue_name,
    q.queue_type,
    CAST(q.shared AS STRING)          AS shared
FROM mb
LEFT JOIN mk
  ON mk.lang = lower(trim(mb.billing_language))
 AND mk.ctry = lower(trim(mb.location))
LEFT JOIN appenlens_prd.falcon.queue_details_db q
  ON q.max_bill_id = mb.max_bill_id
