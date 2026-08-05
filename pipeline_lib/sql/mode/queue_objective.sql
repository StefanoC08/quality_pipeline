-- Cache A3: rating_queue_name -> project_objective (scoped to the project)
-- The most specific resolution signal: when the quality data carries a queue name and
-- this table maps it, the objective is decided here.
--
-- Source: Mercury project workstreams delivered on SRT - client_workstream_identifier
-- is the SRT rating queue name. The same queue name can appear on more than one
-- objective (observed in real data): the most recently modified row wins, so the cache
-- key (project, queue name) stays unique.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, rating_queue_name, project_objective_id, project_objective_name
SELECT
    po.project_sf_id                 AS mercury_project_id,
    pws.client_workstream_identifier AS rating_queue_name,
    pws.project_objective_sf_id      AS project_objective_id,
    po.po_long_name                  AS project_objective_name

FROM core_prd.mercury_salesforce_silver.project_workstream_sl pws
JOIN core_prd.mercury_salesforce_silver.project_objective_sl po
  ON po.sf_id = pws.project_objective_sf_id
JOIN core_prd.mercury_salesforce_silver.project_sl p
  ON p.sf_id = po.project_sf_id
WHERE pws.delivery_tool_name = 'SRT'
  AND p.account_sf_id = '001TR00000CU8nnYAD'
  AND pws.client_workstream_identifier IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY po.project_sf_id, lower(pws.client_workstream_identifier)
    ORDER BY pws.last_modified_date_utc DESC
) = 1
