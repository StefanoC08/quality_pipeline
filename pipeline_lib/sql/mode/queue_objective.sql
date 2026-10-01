-- Cache A3: rating_queue_name -> project_objective (scoped to the project)
-- One row per (project, queue name, objective) assignment - the resolver handles
-- ambiguity. NOT deduplicated to one row per (project, queue name): the same queue
-- name can legitimately be shared by more than one objective, even across different
-- markets (observed in real data - e.g. Chive's "AVPR V3 - Production - US - Link Fit
-- and Content Flags" queue is used by both English-Kenya and English-South Africa).
-- Collapsing to "most recently modified wins" here silently drops a real assignment,
-- the same class of bug fixed in cta_objective.sql.
--
-- Source: Mercury project workstreams delivered on SRT - client_workstream_identifier
-- is the SRT rating queue name.
--
-- po_status is carried (not filtered on): a queue name shared by several objectives
-- is narrowed by the resolver to the Open/Paused ones as a last tie-break
-- (objective_cache.PO_STATUS_RANK). Silver project_objective_sl has the same po_status
-- column as the gold dim.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, rating_queue_name, project_objective_id, project_objective_name,
--   po_status
SELECT DISTINCT
    po.project_sf_id                 AS mercury_project_id,
    pws.client_workstream_identifier AS rating_queue_name,
    pws.project_objective_sf_id      AS project_objective_id,
    po.po_long_name                  AS project_objective_name,
    po.po_status                     AS po_status

FROM core_prd.mercury_salesforce_silver.project_workstream_sl pws
JOIN core_prd.mercury_salesforce_silver.project_objective_sl po
  ON po.sf_id = pws.project_objective_sf_id
JOIN core_prd.mercury_salesforce_silver.project_sl p
  ON p.sf_id = po.project_sf_id
WHERE pws.delivery_tool_name = 'SRT'
  AND p.account_sf_id = '001TR00000CU8nnYAD'
  AND pws.client_workstream_identifier IS NOT NULL
