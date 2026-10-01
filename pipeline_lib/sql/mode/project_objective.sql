-- Cache A0: the objective registry - which project_objectives belong to each project.
-- Drives the single-objective shortcut: when a project has exactly one objective,
-- every contributor falls into it automatically.
--
-- Includes every objective of Appen's projects regardless of po_status: historical
-- weeks can still reference paused/hidden/closed objectives, and the single-objective
-- shortcut must count what exists, not what is currently open. po_status is carried
-- through (NOT filtered on) so the resolver can PREFER Open/Paused objectives as a
-- last tie-break - see objective_cache.PO_STATUS_RANK. A hard Open/Paused filter was
-- considered and rejected (2026-10): on the Appen account "Open" is nearly empty (16
-- objectives) and "Hidden" is the de-facto live status of many Falcon projects - 10 of
-- the 28 live masterfile projects have ONLY Hidden/Closed objectives.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, project_objective_id, project_objective_name, po_status
SELECT
    po.project_sf_id AS mercury_project_id,
    po.sf_id         AS project_objective_id,
    po.po_long_name  AS project_objective_name,
    po.po_status     AS po_status

FROM core_prd.mercury_salesforce_gold.dim_project_objective po
JOIN core_prd.mercury_salesforce_silver.project_sl p
  ON p.sf_id = po.project_sf_id
WHERE p.account_sf_id = '001TR00000CU8nnYAD'
