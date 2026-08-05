-- Cache A0: the objective registry - which project_objectives belong to each project.
-- Drives the single-objective shortcut: when a project has exactly one objective,
-- every contributor falls into it automatically.
--
-- Includes every objective of Appen's projects regardless of po_status: historical
-- weeks can still reference paused/hidden/closed objectives, and the single-objective
-- shortcut must count what exists, not what is currently open.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, project_objective_id, project_objective_name
SELECT
    po.project_sf_id AS mercury_project_id,
    po.sf_id         AS project_objective_id,
    po.po_long_name  AS project_objective_name

FROM core_prd.mercury_salesforce_gold.dim_project_objective po
JOIN core_prd.mercury_salesforce_silver.project_sl p
  ON p.sf_id = po.project_sf_id
WHERE p.account_sf_id = '001TR00000CU8nnYAD'
