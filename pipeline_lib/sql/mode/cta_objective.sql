-- Cache A2: CTA assignments -> project_objective
-- One row per (cta, project_objective) assignment, from the deduplicated
-- contributor-project view (best_cp_sl: one canonical row per contributor-project,
-- picked by status priority + created date). A contributor can be assigned to multiple
-- objectives, in the same project or across projects - the resolver handles ambiguity.
--
-- All cp_status values are kept: an assignment removed today still explains data from
-- past weeks (the cache is rebuilt every iteration, so current rows dominate anyway).
--
-- Must return (exact lowercase aliases):
--   cta_id, mercury_project_id, project_objective_id, project_objective_name
SELECT DISTINCT
    cp.client_tool_account_used        AS cta_id,
    cp.project_sf_id                   AS mercury_project_id,
    cp.project_objective_sf_id         AS project_objective_id,
    po.po_long_name                    AS project_objective_name

FROM core_prd.mercury_salesforce_silver.contributor_project_sl cp
LEFT JOIN core_prd.mercury_salesforce_gold.dim_project_objective po
  ON po.sf_id = cp.project_objective_sf_id
WHERE cp.client_tool_account_used IS NOT NULL
  AND cp.project_objective_sf_id IS NOT NULL
