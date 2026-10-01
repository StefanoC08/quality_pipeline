-- Cache C: project_objective -> quality target goal
-- One row per objective: the target in force NOW, with a declared fallback - ACTIVE
-- rows always win, but when an objective has no active quality target the most recent
-- INACTIVE one is used (a last-known threshold beats no threshold; observed in real
-- data: Teapot EN-US/ES-MX targets exist but were deactivated in Mercury). Weekly rows
-- win over standing rows (NULL week dates), future weeks are excluded, ties break on
-- the most recently created. `target` values arrive on a mixed scale (0.85 and 95 both
-- mean the same): the cache normalises everything to 0-1 (_normalise_target divides
-- values > 1 by 100).
--
-- Deliberately NO po_status filter (2026-10): the row is already per objective, so a
-- status ranking has nothing to rank here, and an eval row frozen on a now-Closed
-- objective must still find that objective's target. Status preference lives in the
-- resolver (objective_cache.PO_STATUS_RANK), not in which targets exist.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, project_objective_id, target
SELECT
    po.project_sf_id          AS mercury_project_id,
    t.project_objective_sf_id AS project_objective_id,
    t.target_value            AS target

FROM core_prd.mercury_salesforce_gold.dtl_project_objective_target t
JOIN core_prd.mercury_salesforce_gold.dim_project_objective po
  ON po.sf_id = t.project_objective_sf_id
JOIN core_prd.mercury_salesforce_silver.project_sl p
  ON p.sf_id = po.project_sf_id
WHERE p.account_sf_id = '001TR00000CU8nnYAD'
  AND t.target_type = 'Quality'
  AND (t.target_level = 'Project Objective' OR t.target_level IS NULL)
  AND (t.target_week_starting_date IS NULL OR t.target_week_starting_date <= current_date())
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY t.project_objective_sf_id
    ORDER BY t.is_active DESC, t.target_week_starting_date DESC NULLS LAST, t.created_date_utc DESC
) = 1
