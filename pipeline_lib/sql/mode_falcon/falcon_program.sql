-- STAGING (Falcon, post-Mercury) - program registry, used only to draft/validate the
-- pipeline_project_id -> Falcon identity map (falcon_project_map.csv).
--
-- Must return (exact lowercase aliases):
--   project_display_name, alias, staffing_group, project_status
SELECT DISTINCT project_display_name, alias, staffing_group, project_status
FROM appenlens_prd.falcon.falcon_program_wb
