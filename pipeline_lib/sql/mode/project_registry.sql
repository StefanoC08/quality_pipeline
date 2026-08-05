-- Cache D: project -> display name / codename. Authoritative source for `project_name`
-- as written into the QL ladder by ql_sync.write_ql_table (the masterfile's _project_name
-- column is only a transitional fallback while this query is unvalidated against real
-- Mode data, or for a mercury id this table doesn't have yet).
--
-- No project_status filter (unlike project_lookup._PROJECT_STATUS_SQL, which reads the
-- same table+account scope to find closed projects to deprecate): every project's name
-- is needed here, active or not - status/deprecation handling happens elsewhere.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, project_name, project_codename
SELECT
    sf_id              AS mercury_project_id,
    project_long_name  AS project_name,
    project_nickname   AS project_codename

FROM core_prd.mercury_salesforce_silver.project_sl
WHERE account_sf_id = '001TR00000CU8nnYAD'
