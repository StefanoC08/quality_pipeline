-- STAGING (Falcon, post-Mercury) - roster: SRT id -> market, scoped to the project.
-- Source: appenlens_prd.falcon.combined_rosters. `market` is already a market code
-- (normalised client-side: upper-case, '_' -> '-'). No PII columns are pulled.
-- One row per (srt, project identity, market, status) - an SRT can appear several times
-- in the same project (re-onboarded, termed + production, different markets): the
-- staging resolver handles that ambiguity, this query must NOT collapse it.
--
-- Must return (exact lowercase aliases):
--   srt_id, market, staffing_group, roster_project_name, roster_status, role
SELECT DISTINCT
    CAST(srt_id AS STRING)  AS srt_id,
    market,
    staffing_group,
    project_project_name    AS roster_project_name,
    roster_status,
    role
FROM appenlens_prd.falcon.combined_rosters
WHERE srt_id IS NOT NULL
