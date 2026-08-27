-- Cache A1: SRT_ID -> CTA_ID
-- The SRT id is what the quality data calls rater_id; the CTA (client tool account)
-- identifies a unique contributor account.
--
-- Must return (exact lowercase aliases):
--   srt_id, cta_id

SELECT
    client_tool_user_id AS srt_id,
    sf_id AS cta_id
FROM core_prd.mercury_salesforce_silver.client_tool_account_sl
WHERE client_tool_user_id IS NOT NULL
