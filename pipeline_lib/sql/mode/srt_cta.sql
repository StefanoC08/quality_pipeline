-- Cache A1: SRT_ID -> CTA_ID
-- The SRT id is what the quality data calls rater_id; the CTA (client tool account)
-- identifies a unique contributor account.
--
-- Must return (exact lowercase aliases):
--   srt_id, cta_id
SELECT
    cta_srt_user_id AS srt_id,
    cta_id

FROM core_prd.quality_flow.dim_client_tool_account_sl
WHERE cta_srt_user_id IS NOT NULL
