-- REPORT: raw UQv2 schema passthrough (deduped), same for every base (halo/audit/multi/ordm)
WITH final_report AS (
    SELECT DISTINCT *
    FROM {input_path}
)

SELECT * FROM final_report
