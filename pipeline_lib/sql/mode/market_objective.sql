-- Cache B: project_objective -> market (one row per objective; entry point for data
-- that arrives already aggregated).
-- Market vocabulary: <LANGUAGE ISO2>-<COUNTRY ISO2> (e.g. EN-US, PT-BR), built from the
-- objective's language/country NAMES (the locale-code columns are too often NULL).
-- Conventions: Chinese/Mandarin -> ZH, Cantonese -> YUE (avoids ZH-HK collisions),
-- every Arabic variant -> AR, Filipino/Tagalog -> TL, United Kingdom -> GB.
-- Objectives whose language or country falls outside the vocabulary get a NULL market
-- and are excluded.
--
-- Keyed by project_objective_id (po.sf_id is already unique), NOT deduped by market:
-- two objectives of the same project CAN legitimately share a market (e.g. a rubric
-- split leaves an old generic objective and a new granular one for the same
-- language/country both active at once). Callers that already know the objective_id
-- resolve its market directly (no ambiguity); `po_status` and `last_modified_date_utc`
-- are carried through only for the rare reverse direction (market -> objective, for
-- aggregated sources with no other identity signal - see
-- objective_cache.lookup_objective_for_market), which disambiguates a shared market by
-- status rank first (Open > Paused > Hidden > Draft > Closed,
-- objective_cache.PO_STATUS_RANK) and "most recently modified wins" within a tier.
-- No status filter: a Closed objective still has to resolve its own market.
--
-- Must return (exact lowercase aliases):
--   mercury_project_id, market, project_objective_id, project_objective_name,
--   po_status, last_modified_date_utc
WITH mapped AS (
    SELECT
        po.project_sf_id AS mercury_project_id,
        po.sf_id         AS project_objective_id,
        po.po_long_name  AS project_objective_name,
        po.po_status     AS po_status,
        po.last_modified_date_utc,
        CASE po.language
            WHEN 'English' THEN 'EN'
            WHEN 'Spanish' THEN 'ES'
            WHEN 'Portuguese' THEN 'PT'
            WHEN 'French' THEN 'FR'
            WHEN 'Italian' THEN 'IT'
            WHEN 'German' THEN 'DE'
            WHEN 'Hindi' THEN 'HI'
            WHEN 'Arabic' THEN 'AR'
            WHEN 'Standard Arabic' THEN 'AR'
            WHEN 'Egyptian Arabic' THEN 'AR'
            WHEN 'Indonesian' THEN 'ID'
            WHEN 'Thai' THEN 'TH'
            WHEN 'Vietnamese' THEN 'VI'
            WHEN 'Tagalog' THEN 'TL'
            WHEN 'Filipino' THEN 'TL'
            WHEN 'Dutch' THEN 'NL'
            WHEN 'Turkish' THEN 'TR'
            WHEN 'Japanese' THEN 'JA'
            WHEN 'Russian' THEN 'RU'
            WHEN 'Chinese' THEN 'ZH'
            WHEN 'Mandarin Chinese' THEN 'ZH'
            WHEN 'Cantonese (Yue Chinese)' THEN 'YUE'
            WHEN 'Polish' THEN 'PL'
            WHEN 'Bengali' THEN 'BN'
            WHEN 'Romanian' THEN 'RO'
            WHEN 'Korean' THEN 'KO'
            WHEN 'Malay' THEN 'MS'
            WHEN 'Danish' THEN 'DA'
            WHEN 'Swedish' THEN 'SV'
            WHEN 'Norwegian' THEN 'NO'
            WHEN 'Finnish' THEN 'FI'
            WHEN 'Greek' THEN 'EL'
            WHEN 'Urdu' THEN 'UR'
            WHEN 'Persian' THEN 'FA'
            WHEN 'Burmese' THEN 'MY'
            WHEN 'Hungarian' THEN 'HU'
            WHEN 'Czech' THEN 'CS'
            WHEN 'Slovak' THEN 'SK'
            WHEN 'Hebrew' THEN 'HE'
            WHEN 'Tamil' THEN 'TA'
            WHEN 'Telugu' THEN 'TE'
            WHEN 'Kannada' THEN 'KN'
            WHEN 'Marathi' THEN 'MR'
            WHEN 'Gujarati' THEN 'GU'
            WHEN 'Punjabi' THEN 'PA'
            WHEN 'Nepali' THEN 'NE'
            WHEN 'Croatian' THEN 'HR'
            WHEN 'Serbian' THEN 'SR'
            WHEN 'Bulgarian' THEN 'BG'
            WHEN 'Ukrainian' THEN 'UK'
            WHEN 'Swahili' THEN 'SW'
            WHEN 'Amharic' THEN 'AM'
            WHEN 'Afrikaans' THEN 'AF'
            WHEN 'Lingala' THEN 'LN'
            ELSE NULL
        END AS lang2,
        CASE po.country
            WHEN 'United States' THEN 'US'
            WHEN 'Philippines' THEN 'PH'
            WHEN 'Mexico' THEN 'MX'
            WHEN 'Brazil' THEN 'BR'
            WHEN 'India' THEN 'IN'
            WHEN 'France' THEN 'FR'
            WHEN 'Italy' THEN 'IT'
            WHEN 'Germany' THEN 'DE'
            WHEN 'Egypt' THEN 'EG'
            WHEN 'Spain' THEN 'ES'
            WHEN 'Indonesia' THEN 'ID'
            WHEN 'Thailand' THEN 'TH'
            WHEN 'Vietnam' THEN 'VN'
            WHEN 'United Kingdom' THEN 'GB'
            WHEN 'Netherlands' THEN 'NL'
            WHEN 'Colombia' THEN 'CO'
            WHEN 'Australia' THEN 'AU'
            WHEN 'Turkey' THEN 'TR'
            WHEN 'Japan' THEN 'JP'
            WHEN 'Canada' THEN 'CA'
            WHEN 'Kazakhstan' THEN 'KZ'
            WHEN 'Taiwan' THEN 'TW'
            WHEN 'Poland' THEN 'PL'
            WHEN 'Korea, Republic of' THEN 'KR'
            WHEN 'Romania' THEN 'RO'
            WHEN 'Nigeria' THEN 'NG'
            WHEN 'Portugal' THEN 'PT'
            WHEN 'Malaysia' THEN 'MY'
            WHEN 'Denmark' THEN 'DK'
            WHEN 'Greece' THEN 'GR'
            WHEN 'Bangladesh' THEN 'BD'
            WHEN 'Pakistan' THEN 'PK'
            WHEN 'Myanmar' THEN 'MM'
            WHEN 'Israel' THEN 'IL'
            WHEN 'Jordan' THEN 'JO'
            WHEN 'Hungary' THEN 'HU'
            WHEN 'Czech Republic' THEN 'CZ'
            WHEN 'Croatia' THEN 'HR'
            WHEN 'Serbia' THEN 'RS'
            WHEN 'Ukraine' THEN 'UA'
            WHEN 'South Africa' THEN 'ZA'
            WHEN 'Kenya' THEN 'KE'
            WHEN 'New Zealand' THEN 'NZ'
            WHEN 'Ireland' THEN 'IE'
            WHEN 'China' THEN 'CN'
            WHEN 'Hong Kong' THEN 'HK'
            WHEN 'Singapore' THEN 'SG'
            WHEN 'Sweden' THEN 'SE'
            WHEN 'Bulgaria' THEN 'BG'
            WHEN 'Finland' THEN 'FI'
            WHEN 'Norway' THEN 'NO'
            WHEN 'Ethiopia' THEN 'ET'
            WHEN 'Morocco' THEN 'MA'
            WHEN 'Argentina' THEN 'AR'
            WHEN 'Uruguay' THEN 'UY'
            WHEN 'Ecuador' THEN 'EC'
            WHEN 'Peru' THEN 'PE'
            WHEN 'Chile' THEN 'CL'
            WHEN 'Nepal' THEN 'NP'
            WHEN 'Slovakia' THEN 'SK'
            WHEN 'Belarus' THEN 'BY'
            WHEN 'Estonia' THEN 'EE'
            WHEN 'Lithuania' THEN 'LT'
            WHEN 'Latvia' THEN 'LV'
            WHEN 'Libya' THEN 'LY'
            WHEN 'Saudi Arabia' THEN 'SA'
            WHEN 'Palestine, State of' THEN 'PS'
            WHEN 'United Arab Emirates' THEN 'AE'
            WHEN 'Belgium' THEN 'BE'
            WHEN 'Switzerland' THEN 'CH'
            WHEN 'Austria' THEN 'AT'
            ELSE NULL
        END AS country2
    FROM core_prd.mercury_salesforce_gold.dim_project_objective po
    JOIN core_prd.mercury_salesforce_silver.project_sl p
      ON p.sf_id = po.project_sf_id
    WHERE p.account_sf_id = '001TR00000CU8nnYAD'
)
SELECT
    mercury_project_id,
    concat(lang2, '-', country2) AS market,
    project_objective_id,
    project_objective_name,
    po_status,
    last_modified_date_utc
FROM mapped
WHERE lang2 IS NOT NULL AND country2 IS NOT NULL
