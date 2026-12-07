{{ config(
    materialized='table'
) }}

-- Deduplicated to 1 unique row per 3-letter IATA code to prevent fan-out joins!
SELECT
    iata_code,
    STRING_AGG(plane_name, ' / ' ORDER BY plane_name) AS plane_models,
    STRING_AGG(DISTINCT icao_code, ' / ' ORDER BY icao_code) AS icao_codes,
    COUNT(*) AS variant_count
FROM {{ ref('stg_planes') }}
WHERE iata_code IS NOT NULL
GROUP BY iata_code