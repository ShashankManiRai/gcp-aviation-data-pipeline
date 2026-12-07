{{ config(
    materialized='table',
    cluster_by=['equipment_iata_code']
) }}

-- Unnests space-separated equipment arrays ('73W', '733', '73C') into 1 row per (route, aircraft)
SELECT
    r.route_id,
    equipment_iata_code,
    COALESCE(p.plane_models, 'Unlisted Aircraft') AS plane_models,
    (p.iata_code IS NOT NULL) AS is_known_aircraft
FROM {{ ref('stg_routes') }} AS r
CROSS JOIN UNNEST(r.equipment_codes) AS equipment_iata_code
LEFT JOIN {{ ref('dim_planes') }} AS p
    ON equipment_iata_code = p.iata_code
WHERE TRIM(equipment_iata_code) != ''