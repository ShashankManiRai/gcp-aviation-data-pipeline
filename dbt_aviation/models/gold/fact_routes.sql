{{ config(
    materialized='table',
    cluster_by=['airline_id', 'src_country', 'dest_country']
) }}

WITH enriched_routes AS (
    SELECT
        r.route_id,
        r.airline_id,
        a.airline_name,
        a.is_active AS is_airline_active,
        r.src_airport_id,
        r.src_airport_code,
        src.airport_name AS src_airport_name,
        src.city AS src_city,
        src.country AS src_country,
        r.dest_airport_id,
        r.dest_airport_code,
        dest.airport_name AS dest_airport_name,
        dest.city AS dest_city,
        dest.country AS dest_country,
        r.is_codeshare,
        r.num_stops,
        r.is_direct_flight,
        ARRAY_LENGTH(r.equipment_codes) AS equipment_count,
        -- Flag whether both airports matched dim_airports (tracks the ~500 orphan heliports/stations!)
        (src.airport_id IS NOT NULL) AS is_matched_src_airport,
        (dest.airport_id IS NOT NULL) AS is_matched_dest_airport,
        ROUND(ST_DISTANCE(src.airport_geog, dest.airport_geog)/1000, 2) AS distance_km,
        CASE
            WHEN src.country IS NULL OR dest.country IS NULL THEN NULL
            WHEN src.country != dest.country THEN TRUE
            ELSE FALSE
        END AS is_international
    FROM {{ ref('stg_routes') }} AS r
    LEFT JOIN {{ ref('dim_airlines') }} AS a
        ON r.airline_id = a.airline_id
    LEFT JOIN {{ ref('dim_airports') }} AS src
        ON r.src_airport_id = src.airport_id
    LEFT JOIN {{ ref('dim_airports') }} AS dest
        ON r.dest_airport_id = dest.airport_id
)

SELECT
    *,
    CASE
        WHEN distance_km IS NULL THEN 'Unknown'
        WHEN distance_km < 1500 THEN 'Short-Haul'
        WHEN distance_km <= 4000 THEN 'Medium-Haul'
        ELSE 'Long-Haul'
    END AS distance_category
FROM enriched_routes