-- Singular dbt test: FAIL if any route has a negative calculated distance_km.

SELECT
    route_id,
    distance_km
FROM {{ ref('fact_routes') }}
WHERE distance_km < 0