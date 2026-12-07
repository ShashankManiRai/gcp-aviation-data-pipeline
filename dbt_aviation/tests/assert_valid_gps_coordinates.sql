-- Singular dbt test: FAIL if any airport has impossible GPS coordinates.
-- Valid latitude is between -90 and 90; valid longitude is between -180 and 180.

SELECT
    airport_id,
    airport_name,
    latitude,
    longitude
FROM {{ ref('dim_airports') }}
WHERE latitude < -90 OR latitude > 90 OR longitude < -180 OR longitude > 180