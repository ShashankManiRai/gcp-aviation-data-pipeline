{{ config(
    materialized='table',
    cluster_by=['country']
) }}

SELECT
    airport_id,
    airport_name,
    city,
    country,
    iata_code,
    icao_code,
    latitude,
    longitude,
    airport_geog,
    altitude_ft,
    altitude_m,
    timezone_offset,
    dst,
    tz_database_time_zone
FROM {{ ref('stg_airports') }}