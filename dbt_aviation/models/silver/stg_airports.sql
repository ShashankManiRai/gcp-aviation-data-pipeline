-- Silver Staging Model: Cleaned airports with metric altitude and GPS Geography point.

SELECT
    airport_id,
    name AS airport_name,
    COALESCE(city, 'Unknown') AS city,
    country,
    iata AS iata_code,
    icao AS icao_code,
    latitude,
    longitude,
    -- Real BigQuery Geo-Spatial point so Gold can calculate flight distance in km!
    ST_GEOGPOINT(longitude, latitude) AS airport_geog,
    altitude_ft,
    ROUND(altitude_ft * 0.3048, 2) AS altitude_m,
    timezone_offset,
    dst,
    tz_database_time_zone,
    _ingested_at
FROM {{ source('aviation_bronze', 'airports_raw') }}