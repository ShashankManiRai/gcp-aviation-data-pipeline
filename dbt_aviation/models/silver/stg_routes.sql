-- Silver Staging Model: Cleaned directional flight routes with deterministic route_id
-- and sentinel -1 mapping for missing foreign keys so Gold joins never drop routes!

SELECT
    TO_HEX(MD5(CONCAT(
        COALESCE(airline, ''), '|',
        COALESCE(CAST(airline_id AS STRING), ''), '|',
        COALESCE(src_airport, ''), '|',
        COALESCE(CAST(src_airport_id AS STRING), ''), '|',
        COALESCE(dest_airport, ''), '|',
        COALESCE(CAST(dest_airport_id AS STRING), ''), '|',
        COALESCE(codeshare, ''), '|',
        CAST(stops AS STRING), '|',
        COALESCE(equipment, '')
    ))) AS route_id,
    airline AS airline_code,
    COALESCE(airline_id, -1) AS airline_id,
    src_airport AS src_airport_code,
    COALESCE(src_airport_id, -1) AS src_airport_id,
    dest_airport AS dest_airport_code,
    COALESCE(dest_airport_id, -1) AS dest_airport_id,
    CASE WHEN codeshare = 'Y' THEN TRUE ELSE FALSE END AS is_codeshare,
    stops AS num_stops,
    CASE WHEN stops = 0 THEN TRUE ELSE FALSE END AS is_direct_flight,
    equipment AS equipment_raw,
    -- Split space-separated aircraft list ('73W 733 73C') into a real BigQuery ARRAY!
    CASE
        WHEN equipment IS NOT NULL THEN SPLIT(equipment, ' ')
        ELSE []
    END AS equipment_codes,
    _ingested_at
FROM {{ source('aviation_bronze', 'routes_raw') }}