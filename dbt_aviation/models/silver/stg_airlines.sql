-- Silver Staging Model: Cleaned airlines with standardized boolean is_active flag.

SELECT
    airline_id,
    name AS airline_name,
    alias AS airline_alias,
    iata AS iata_code,
    icao AS icao_code,
    callsign,
    COALESCE(country, 'Unknown') AS country,
    CASE WHEN UPPER(active) = 'Y' THEN TRUE ELSE FALSE END AS is_active,
    _ingested_at
FROM {{ source('aviation_bronze', 'airlines_raw') }}