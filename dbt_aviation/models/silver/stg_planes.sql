-- Silver Staging Model: Cleaned aircraft catalog (246 models).
-- NOTE: Multiple aircraft variants share the same 3-letter IATA code (e.g., CN1 = 4 Cessna models),
-- so plane_name is the true unique key in Silver; Gold will deduplicate cleanly by iata_code!

SELECT
    plane_name,
    iata_code,
    icao_code,
    _ingested_at
FROM {{ source('aviation_bronze', 'planes_raw') }}