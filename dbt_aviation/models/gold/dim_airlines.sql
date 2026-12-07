{{ config(
    materialized='table',
    cluster_by=['country', 'is_active']
) }}

SELECT
    airline_id,
    airline_name,
    airline_alias,
    iata_code,
    icao_code,
    callsign,
    country,
    is_active
FROM {{ ref('stg_airlines') }}