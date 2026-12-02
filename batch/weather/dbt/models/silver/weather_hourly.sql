{{ config(
    engine='MergeTree()',
    order_by='(city, observed_at)',
    partition_by='toYYYYMM(observed_at)'
) }}

-- Silver: cleaned and conformed hourly weather. One row per city and hour.
--   * FINAL keeps only the newest copy of an hour that bronze received more than once
--   * columns get clear names with the unit in the name
--   * implausible values become NULL instead of skewing the gold aggregates
--   * the WMO weather code gets a readable description

with raw_hours as (

    select
        city,
        country,
        latitude,
        longitude,
        observed_at,
        temperature_2m,
        relative_humidity_2m,
        apparent_temperature,
        precipitation,
        pressure_msl,
        cloud_cover,
        wind_speed_10m,
        weather_code,
        _ingested_at
    from {{ source('bronze', 'weather_hourly_raw') }} final

),

cleaned as (

    select
        city,
        country,
        latitude,
        longitude,
        observed_at,
        toDate(observed_at) as observed_date,
        {{ in_range_or_null('temperature_2m', -90, 60) }}       as temperature_c,
        {{ in_range_or_null('apparent_temperature', -120, 70) }} as apparent_temperature_c,
        {{ in_range_or_null('relative_humidity_2m', 0, 100) }}  as humidity_pct,
        {{ in_range_or_null('precipitation', 0, 500) }}         as precipitation_mm,
        {{ in_range_or_null('pressure_msl', 800, 1100) }}       as pressure_hpa,
        {{ in_range_or_null('cloud_cover', 0, 100) }}           as cloud_cover_pct,
        {{ in_range_or_null('wind_speed_10m', 0, 400) }}        as wind_speed_kmh,
        weather_code,
        {{ wmo_condition('weather_code') }}                     as weather_condition,
        _ingested_at                                            as loaded_at
    from raw_hours

)

select * from cleaned
